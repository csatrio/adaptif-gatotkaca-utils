//! How a sleeping receiver and the sender that wakes it share wakers, without either waiting for the other.
//!
//! # The two kinds of waker
//!
//! - The **hook** is the receiver's one `W`: [`GkWaker`], of the user's own type, which can't be copied. The receiver
//!   needs `&mut` access to it before each sleep (`prepare` or `register`); a sender needs `&` access for the whole of
//!   `unpark`, which is user code and may take any time, or panic. So while a sender is inside `unpark` the hook can't
//!   be changed.
//! - A **task cell** holds a clone of a task's [`Waker`]. `poll_recv` uses one only when a sender is still inside
//!   `unpark`. The sender that claims the cell moves the waker out and wakes it directly, so no cell is in use during
//!   a wake-up. Blocking receives need the hook's `park` and have no such way out: they look for jobs, the disconnect
//!   and their deadline until the hook is back.
//!
//! # Ownership
//!
//! Nothing here is ever changed by one thread while another can use it, because each thing has one owner at a time, and
//! only an owner touches it:
//!
//! | `sleeper` | the receiver | owner of the hook | owner of the receiver's cell |
//! |---|---|---|---|
//! | null | is awake, or its hook was claimed | the receiver if `hook_home`, else the claimer | the receiver |
//! | [`hook_marker`] | sleeps with the hook | `sleeper` | the receiver |
//! | a cell | sleeps with that cell | as for null | `sleeper` (it is that cell) |
//! | a cell with [`DONATED`] | was woken through its cell | as for null | `sleeper` (it is that cell, empty) |
//!
//! Besides, each sender always owns one cell, its own. ("Sleeps" includes: is about to sleep, or not.)
//!
//! - **The hook** goes receiver -> `sleeper` (published) -> the one sender whose compare-and-swap claims it, or back to
//!   the receiver (retracted). Its owner gives it back by setting `hook_home`, in a guard ([`HookClaim`]), so a panic in
//!   user code gives it back too. The memory of the hook lives as long as the shared state, and every thread that may
//!   be inside `unpark` holds a handle to that.
//! - **Cells are swapped, not lent.** The receiver owns one cell, and so does every sender. The compare-and-swap that
//!   takes the published cell out of `sleeper` puts the sender's own, empty cell in its place; the sender then owns
//!   the cell it took. So the receiver has a cell again in the same step, whatever the sender does next (as in a CLH
//!   queue lock), and a wake-up that is held keeps no cell from anyone. There are always as many cells as owners, so
//!   nothing is allocated when a receiver sleeps or is woken.
//!   A cell is freed only by its owner. But a sender may still hold the address it loaded from `sleeper`, so between that
//!   load and its claim the cell may leave `sleeper`, be freed with the sender that took it, and a new cell at the same
//!   address may be published (ABA). The claim then succeeds, as it compares addresses, and takes the later publication,
//!   with its task. So a sender uses the loaded pointer **only to compare**. The cell it reads and keeps is the pointer
//!   the compare-and-swap returns: the loaded one may belong to the freed allocation.
//!
//! # No lost wake-up
//!
//! A sender makes its change visible (a push that replaces the parked marker, or the `senders` decrement), runs a
//! `SeqCst` fence, then looks at `sleeper` ([`wake`](GkWakeSlot::wake)). The receiver publishes in `sleeper`, runs a
//! `SeqCst` fence, then looks for changes (`mark_parked` and `senders`), and sleeps only if it finds none. Take the
//! publication the receiver sleeps on, and one sender's change. The two fences have an order:
//!
//! - The receiver's fence is first: the sender's load returns that publication or something newer. Until the receiver
//!   is woken, only a claim can be newer, and the claimer wakes it. If the load returns the publication, the sender's
//!   compare-and-swap takes it, or fails because another claimer was faster.
//! - The sender's fence is first: the receiver's look sees the change, and it does not sleep.
//!
//! A sender whose load returns something **older** than that publication is in the second case (the first one excludes
//! it). So it may give up when its compare-and-swap fails, even if by then another task's publication is there, and an
//! `unpark` that is still running for an earlier sleep changes nothing.
//!
//! This holds for the changes the receiver looks for: jobs, and the **last** disconnect. Another sender's drop also
//! wakes a receiver that already sleeps (the first case), and the next poll then frees the thread channel. But the
//! receiver does not look for such a drop, so in the second case it sleeps, and frees the channel after its next
//! wake-up.
//!
//! Only fences need `SeqCst`, no access does: loom models these fences, but treats `SeqCst` accesses as `AcqRel`.

use super::channel_waker::GkWaker;

use std::{
    mem,
    ptr::{self, NonNull},
    sync::atomic::Ordering,
    task::Waker,
};

#[cfg(not(gk_loom))]
use std::sync::atomic::{AtomicBool, AtomicPtr, fence};

// The models run this code with loom's atomics, and its cell, which reports unsynchronised access.
// (The cell is also the oneshot's, hence `pub(super)`.)
#[cfg(gk_loom)]
pub(super) use loom::cell::UnsafeCell;
#[cfg(gk_loom)]
use loom::sync::atomic::{AtomicBool, AtomicPtr, fence};

/// `std`'s cell with the interface of loom's. Shared with the oneshot's slot.
#[cfg(not(gk_loom))]
pub(super) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

#[cfg(not(gk_loom))]
impl<T> UnsafeCell<T> {
    /// `const`, so a oneshot slot can be made in a constant. (Loom's is not, and needs not be.)
    pub(super) const fn new(value: T) -> Self {
        Self(std::cell::UnsafeCell::new(value))
    }

    #[inline(always)]
    pub(super) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}

/// Room for one task's waker. Empty unless it is published. Aligned so that the low bits of its address are free.
#[repr(align(4))]
pub(super) struct GkTaskCell(UnsafeCell<Option<Waker>>);

// `GkSender` and `GkReceiver` hold a pointer to a cell, and are `UnwindSafe` only if the cell is `RefUnwindSafe`, as
// they were before they had one. It is: its one change is a `mem::replace`, which can't panic half-way.
impl std::panic::RefUnwindSafe for GkTaskCell {}

impl GkTaskCell {
    pub(super) fn new() -> Self {
        Self(UnsafeCell::new(None))
    }

    /// Puts `waker` into the cell and returns what it held, so the caller decides when that is dropped.
    ///
    /// # Safety
    /// `cell` must be valid, and the caller must own it (see the module docs).
    unsafe fn replace(cell: NonNull<Self>, waker: Option<Waker>) -> Option<Waker> {
        // Safety: forwarded from this function's contract; `mem::replace` runs no user code.
        unsafe { cell.as_ref().0.with_mut(|slot| mem::replace(&mut *slot, waker)) }
    }
}

/// In `sleeper`: the hook is published. Never a cell: cells are aligned and this is 1.
#[inline(always)]
fn hook_marker() -> *mut GkTaskCell {
    ptr::without_provenance_mut(1)
}

/// The bit of `sleeper` that tells a donated cell from a published one.
const DONATED: usize = 2;

/// Gives the hook back when dropped, also by a panic. Holding it is owning the hook.
struct HookClaim<'a, W> {
    slot: &'a GkWakeSlot<W>,
}

impl<W> Drop for HookClaim<'_, W> {
    fn drop(&mut self) {
        // Release: our use of the hook happens before the receiver changes it again (`announce_hook` loads it with
        // Acquire).
        self.slot.hook_home.store(true, Ordering::Release);
    }
}

/// The meeting point of the receiver and the senders that wake it. See the module docs.
pub(super) struct GkWakeSlot<W> {
    /// What the receiver sleeps with, while it is (about to be) asleep. See the table in the module docs.
    sleeper: AtomicPtr<GkTaskCell>,
    /// The hook. Set once, when the receiver is taken.
    hook: AtomicPtr<W>,
    /// The receiver owns the hook. Only the receiver clears it, and only while it is set.
    hook_home: AtomicBool,
}

impl<W: GkWaker> GkWakeSlot<W> {
    pub(super) fn new() -> Self {
        Self { sleeper: AtomicPtr::new(ptr::null_mut()), hook: AtomicPtr::new(ptr::null_mut()), hook_home: AtomicBool::new(false) }
    }

    /// Hands over the hook, at home. Called once, before the receiver exists.
    ///
    /// # Safety
    /// `hook` must be valid until the shared state is dropped, and used only through this slot until then.
    pub(super) unsafe fn set_hook(&self, hook: *mut W) {
        // Relaxed (both): the receiver is made after this, on this thread, and a sender reads the pointer after it
        // claimed a publication of that receiver.
        self.hook.store(hook, Ordering::Relaxed);
        self.hook_home.store(true, Ordering::Relaxed);
    }

    /// The hook (null if the receiver was never taken), to be freed with the shared state.
    pub(super) fn hook(&self) -> *mut W {
        self.hook.load(Ordering::Relaxed)
    }

    // ---- Receiver side ----

    /// Updates the hook with `prepare` and publishes it. Returns false, and does nothing, if a sender is still inside
    /// `unpark`. The caller must look for changes next, before it sleeps. Receiver only, with nothing published.
    pub(super) fn announce_hook(&self, prepare: impl FnOnce(&mut W)) -> bool {
        // Acquire pairs with `HookClaim`: whoever held the hook is done with it.
        // BRANCH: a sender is inside `unpark`; nobody else may change the hook
        if !self.hook_home.load(Ordering::Acquire) {
            return false;
        }
        // Relaxed: only this thread changes a set flag. Whoever sets it again claims the publication below first, which
        // orders its store after this one.
        self.hook_home.store(false, Ordering::Relaxed);
        let claim = HookClaim { slot: self };
        // Safety: the claim is the only access to the hook, which is valid since `set_hook`. If `prepare` panics, the
        // claim gives the hook back.
        prepare(unsafe { &mut *self.hook() });
        // From here on the publication owns the hook.
        mem::forget(claim);
        self.publish(hook_marker());
        true
    }

    /// Publishes a clone of `waker` in `cell`, for when [`announce_hook`](Self::announce_hook) can't have the hook. The
    /// caller must look for changes next, before it sleeps. Receiver only, with nothing published; `cell` is taken until
    /// [`retract`](Self::retract) brings one back.
    ///
    /// # Safety
    /// `cell` must hold the receiver's own cell.
    pub(super) unsafe fn announce_task(&self, cell: &mut Option<NonNull<GkTaskCell>>, waker: &Waker) {
        // Clone first: it may panic, and then the cell has not moved.
        let waker = waker.clone();
        let cell = cell.take().expect("nothing is published, so the receiver has its cell");
        // Safety: the cell is the receiver's, and it is not published yet.
        let previous = unsafe { GkTaskCell::replace(cell, Some(waker)) };
        debug_assert!(previous.is_none(), "a cell that is not published is empty");
        self.publish(cell.as_ptr());
    }

    fn publish(&self, sleeper: *mut GkTaskCell) {
        // Release: what we wrote to the hook or the cell happens before its claimer reads it.
        self.sleeper.store(sleeper, Ordering::Release);
        // SeqCst: the receiver's half of the handshake, between the publication and the look for changes.
        fence(Ordering::SeqCst);
    }

    /// Takes the last publication back, or takes the cell that was donated for it. If the hook was claimed, its wake-up
    /// has happened or is on its way, and `hook_home` tells when the hook is back. Returns a task that was not woken,
    /// for the caller to drop. Receiver only, once per publication.
    ///
    /// # Safety
    /// `cell` must be the one that [`announce_task`](Self::announce_task) was called with, if that was the publication.
    pub(super) unsafe fn retract(&self, cell: &mut Option<NonNull<GkTaskCell>>) -> Option<Waker> {
        // Acquire pairs with the claim in `wake`: the sender that donated a cell is done with it.
        let sleeper = self.sleeper.swap(ptr::null_mut(), Ordering::Acquire);
        // BRANCH: nobody claimed the hook, so it is ours again
        if sleeper == hook_marker() {
            drop(HookClaim { slot: self });
            return None;
        }
        // BRANCH: the hook was claimed
        let found = NonNull::new(sleeper.map_addr(|addr| addr & !DONATED))?;
        *cell = Some(found);
        // Safety: the swap made the cell the receiver's: it is our own one, or a donated one (then it is empty).
        unsafe { GkTaskCell::replace(found, None) }
    }

    // ---- Sender side ----

    /// Wakes the receiver if it sleeps. Call after the change it must see (a push that replaced the parked marker, or
    /// the `senders` decrement). Only the sender that claims a publication wakes, so a sleeping receiver costs one
    /// wake-up, not one per send. Never waits; what the wake-up itself does is up to the user's code. If that panics,
    /// the panic goes on to the caller, with the slot as after a normal wake-up.
    ///
    /// # Safety
    /// `cell` must be the calling sender's own cell. It may be replaced by another one, which is then the sender's.
    #[cold]
    #[inline(never)]
    pub(super) unsafe fn wake(&self, cell: &mut NonNull<GkTaskCell>) {
        // SeqCst: the sender's half of the handshake, between the change and the look at `sleeper`.
        fence(Ordering::SeqCst);
        // Look before claiming: a receiver that is awake (a marker left from an earlier sleep) or already claimed costs
        // a load, not a write to a line every sender reads. Relaxed: the fences order this load, and nothing is read
        // through the pointer until it is claimed.
        let sleeper = self.sleeper.load(Ordering::Relaxed);
        // BRANCH: nobody is waiting, or another sender claimed the publication (and left its cell)
        if sleeper.is_null() || sleeper.addr() & DONATED != 0 {
            return;
        }
        // BRANCH (in both arms): someone else claimed or retracted it first; see "No lost wake-up" for why that is fine
        if sleeper == hook_marker() {
            // Acquire: the receiver's `prepare` / `register` happens before `unpark` reads the hook.
            if self.sleeper.compare_exchange(sleeper, ptr::null_mut(), Ordering::Acquire, Ordering::Relaxed).is_ok() {
                let _claim = HookClaim { slot: self };
                // Safety: the claim is the only access to the hook, which lives as long as the shared state (our caller
                // holds a handle to it). `_claim` gives the hook back after `unpark`, also if it panics.
                unsafe { (*self.hook()).unpark() };
            }
            return;
        }
        let donated = cell.as_ptr().map_addr(|addr| addr | DONATED);
        // Acquire: the receiver's write to its cell happens before we read it. Release: our last use of the donated
        // cell happens before the receiver uses it.
        #[cfg(all(test, not(gk_loom)))]
        tests::before_cell_claim();
        if let Ok(claimed) = self.sleeper.compare_exchange(sleeper, donated, Ordering::AcqRel, Ordering::Relaxed) {
            // `claimed`, never `sleeper`: they have the same address, but see "Cells are swapped" in the module docs.
            // Safety: only null, the marker, donated and published cells are ever in `sleeper`; `claimed` equals a value
            // that is neither of the first three, so it is the last kind.
            *cell = unsafe { NonNull::new_unchecked(claimed) };
            // Safety: the claim made this cell ours. The waker leaves it before the wake-up, so a wake-up that takes
            // long, panics or comes back here finds nothing half done.
            let waker = unsafe { GkTaskCell::replace(*cell, None) };
            debug_assert!(waker.is_some(), "a published cell holds a waker");
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

#[cfg(all(test, not(gk_loom)))]
mod tests;
