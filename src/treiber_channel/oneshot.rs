//! A oneshot: room for one value that one side completes and the other side takes, and for the handle that wakes the
//! side that waits for it.
//!
//! [`GkOneshotSlot`] is the raw state machine, for a node of your own. The waiting side waits through a
//! [`GkWaiter`] (an OS thread, a green thread, an async task through [`poll_take`](GkOneshotSlot::poll_take)) and gives
//! the slot an owned [`GkWakeHandle`]; the completing side moves that handle out before it publishes the outcome, so
//! no wake-up runs on memory the waiting side may already have freed. Each side learns from its last call whether the
//! slot's memory is now its own.

// ==== Import Definition ====

use super::channel_waker::{GkThreadWakeHandle, GkWaiter, GkWakeHandle};
use super::wake_slot::UnsafeCell;
use super::{GkTreiberChannelError, snooze};
use crossbeam_utils::Backoff;

use std::{
    fmt,
    mem::MaybeUninit,
    panic::RefUnwindSafe,
    sync::atomic::Ordering,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

#[cfg(gk_loom)]
use loom::sync::atomic::AtomicU8;
#[cfg(not(gk_loom))]
use std::sync::atomic::AtomicU8;

// ==== State Definition ====

/// Nothing yet. Entered by `new` and by a retract; left by a registration, a completion or an abandon.
const EMPTY: u8 = 0;
/// The waiting side registered its handle, which belongs to whoever moves the state away from here.
const WAITING: u8 = 1;
/// The completing side is moving the handle out. No user code runs in this state.
const WAKING: u8 = 2;
/// Completed with a value, not taken yet.
const READY: u8 = 3;
/// Completed without a value.
const CLOSED: u8 = 4;
/// The waiting side gave up first; the completing side owns the memory.
const ABANDONED: u8 = 5;
/// The value was moved out.
const TAKEN: u8 = 6;

/// How many times `wait` looks for the outcome, spinning between looks, before it asks for a handle and sleeps: a
/// reply that is a microsecond away costs no sleep and no wake-up. (Not under loom, which explores no spinning.)
#[cfg(not(gk_loom))]
const SPIN_STEPS: u32 = 6;

// ==== Slot Definition ====

/// Room for one value that one side completes and the other side takes, and for the handle that wakes the taker.
/// The raw state machine: it owns no memory and frees none. `GkOneshotNode` is the safe form.
///
/// Every function takes `*const Self`, not `&self`: the other side may free the slot's memory as soon as one step of
/// the function is visible, and a reference argument must stay valid until the function returns.
///
/// # Roles
///
/// The common `# Safety` of every function: `this` is valid; there is one completing side, which calls
/// [`complete`](Self::complete) or [`close`](Self::close) once in the slot's life; there is one waiting side, which
/// calls its functions ([`try_take`](Self::try_take), [`wait`](Self::wait), [`poll_take`](Self::poll_take),
/// [`abandon`](Self::abandon)) from one context at a time, takes at most once, and calls nothing after `abandon`.
/// Each function adds what it returns about the memory.
pub struct GkOneshotSlot<T, K: GkWakeHandle = GkThreadWakeHandle> {
    /// One of the states above.
    state: AtomicU8,
    /// Written once by the completing side before its terminal store; read by whoever saw `READY`.
    value: UnsafeCell<MaybeUninit<T>>,
    /// Written by the waiting side in `EMPTY`; read by whoever moves the state away from `WAITING`.
    handle: UnsafeCell<MaybeUninit<K>>,
}

/// What the waiting side found when it gave up; see [`GkOneshotSlot::abandon`].
pub struct GkOneshotAbandoned<T, K> {
    /// True: the completing side owns the slot's memory now, and frees it when it completes. False: the completion
    /// had already happened, and the memory is still the caller's.
    pub completer_owns: bool,
    /// A value that had arrived and was never taken.
    pub value: Option<T>,
    /// The handle that was registered and never used.
    pub handle: Option<K>,
}

// Safety: the value moves from the completing side's thread to the waiting side's, and the handle the other way;
// both are `Send` (the handle by `GkWakeHandle`'s bound). The cells are only reached by the side the state gives them
// to, so sharing the slot shares nothing else.
unsafe impl<T: Send, K: GkWakeHandle> Send for GkOneshotSlot<T, K> {}
// Safety: as for `Send`: every access to a cell is given to one side at a time by the state, through `Acquire` and
// `Release` steps on it, so a shared reference never reaches a cell another thread uses.
unsafe impl<T: Send, K: GkWakeHandle> Sync for GkOneshotSlot<T, K> {}
// Every change is one atomic step, or a write nobody sees before the next one: a panic leaves no half-made state.
impl<T, K: GkWakeHandle> RefUnwindSafe for GkOneshotSlot<T, K> {}

impl<T, K: GkWakeHandle> GkOneshotSlot<T, K> {
    /// An empty slot.
    #[cfg(not(gk_loom))]
    pub const fn new() -> Self {
        Self { state: AtomicU8::new(EMPTY), value: UnsafeCell::new(MaybeUninit::uninit()), handle: UnsafeCell::new(MaybeUninit::uninit()) }
    }

    /// An empty slot. (Loom's atomics have no `const` constructor.)
    #[cfg(gk_loom)]
    pub fn new() -> Self {
        Self { state: AtomicU8::new(EMPTY), value: UnsafeCell::new(MaybeUninit::uninit()), handle: UnsafeCell::new(MaybeUninit::uninit()) }
    }

    // ==== The completing side ====

    /// Completes the slot with `value` and wakes the waiting side if it registered a handle.
    ///
    /// `Ok`: delivered. The waiting side owns the slot's memory now and may already have freed it: don't touch the
    /// slot again. `Err(value)`: the waiting side abandoned the slot first; the value comes back, and the caller owns
    /// the slot's memory. A panic of the handle's `wake` leaves this call after the value was delivered.
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the one completing side, which calls neither this nor
    /// [`close`](Self::close) again.
    pub unsafe fn complete(this: *const Self, value: T) -> Result<(), T> {
        // C1. Safety: only the completing side writes the value's cell, once, and nobody reads it before the terminal
        // state that `finish` publishes with `Release`.
        unsafe { (*this).value.with_mut(|cell| (*cell).write(value)) };
        // Safety: forwarded from this function's contract.
        match unsafe { Self::finish(this, READY) } {
            true => Ok(()),
            // BRANCH: abandoned. Safety: the value was written above and nobody else reads it in `ABANDONED`; the
            // abandon handed the memory to this side.
            false => Err(unsafe { (*this).value.with_mut(|cell| (*cell).assume_init_read()) }),
        }
    }

    /// Completes the slot without a value: the waiting side gets `DISCONNECTED`.
    ///
    /// `true`: delivered, and the waiting side owns the slot's memory: don't touch the slot again. `false`: the waiting
    /// side abandoned the slot first, and the caller owns its memory.
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the one completing side, which calls neither this nor
    /// [`complete`](Self::complete) again.
    pub unsafe fn close(this: *const Self) -> bool {
        // Safety: forwarded from this function's contract.
        unsafe { Self::finish(this, CLOSED) }
    }

    /// A hint for the completing side, before it completes: true if the waiting side gave up, so nobody waits for the
    /// value. It may turn true at any time after it said false.
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the completing side before it completes.
    pub unsafe fn is_abandoned(this: *const Self) -> bool {
        // `Relaxed`: a hint that decides no access to the slot's cells.
        // Safety: `this` is valid, from this function's contract.
        unsafe { (*this).state.load(Ordering::Relaxed) == ABANDONED }
    }

    /// C2 to C4: moves the state to `terminal` (`READY` or `CLOSED`), waking a registered handle. True: delivered (the
    /// waiting side owns the memory). False: abandoned (this side owns it).
    ///
    /// # Safety
    /// As [`complete`](Self::complete), with the value written if `terminal` is `READY`.
    unsafe fn finish(this: *const Self, terminal: u8) -> bool {
        // `Acquire`: the state it acts on carries what the waiting side wrote (the handle, with `WAITING`).
        // Safety: `this` is valid until this side's last touch, which ends the loop.
        let mut state = unsafe { (*this).state.load(Ordering::Acquire) };
        loop {
            match state {
                // C2. Success `Release`: the value's write (C1) happens before the taker's `Acquire` load of `READY`.
                // Failure `Acquire`: as the load above. LAST TOUCH on success.
                // Safety: `this` is valid until this side's last touch.
                EMPTY => match unsafe { (*this).state.compare_exchange_weak(EMPTY, terminal, Ordering::Release, Ordering::Acquire) } {
                    Ok(_) => return true,
                    Err(now) => state = now,
                },
                // C3. Success `Acquire`: the waiting side's write of the handle (published by its `Release`
                // registration) happens before C3a reads it. Failure `Acquire`: as the load above.
                // Safety: `this` is valid until this side's last touch.
                WAITING => match unsafe { (*this).state.compare_exchange_weak(WAITING, WAKING, Ordering::Acquire, Ordering::Acquire) } {
                    Err(now) => state = now,
                    Ok(_) => {
                        // C3a. Safety: the compare-and-swap took the state away from `WAITING`, so the handle is ours, and
                        // it was written before the `Release` we acquired. It is moved out before the terminal store
                        // because that store hands the slot to the waiting side, which may free it at once: nothing of
                        // the slot is used after it, and the wake-up runs on our own copy of the handle.
                        let handle = unsafe { (*this).handle.with_mut(|cell| (*cell).assume_init_read()) };
                        // C3b. `Release`: the value's write, and this side's last use of the slot (the read above),
                        // happen before the taker reads, frees or reuses it. LAST TOUCH of the slot.
                        // Safety: `this` is valid until this store, which is this side's last access.
                        unsafe { (*this).state.store(terminal, Ordering::Release) };
                        // C3c. User code, on a handle this side owns; the slot is not touched.
                        handle.wake();
                        return true;
                    }
                },
                // C4. The waiting side gave up first: the memory is this side's.
                ABANDONED => return false,
                _ => unreachable!("a oneshot was completed twice"),
            }
        }
    }

    // ==== The waiting side ====

    /// The value if it is there: `Ok(Some)`; `Ok(None)` if not yet; `DISCONNECTED` if the slot was closed.
    ///
    /// The slot's memory stays the caller's after `Ok(Some)` and `DISCONNECTED` (the completing side is done with it).
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the waiting side, which has not taken the value nor abandoned.
    pub unsafe fn try_take(this: *const Self) -> Result<Option<T>, GkTreiberChannelError> {
        // `Acquire`: `READY` carries the value's write (C2 or C3b, `Release`).
        // Safety: `this` is valid, from this function's contract.
        match unsafe { (*this).state.load(Ordering::Acquire) } {
            // Safety: seen `READY` with `Acquire`, and the waiting side takes once.
            READY => Ok(Some(unsafe { Self::take(this) })),
            CLOSED => Err(GkTreiberChannelError::DISCONNECTED),
            EMPTY | WAITING | WAKING => Ok(None),
            _ => {
                debug_assert!(false, "a oneshot was taken from after it was taken or abandoned");
                Err(GkTreiberChannelError::DISCONNECTED)
            }
        }
    }

    /// Waits for the value through `waiter`, at most `timeout` (`None`: no limit; a timeout too long for the clock to
    /// add is no limit). `DISCONNECTED` if the slot was closed, `TIMEOUT` if the time passed.
    ///
    /// After `Ok` and `DISCONNECTED` the slot's memory is the caller's (the completing side is done with it). After
    /// `TIMEOUT` the slot is empty or completed, nothing is registered, and the caller may wait again. If
    /// `waiter.handle()` panics, the slot is as before the call. If `waiter.wait()` panics, its handle stays
    /// registered: the caller then abandons, or waits or polls again, which takes the stale handle out first.
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the waiting side, which has not taken the value nor abandoned.
    pub unsafe fn wait<P: GkWaiter<Handle = K>>(
        this: *const Self,
        waiter: &mut P,
        timeout: Option<Duration>,
    ) -> Result<T, GkTreiberChannelError> {
        // W0. A timeout too long to add: no deadline.
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let passed = || deadline.is_some_and(|deadline| Instant::now() >= deadline);
        // W1. (Loom explores no spinning: the loop below yields where it has to wait.)
        #[cfg(not(gk_loom))]
        {
            let backoff = Backoff::new();
            for _ in 0..SPIN_STEPS {
                // `Acquire` is not needed to stop spinning (the loop below loads again), but it costs nothing on a load.
                // Safety: `this` is valid, from this function's contract.
                if unsafe { (*this).state.load(Ordering::Acquire) } != EMPTY {
                    break;
                }
                backoff.spin();
            }
        }
        let backoff = Backoff::new();
        // This call put its own handle into the slot.
        let mut registered = false;
        loop {
            // `Acquire`: the state it acts on carries what the completing side wrote (the value, with `READY`).
            // Safety: `this` is valid, from this function's contract.
            match unsafe { (*this).state.load(Ordering::Acquire) } {
                // W2. Safety: seen `READY` with `Acquire`, and the waiting side takes once.
                READY => return Ok(unsafe { Self::take(this) }),
                CLOSED => return Err(GkTreiberChannelError::DISCONNECTED),
                // W3. The completer is between C3 and C3b: a few instructions, no user code.
                WAKING => {
                    snooze(&backoff);
                    continue;
                }
                // W4.
                EMPTY => {
                    // BRANCH: checked before the handle, so a zero timeout is a try
                    if passed() {
                        return Err(GkTreiberChannelError::TIMEOUT);
                    }
                    // User code, nothing registered: a panic leaves the slot as it was.
                    let handle = waiter.handle();
                    // Safety: forwarded from this function's contract; the state was `EMPTY`.
                    if !unsafe { Self::register(this, handle) } {
                        continue;
                    }
                    registered = true;
                }
                // W4b. A handle left by an earlier poll, or by a wait that unwound, would wake someone else: take it out
                // and register our own.
                WAITING if !registered => {
                    // Safety: forwarded from this function's contract.
                    drop(unsafe { Self::retract(this) });
                    continue;
                }
                // `wait` returned early; our handle is still in the slot.
                WAITING => {}
                _ => {
                    debug_assert!(false, "a oneshot was waited on after it was taken or abandoned");
                    return Err(GkTreiberChannelError::DISCONNECTED);
                }
            }
            // W5. User code, with our handle registered.
            waiter.wait(deadline.map(|deadline| deadline.saturating_duration_since(Instant::now())));
            // W6. BRANCH: the time passed. If the retract fails, the completing side has the handle: the loop takes
            // what came.
            if passed() {
                // Safety: forwarded from this function's contract.
                if let Some(handle) = unsafe { Self::retract(this) } {
                    drop(handle);
                    return Err(GkTreiberChannelError::TIMEOUT);
                }
            }
        }
    }

    /// Gives up: after this the waiting side calls nothing on the slot. Runs no user code, and returns what it found:
    /// a value that had arrived, a handle that was registered, and who owns the memory.
    ///
    /// With `completer_owns == true` the caller must not touch the slot again: the completing side frees it. The caller
    /// drops `value` and `handle` (user code) after it has dealt with the memory.
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the waiting side, once, and nothing after it.
    pub unsafe fn abandon(this: *const Self) -> GkOneshotAbandoned<T, K> {
        let mut left = GkOneshotAbandoned { completer_owns: false, value: None, handle: None };
        let backoff = Backoff::new();
        loop {
            // `Acquire`: the state it acts on carries what the completing side wrote (the value, with `READY`).
            // Safety: `this` is valid until this side's last touch, which ends the loop.
            match unsafe { (*this).state.load(Ordering::Acquire) } {
                // A1. Then `EMPTY`, or the completer took the handle: look again either way.
                // Safety: forwarded from this function's contract.
                WAITING => {
                    if let Some(handle) = unsafe { Self::retract(this) } {
                        left.handle = Some(handle);
                    }
                }
                // A2. Success `Release`: this side's last use of the slot (R's read of the handle) happens before the
                // completing side frees or reuses it. Failure `Acquire`: as the load above. LAST TOUCH on success.
                // Safety: `this` is valid, from this function's contract.
                EMPTY => {
                    if unsafe { (*this).state.compare_exchange(EMPTY, ABANDONED, Ordering::Release, Ordering::Acquire) }.is_ok() {
                        left.completer_owns = true;
                        return left;
                    }
                }
                // The completer is between C3 and C3b: a few instructions, no user code.
                WAKING => snooze(&backoff),
                // A3. Safety: seen `READY` with `Acquire`, and the waiting side takes once.
                READY => {
                    left.value = Some(unsafe { Self::take(this) });
                    return left;
                }
                CLOSED | TAKEN => return left,
                _ => unreachable!("a oneshot was abandoned twice"),
            }
        }
    }

    /// T: moves the value out. The memory stays the waiting side's.
    ///
    /// # Safety
    /// The waiting side saw `READY` with `Acquire`, and has not taken the value.
    unsafe fn take(this: *const Self) -> T {
        // Safety: `READY`, seen with `Acquire`, comes after the value's write (C1) by a `Release` store; the completing
        // side touches the slot no more, and the waiting side takes once.
        let value = unsafe { (*this).value.with_mut(|cell| (*cell).assume_init_read()) };
        // `Relaxed`: a state only the owner of the memory (this side) reads afterwards.
        // Safety: `this` is valid, from this function's contract.
        unsafe { (*this).state.store(TAKEN, Ordering::Relaxed) };
        value
    }

    /// R: takes a registered handle back. `Some`: it is the waiting side's again, and the state `EMPTY`. `None`: the
    /// completing side has it (`WAKING`) or is done.
    ///
    /// # Safety
    /// Called by the waiting side.
    unsafe fn retract(this: *const Self) -> Option<K> {
        // Success `Acquire`: nothing of the completer's is read; it only keeps the success and failure sides alike.
        // Failure `Acquire`: the state the caller acts on next carries what the completer wrote.
        // Safety: `this` is valid, from this function's contract.
        match unsafe { (*this).state.compare_exchange(WAITING, EMPTY, Ordering::Acquire, Ordering::Acquire) } {
            // Safety: the compare-and-swap took the state away from `WAITING`, so the handle is ours; this side wrote it.
            Ok(_) => Some(unsafe { (*this).handle.with_mut(|cell| (*cell).assume_init_read()) }),
            Err(_) => None,
        }
    }

    /// W4 and P4: puts `handle` into the slot and registers it. True: registered. False: the completion came first,
    /// and the handle was dropped (user code; the slot is not touched by it).
    ///
    /// # Safety
    /// Called by the waiting side, which saw `EMPTY` and has no handle registered.
    unsafe fn register(this: *const Self, handle: K) -> bool {
        // Safety: the state is `EMPTY` and only this side leaves `EMPTY` towards `WAITING`, so the completing side does
        // not touch the handle's cell until the compare-and-swap below publishes it. If that fails, the completion
        // happened without the handle, and it is still ours to take back out.
        unsafe { (*this).handle.with_mut(|cell| (*cell).write(handle)) };
        // Success `Release`: the handle's write happens before C3a. Failure `Acquire`: the caller's next load acts on
        // the state, which carries what the completer wrote.
        // Safety: `this` is valid, from this function's contract.
        match unsafe { (*this).state.compare_exchange(EMPTY, WAITING, Ordering::Release, Ordering::Acquire) } {
            Ok(_) => true,
            Err(_) => {
                // Safety: as the comment above says; read once, then dropped.
                drop(unsafe { (*this).handle.with_mut(|cell| (*cell).assume_init_read()) });
                false
            }
        }
    }
}

impl<T> GkOneshotSlot<T, Waker> {
    /// Polls for the value from an async task: `Ready(Ok)` with the value, `Ready(Err(DISCONNECTED))` if the slot was
    /// closed, `Pending` with the task's waker registered (or, while the completion is a few instructions away, with
    /// the task asked to poll again). Never waits.
    ///
    /// After `Ready` the slot's memory is the caller's. Polling with another task's waker replaces the one registered.
    ///
    /// # Safety
    /// The roles of [`GkOneshotSlot`]: called by the waiting side, which has not taken the value nor abandoned.
    pub unsafe fn poll_take(this: *const Self, cx: &mut Context<'_>) -> Poll<Result<T, GkTreiberChannelError>> {
        loop {
            // `Acquire`: the state it acts on carries what the completing side wrote (the value, with `READY`).
            // Safety: `this` is valid, from this function's contract.
            let handle = match unsafe { (*this).state.load(Ordering::Acquire) } {
                // P1. Safety: seen `READY` with `Acquire`, and the waiting side takes once.
                READY => return Poll::Ready(Ok(unsafe { Self::take(this) })),
                CLOSED => return Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)),
                // P2. The completer may wake the handle of an earlier task: ask for another poll ourselves, never wait.
                WAKING => {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                // P3. Safety: forwarded from this function's contract.
                WAITING => match unsafe { Self::retract(this) } {
                    None => continue,
                    // BRANCH: the same task as last time keeps its waker, without a clone
                    Some(old) if old.will_wake(cx.waker()) => old,
                    Some(old) => {
                        // Cloned before the old one is dropped: if the clone panics, the unwind drops `old`, and the
                        // slot is `EMPTY`.
                        let new = cx.waker().clone();
                        drop(old);
                        new
                    }
                },
                // User code, nothing registered.
                EMPTY => cx.waker().clone(),
                _ => {
                    debug_assert!(false, "a oneshot was polled after it was taken or abandoned");
                    return Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED));
                }
            };
            // P4. Safety: forwarded from this function's contract; the state was `EMPTY` (after P3's retract too).
            if unsafe { Self::register(this, handle) } {
                return Poll::Pending;
            }
        }
    }
}

impl<T, K: GkWakeHandle> Default for GkOneshotSlot<T, K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, K: GkWakeHandle> Drop for GkOneshotSlot<T, K> {
    /// Drops a value never taken (`READY`) or a handle still registered (`WAITING`). Exclusive access: no ordering.
    fn drop(&mut self) {
        #[cfg(not(gk_loom))]
        let state = *self.state.get_mut();
        #[cfg(gk_loom)]
        let state = self.state.with_mut(|state| *state);
        match state {
            // Safety: `READY` holds the written value, never taken; `&mut self` excludes every other access.
            READY => unsafe { self.value.with_mut(|cell| (*cell).assume_init_drop()) },
            // Safety: `WAITING` holds the registered handle, never claimed; `&mut self` excludes every other access.
            WAITING => unsafe { self.handle.with_mut(|cell| (*cell).assume_init_drop()) },
            // Every other state holds nothing.
            _ => {}
        }
    }
}

impl<T, K: GkWakeHandle> fmt::Debug for GkOneshotSlot<T, K> {
    /// `GkOneshotSlot(..)`: the state is not read (the slot may be in use by both sides).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GkOneshotSlot(..)")
    }
}
