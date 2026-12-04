//! A oneshot: one call, whose sender waits for the reply on the node it sent.
//!
//! [`gk_oneshot`], [`gk_oneshot_with`] and [`GkTreiberPool::oneshot`] make a [`GkOneshotNode`] and hand out its two
//! ends. The [`GkOneshotSender`] goes to whoever answers: as a value through a
//! [`GkTreiberChannel`](crate::GkTreiberChannel), or, as the raw node of [`GkOneshotSender::into_raw`], as a job of a
//! [`GkTreiberMpmc`](crate::GkTreiberMpmc), a parking stack or a plain stack. It carries a payload (the request) and
//! sends the one reply. The [`GkOneshotReceiver`] stays with the caller, which waits for the reply through a
//! [`GkWaiter`] (an OS thread, a green thread, a loop that runs other work), with a timeout, without waiting, or as a
//! `Future` when the handle is a [`Waker`].
//!
//! A call through the channel: a server answers every request with the request plus one.
//!
//! ```
//! use adaptif_gatotkaca_utils::{GkOneshotPool, GkOneshotSender, GkThreadWaiter, GkThreadWakeHandle, GkTreiberChannel};
//! use std::thread;
//!
//! type Call = GkOneshotSender<u64, GkThreadWakeHandle, u64>;
//! let channel = GkTreiberChannel::<Call>::new();
//! let mut requests = channel.receiver().unwrap();
//! let mut sender = channel.sender().unwrap(); // before the server starts: with no sender, `recv` is `DISCONNECTED`
//! let server = thread::spawn(move || {
//!     // Ends when every sender of the channel is gone.
//!     while let Ok(call) = requests.recv() {
//!         let request = *call.payload();
//!         let _ = call.send(request + 1); // `Err`: the caller gave up
//!     }
//! });
//! let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new(); // a call allocates nothing
//! for request in 0..3 {
//!     let (call, reply) = pool.oneshot(request).ok().unwrap();
//!     assert!(sender.send(call).is_ok());
//!     assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(request + 1));
//! }
//! drop(sender);
//! server.join().unwrap();
//! ```
//!
//! A call through the job queue: the node is the job, and a worker rebuilds the sender from it.
//!
//! ```
//! use adaptif_gatotkaca_utils::{GkOneshotNode, GkOneshotPool, GkOneshotSender, GkThreadWaiter, GkThreadWakeHandle, GkTreiberMpmc};
//! use std::thread;
//!
//! type Job = GkOneshotNode<u64, GkThreadWakeHandle, u64>;
//! let queue = GkTreiberMpmc::<Job>::new();
//! let mut lane = queue.lane().unwrap();
//! let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
//! let (call, reply) = pool.oneshot(41).ok().unwrap();
//! // Safety: a node fresh from the pool, in no other queue; the call is not touched again here.
//! unsafe { lane.push(call.into_raw()) };
//! let worker = thread::spawn(move || {
//!     loop {
//!         if let Some(jobs) = queue.try_reap() {
//!             for job in jobs {
//!                 // Safety: from `into_raw` above, handed out once by the queue.
//!                 let call = unsafe { GkOneshotSender::from_raw(job) };
//!                 let request = *call.payload();
//!                 let _ = call.send(request + 1);
//!             }
//!             return;
//!         }
//!         thread::yield_now(); // a real pool parks its workers: see the module docs of `mpmc`
//!     }
//! });
//! assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(42));
//! worker.join().unwrap();
//! ```
//!
//! A job that is never run is closed by [`TreiberNode::drop_node`] when its queue is dropped, and a call still in a
//! channel when the channel's receiver is dropped is closed with it: the caller gets
//! [`DISCONNECTED`](GkTreiberChannelError::DISCONNECTED). A send to a caller that gave up hands the reply back.
//!
//! Who sends the node home (back to its pool, or to the heap), once both ends are done with it:
//!
//! | How the call ended | Who recycles the node |
//! |---|---|
//! | the receiver took the reply, or got `DISCONNECTED` | the receiver |
//! | the receiver was dropped after the reply arrived or the sender was dropped | the receiver's drop |
//! | the receiver was dropped first, then the sender sent (`Err(value)`) or was dropped | the sender |
//! | the receiver timed out | nobody yet: it may wait again, or be dropped |
//!
//! Below the node is [`GkOneshotSlot`], the raw state machine, for a node of your own. The waiting side waits through
//! a [`GkWaiter`] (or polls through [`poll_take`](GkOneshotSlot::poll_take)) and gives the slot an owned
//! [`GkWakeHandle`]; the completing side moves that handle out before it publishes the outcome, so no wake-up runs on
//! memory the waiting side may already have freed. Each side learns from its last call whether the slot's memory is
//! now its own.

// ==== Import Definition ====

use super::channel_memory::{GkChannelMemory, GkHeapMemory};
use super::channel_waker::{GkThreadWakeHandle, GkWaiter, GkWakeHandle};
use super::pool::{GkPoolBox, GkTreiberPool};
use super::wake_slot::UnsafeCell;
use super::{GkTreiberChannelError, snooze};
use crate::treiber_stack::TreiberNode;
use crossbeam_utils::Backoff;

use std::{
    fmt,
    future::Future,
    mem::{self, ManuallyDrop, MaybeUninit},
    panic::{RefUnwindSafe, UnwindSafe},
    pin::Pin,
    ptr::NonNull,
    // The node's link synchronises nothing (always `Relaxed`, by the queues), so it stays a `std` atomic under loom too.
    sync::atomic::{AtomicPtr, Ordering},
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
/// The raw state machine: it owns no memory and frees none. [`GkOneshotNode`] is the safe form.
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

// ==== Node Definition ====

/// One call: a payload on its way to whoever will answer, and room for the answer and for the handle that wakes the
/// caller. A [`TreiberNode`], so it can be pushed as a job; made by [`gk_oneshot`], [`gk_oneshot_with`] or
/// [`GkTreiberPool::oneshot`], which hand out its two ends.
pub struct GkOneshotNode<T, K: GkWakeHandle = GkThreadWakeHandle, P = ()> {
    /// The queue's link while the node is queued.
    next: AtomicPtr<Self>,
    /// The reply, the caller's handle and the state of the call.
    slot: GkOneshotSlot<T, K>,
    /// The request. Only the sender reads or writes it while the sender exists; whoever recycles the node drops it.
    payload: UnsafeCell<P>,
}

// Safety: moving a node moves its reply (`T: Send`) and its payload (`P: Send`) to another thread; the handle is `Send`
// by `GkWakeHandle`'s bound.
unsafe impl<T: Send, K: GkWakeHandle, P: Send> Send for GkOneshotNode<T, K, P> {}
// Safety: a shared reference reaches only the link (an atomic): `next` and `value` are all a `&GkOneshotNode` gives
// out, and the slot and the payload are reached only through the ends, by raw pointers.
unsafe impl<T: Send, K: GkWakeHandle, P: Send> Sync for GkOneshotNode<T, K, P> {}

impl<T, K: GkWakeHandle, P> GkOneshotNode<T, K, P> {
    /// A node that nothing was sent through yet, to put into a box of your own choosing.
    pub fn new(payload: P) -> Self {
        Self { next: AtomicPtr::new(std::ptr::null_mut()), slot: GkOneshotSlot::new(), payload: UnsafeCell::new(payload) }
    }

    /// The two ends of a node. The node goes back where the box came from once both ends are done with it.
    pub fn split(node: GkPoolBox<Self>) -> (GkOneshotSender<T, K, P>, GkOneshotReceiver<T, K, P>) {
        // M. One pointer, made by the box, for both ends: it reaches the whole block.
        let node = GkPoolBox::into_raw(node);
        (GkOneshotSender { node }, GkOneshotReceiver { node: Some(node) })
    }

    /// The payload of a node that was never split.
    fn into_payload(self) -> P {
        let Self { next: _, slot: _, payload } = self;
        // Safety: the cell is ours (`self` was owned), and the payload is read out once; the cell is forgotten below
        // without dropping it again.
        let value = payload.with_mut(|payload| unsafe { payload.read() });
        mem::forget(payload);
        value
    }
}

impl<T, K: GkWakeHandle, P> TreiberNode for GkOneshotNode<T, K, P> {
    type Value = ();

    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    fn value(&self) -> &() {
        &()
    }

    /// A node still queued when its queue is dropped: the call is closed, and its receiver gets `DISCONNECTED`.
    unsafe fn drop_node(ptr: *mut Self) {
        // BRANCH: a null pointer is ignored
        if let Some(node) = NonNull::new(ptr) {
            // Safety: a queued node is the raw pointer of a sender (`into_raw`), handed back by the queue once (this
            // function's contract: nothing else still uses it).
            drop(unsafe { GkOneshotSender::from_raw(node) });
        }
    }
}

/// The slot of `node`, as a raw place: never a reference to the node, which the other end may free.
///
/// # Safety
/// `node` is valid (this end has not given it away).
#[inline(always)]
unsafe fn slot_of<T, K: GkWakeHandle, P>(node: NonNull<GkOneshotNode<T, K, P>>) -> *const GkOneshotSlot<T, K> {
    // Safety: forwarded from this function's contract; a place projection, no reference is made.
    unsafe { &raw const (*node.as_ptr()).slot }
}

/// Recycles the node: drops its value in place (the slot's `Drop`, then the payload's) and sends the block home.
///
/// # Safety
/// The caller is the end the slot named as the owner of the memory, `node` came from [`GkOneshotNode::split`], and
/// nothing uses the node afterwards.
#[inline]
unsafe fn recycle<T, K: GkWakeHandle, P>(node: NonNull<GkOneshotNode<T, K, P>>) {
    // Safety: forwarded from this function's contract; `split` made the pointer with `GkPoolBox::into_raw`, and the
    // box is made once (by the one owner).
    drop(unsafe { GkPoolBox::from_raw(node) });
}

// ==== Sender Definition ====

/// The completing end: it reads the payload, then sends the one value. `Send`, not `Sync`.
pub struct GkOneshotSender<T, K: GkWakeHandle = GkThreadWakeHandle, P = ()> {
    node: NonNull<GkOneshotNode<T, K, P>>,
}

// Safety: the sender moves the value to the receiver's thread and uses the payload on its own (`T: Send`, `P: Send`);
// the handle it wakes is `Send` by `GkWakeHandle`. Everything it shares with the receiver goes through the slot's
// protocol.
unsafe impl<T: Send, K: GkWakeHandle, P: Send> Send for GkOneshotSender<T, K, P> {}
// A panic inside a sender's call leaves the slot in one of its states (every change is one atomic step) and the payload
// as the caller's code left it, as `std::sync::mpsc::Sender` does.
impl<T, K: GkWakeHandle, P> UnwindSafe for GkOneshotSender<T, K, P> {}
// As `UnwindSafe`: a shared sender gives out only `&P` and the `is_closed` hint.
impl<T, K: GkWakeHandle, P> RefUnwindSafe for GkOneshotSender<T, K, P> {}

impl<T, K: GkWakeHandle, P> GkOneshotSender<T, K, P> {
    /// Completes the call and wakes the receiver if it sleeps. `Ok`: the receiver takes the value or, if it is
    /// dropped first, drops it. `Err(value)`: the receiver is gone already.
    ///
    /// A wake-up that panics leaves this call after the value was delivered: don't send it again.
    pub fn send(self, value: T) -> Result<(), T> {
        // S. The sender's drop (SD) must not run: this is the one completion.
        let node = Self::into_raw(self);
        // Safety: this end is the one completing side, and completes once (`self` was consumed); the node is valid
        // until this call hands it over.
        match unsafe { GkOneshotSlot::complete(slot_of(node), value) } {
            // LAST TOUCH: the node is the receiver's, which may have recycled it already.
            Ok(()) => Ok(()),
            Err(value) => {
                // BRANCH: abandoned first. Safety: `complete` handed the memory to this end, and nothing uses the node
                // afterwards.
                unsafe { recycle(node) };
                Err(value)
            }
        }
    }

    /// The request this call carries.
    pub fn payload(&self) -> &P {
        // Safety: only the sender reads or writes the payload while it exists, and whoever recycles the node drops it
        // after the sender's last touch (the slot's orderings carry that edge); the reference lives no longer than
        // `&self`.
        unsafe { &*(*self.node.as_ptr()).payload.with_mut(|payload| payload) }
    }

    /// The request this call carries, to change it.
    pub fn payload_mut(&mut self) -> &mut P {
        // Safety: as `payload`, and `&mut self` excludes every other reference into the payload.
        unsafe { &mut *(*self.node.as_ptr()).payload.with_mut(|payload| payload) }
    }

    /// True if the receiver is gone: nobody waits for the value. A hint that can turn true at any time.
    pub fn is_closed(&self) -> bool {
        // Safety: the completing side, which has not completed (it still exists), so the node is valid.
        unsafe { GkOneshotSlot::is_abandoned(slot_of(self.node)) }
    }

    /// The node as a pointer, to push it as a job. The call stays open.
    pub fn into_raw(self) -> NonNull<GkOneshotNode<T, K, P>> {
        ManuallyDrop::new(self).node
    }

    /// Turns a pointer from [`into_raw`](Self::into_raw) back into the sender.
    ///
    /// # Safety
    /// `node` must come from `into_raw` (directly, or handed back by this crate's stacks and queues), once.
    pub unsafe fn from_raw(node: NonNull<GkOneshotNode<T, K, P>>) -> Self {
        Self { node }
    }
}

impl<T, K: GkWakeHandle, P> Drop for GkOneshotSender<T, K, P> {
    /// Closes the call: the receiver gets `DISCONNECTED`.
    fn drop(&mut self) {
        let node = self.node;
        // SD. Safety: this end is the one completing side, and completes once (it is being dropped).
        // BRANCH: abandoned first, so the memory is this end's; otherwise LAST TOUCH, the node is the receiver's
        if !unsafe { GkOneshotSlot::close(slot_of(node)) } {
            // Safety: `close` handed the memory to this end, and nothing uses the node afterwards.
            unsafe { recycle(node) };
        }
    }
}

// ==== Receiver Definition ====

/// The waiting end. `Send`, not `Sync`. With `K = Waker` it is a `Future`.
///
/// After it has returned a value or `DISCONNECTED` it is spent: `try_recv`, `recv_timeout` and `poll` return
/// `DISCONNECTED`, and its drop does nothing.
pub struct GkOneshotReceiver<T, K: GkWakeHandle = GkThreadWakeHandle, P = ()> {
    /// `None` once spent: the node was recycled.
    node: Option<NonNull<GkOneshotNode<T, K, P>>>,
}

// Safety: the receiver takes the value on its own thread (`T: Send`), and may recycle the node there, which drops the
// payload (`P: Send`); the handle it registers is `Send` by `GkWakeHandle`. Everything it shares with the sender goes
// through the slot's protocol.
unsafe impl<T: Send, K: GkWakeHandle, P: Send> Send for GkOneshotReceiver<T, K, P> {}
// A panic inside a receive leaves the slot in one of its states (every change is one atomic step), and the receiver
// keeps the node until it is spent or dropped.
impl<T, K: GkWakeHandle, P> UnwindSafe for GkOneshotReceiver<T, K, P> {}
// As `UnwindSafe`: a shared receiver gives out nothing.
impl<T, K: GkWakeHandle, P> RefUnwindSafe for GkOneshotReceiver<T, K, P> {}
// It never pins the value, which lives in the node.
impl<T, K: GkWakeHandle, P> Unpin for GkOneshotReceiver<T, K, P> {}

impl<T, K: GkWakeHandle, P> GkOneshotReceiver<T, K, P> {
    /// Waits for the value. `DISCONNECTED` if the sender was dropped without sending.
    pub fn recv<W: GkWaiter<Handle = K>>(mut self, waiter: &mut W) -> Result<T, GkTreiberChannelError> {
        self.receive(waiter, None)
    }

    /// Like `recv`, but gives up with `TIMEOUT` after `timeout`; the receiver can then be used again.
    /// A timeout too long for the clock to add waits without a limit.
    pub fn recv_timeout<W: GkWaiter<Handle = K>>(&mut self, waiter: &mut W, timeout: Duration) -> Result<T, GkTreiberChannelError> {
        self.receive(waiter, Some(timeout))
    }

    /// The value if it is there: `Ok(None)` if not yet, `DISCONNECTED` if it will never come.
    pub fn try_recv(&mut self) -> Result<Option<T>, GkTreiberChannelError> {
        // BRANCH: spent
        let Some(node) = self.node else { return Err(GkTreiberChannelError::DISCONNECTED) };
        // Safety: the one waiting side, not spent (it has not taken the value) and not abandoned (it exists).
        let result = unsafe { GkOneshotSlot::try_take(slot_of(node)) };
        // BRANCH: the value was taken or will never come: the memory is ours
        if !matches!(result, Ok(None)) {
            self.node = None;
            // Safety: after `Ok(Some)` and `DISCONNECTED` the completing side is done with the node; spent above.
            unsafe { recycle(node) };
        }
        result
    }

    /// RV: `recv` and `recv_timeout`.
    fn receive<W: GkWaiter<Handle = K>>(&mut self, waiter: &mut W, timeout: Option<Duration>) -> Result<T, GkTreiberChannelError> {
        // BRANCH: spent
        let Some(node) = self.node else { return Err(GkTreiberChannelError::DISCONNECTED) };
        // May unwind (the waiter's code): `self` keeps the node, and its drop abandons.
        // Safety: the one waiting side, not spent and not abandoned.
        let result = unsafe { GkOneshotSlot::wait(slot_of(node), waiter, timeout) };
        // BRANCH: the value was taken or will never come: the memory is ours
        if result.as_ref().err() != Some(&GkTreiberChannelError::TIMEOUT) {
            self.node = None;
            // Safety: after `Ok` and `DISCONNECTED` the completing side is done with the node; spent above. A panic
            // of the payload's `Drop` drops `result` on the way out, and the block is home by then.
            unsafe { recycle(node) };
        }
        result
    }
}

impl<T, P> Future for GkOneshotReceiver<T, Waker, P> {
    type Output = Result<T, GkTreiberChannelError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // BRANCH: spent
        let Some(node) = this.node else { return Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)) };
        // Safety: the one waiting side, not spent and not abandoned.
        let poll = unsafe { GkOneshotSlot::poll_take(slot_of(node), cx) };
        // BRANCH: the value was taken or will never come: the memory is ours
        if poll.is_ready() {
            this.node = None;
            // Safety: after `Ready` the completing side is done with the node; spent above.
            unsafe { recycle(node) };
        }
        poll
    }
}

impl<T, K: GkWakeHandle, P> Drop for GkOneshotReceiver<T, K, P> {
    /// Gives up: a later send hands its value back. A value that arrived and a handle still registered are dropped.
    fn drop(&mut self) {
        // BRANCH: spent, nothing to do
        let Some(node) = self.node.take() else { return };
        // RD. Declared first, so it is dropped last, also by an unwind out of the drops below.
        let mut home = None;
        // No user code. Safety: the one waiting side, not spent, and it calls nothing on the slot afterwards.
        let left = unsafe { GkOneshotSlot::abandon(slot_of(node)) };
        // BRANCH: the completion was done: the memory is still ours; otherwise LAST TOUCH, the sender recycles
        if !left.completer_owns {
            // Safety: `completer_owns == false`: this end owns the node, `split` made the pointer with
            // `GkPoolBox::into_raw`, and the box is made once; nothing else uses the node afterwards.
            home = Some(unsafe { GkPoolBox::from_raw(node) });
        }
        let GkOneshotAbandoned { value, handle, .. } = left;
        // User code, on values this end owns; the node is touched only by `home`'s drop, after them.
        drop(value);
        drop(handle);
        drop(home);
    }
}

// ==== Constructors ====

/// A oneshot on a node of its own from the heap.
pub fn gk_oneshot<T, K: GkWakeHandle>() -> (GkOneshotSender<T, K>, GkOneshotReceiver<T, K>) {
    gk_oneshot_with(())
}

/// The same, with a payload for the completing end.
pub fn gk_oneshot_with<T, K: GkWakeHandle, P>(payload: P) -> (GkOneshotSender<T, K, P>, GkOneshotReceiver<T, K, P>) {
    GkOneshotNode::split(GkPoolBox::new(GkOneshotNode::new(payload)))
}

/// A pool of oneshot nodes.
pub type GkOneshotPool<T, K = GkThreadWakeHandle, P = (), M = GkHeapMemory> = GkTreiberPool<GkOneshotNode<T, K, P>, M>;

impl<T, K: GkWakeHandle, P, M: GkChannelMemory> GkTreiberPool<GkOneshotNode<T, K, P>, M> {
    /// A oneshot on a node of this pool. Hands the payload back if the pool has no node (see `alloc`).
    // The two ends written out, as `split` returns them, rather than an alias the reader has to look up.
    #[allow(clippy::type_complexity)]
    pub fn oneshot(&mut self, payload: P) -> Result<(GkOneshotSender<T, K, P>, GkOneshotReceiver<T, K, P>), P> {
        match self.alloc(GkOneshotNode::new(payload)) {
            Ok(node) => Ok(GkOneshotNode::split(node)),
            // BRANCH: bounded and every node out, or no memory for another block
            Err(node) => Err(node.into_payload()),
        }
    }
}
