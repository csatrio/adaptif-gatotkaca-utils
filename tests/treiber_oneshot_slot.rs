//! `GkOneshotSlot`, the raw state machine of a oneshot, and the waiting abstraction it wakes through (`GkWaiter`,
//! `GkWakeHandle` and the shipped waiters).
//!
//! The tests own each slot's memory themselves: a `Box` turned into a raw pointer, freed by the side the functions say
//! owns it. So Miri reports a use of the slot after a side's last touch.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GkOneshotSlot, GkTaskThreadWaiter, GkThreadWaiter, GkThreadWakeHandle, GkTreiberChannelError, GkWaiter, GkWakeHandle, gk_dispatch,
};

use std::{
    cell::RefCell,
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    rc::Rc,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    thread,
    time::{Duration, Instant},
};

// ==== Helpers ====

/// Runs `f` on a thread. Fails the test if it takes longer than `seconds` (at most [`LIMIT`]), and passes on its panic,
/// so a failed assertion and a hang look different.
#[track_caller]
fn within<R: Send + 'static>(seconds: u64, f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    let thread = thread::spawn(move || {
        let _ = tx.send(f());
    });
    let limit = if cfg!(miri) { LIMIT } else { seconds.min(LIMIT) };
    match rx.recv_timeout(Duration::from_secs(limit)) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Disconnected) => resume_unwind(thread.join().unwrap_err()),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("HANG: not finished after {limit} s"),
    }
}

/// The longest wait, in seconds. Miri's clock counts interpreted steps, not real time, so there the real limit has to
/// come from whatever runs the test.
const LIMIT: u64 = if cfg!(miri) { 40 } else { 25 };

/// A workload: `full`, or `small` under Miri.
const fn load(full: u64, small: u64) -> u64 {
    if cfg!(miri) { small } else { full }
}

/// Unwinds without the panic hook's message.
fn planned_panic() -> ! {
    resume_unwind(Box::new("planned"))
}

/// True if `f` unwinds with [`planned_panic`]; any other panic goes on.
fn unwinds(f: impl FnOnce()) -> bool {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(()) => false,
        Err(panic) if panic.downcast_ref::<&str>() == Some(&"planned") => true,
        Err(panic) => resume_unwind(panic),
    }
}

/// A slot on the heap, shared as a raw pointer the way a node's slot is. Freed by whichever side is told it owns it.
struct Slot<T, K: GkWakeHandle = GkThreadWakeHandle>(*const GkOneshotSlot<T, K>);

impl<T, K: GkWakeHandle> Clone for Slot<T, K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T, K: GkWakeHandle> Copy for Slot<T, K> {}

// Safety: the slot is `Send` and `Sync` for `T: Send`; who touches it when is what the tests check.
unsafe impl<T: Send, K: GkWakeHandle> Send for Slot<T, K> {}

impl<T, K: GkWakeHandle> Slot<T, K> {
    fn new() -> Self {
        Self(Box::into_raw(Box::new(GkOneshotSlot::new())))
    }

    /// The pointer. (A method, so a closure captures the whole `Slot`, which is `Send`, not its field.)
    fn get(self) -> *const GkOneshotSlot<T, K> {
        self.0
    }

    /// # Safety
    /// The caller owns the slot's memory, and nothing uses it afterwards.
    unsafe fn free(self) {
        // Safety: from `Box::into_raw` in `new`; forwarded.
        drop(unsafe { Box::from_raw(self.0.cast_mut()) });
    }
}

/// A payload that counts its drops.
#[derive(Debug)]
struct Tracked(Arc<AtomicUsize>);

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A waiter that must never be asked for anything: the value is there, or the timeout is zero.
struct Never;

impl GkWaiter for Never {
    type Handle = GkThreadWakeHandle;

    fn handle(&mut self) -> GkThreadWakeHandle {
        panic!("handle() called, but the wait needed no handle")
    }

    fn wait(&mut self, _timeout: Option<Duration>) {
        panic!("wait() called, but the wait needed no sleep")
    }
}

/// A waiter that says when it is about to sleep: once it is in `wait`, its handle is registered.
struct Flagged<W> {
    inner: W,
    asleep: Arc<AtomicBool>,
}

impl<W: GkWaiter> GkWaiter for Flagged<W> {
    type Handle = W::Handle;

    fn handle(&mut self) -> W::Handle {
        self.inner.handle()
    }

    fn wait(&mut self, timeout: Option<Duration>) {
        self.asleep.store(true, Ordering::SeqCst);
        self.inner.wait(timeout);
    }
}

/// Waits (yielding) until `flag` is set.
fn until(flag: &AtomicBool) {
    while !flag.load(Ordering::SeqCst) {
        thread::yield_now();
    }
}

/// A handle that counts its wake-ups.
struct Count(Arc<AtomicUsize>);

impl GkWakeHandle for Count {
    fn wake(self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// What happened to the wakers of one [`Probe`].
#[derive(Default)]
struct Probe {
    clones: AtomicUsize,
    wakes: AtomicUsize,
    drops: AtomicUsize,
    panics_on_wake: AtomicBool,
}

impl Probe {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn panicking() -> Arc<Self> {
        let probe = Self::new();
        probe.panics_on_wake.store(true, Ordering::SeqCst);
        probe
    }

    /// A waker that counts what is done with it and its clones. Waking by value or dropping ends a waker.
    fn waker(self: &Arc<Self>) -> Waker {
        // A `static`, so every waker of a probe points at the same table, as `will_wake` needs.
        static VTABLE: RawWakerVTable = RawWakerVTable::new(
            |data| {
                // Safety: `data` is a leaked `Arc<Probe>`, alive while a waker is; the new waker owns the new count.
                unsafe {
                    (*data.cast::<Probe>()).clones.fetch_add(1, Ordering::SeqCst);
                    Arc::increment_strong_count(data.cast::<Probe>());
                }
                RawWaker::new(data, &VTABLE)
            },
            |data| {
                // Safety: waking by value gives up the waker's count.
                let this = unsafe { Arc::from_raw(data.cast::<Probe>()) };
                this.wakes.fetch_add(1, Ordering::SeqCst);
                if this.panics_on_wake.load(Ordering::SeqCst) {
                    drop(this);
                    planned_panic();
                }
            },
            |data| {
                // Safety: `data` is alive while this waker is.
                let this = unsafe { &*data.cast::<Probe>() };
                this.wakes.fetch_add(1, Ordering::SeqCst);
                if this.panics_on_wake.load(Ordering::SeqCst) {
                    planned_panic();
                }
            },
            |data| {
                // Safety: dropping gives up the waker's count.
                let this = unsafe { Arc::from_raw(data.cast::<Probe>()) };
                this.drops.fetch_add(1, Ordering::SeqCst);
            },
        );
        // Safety: the functions above keep the contract of `RawWaker`.
        unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(self.clone()).cast(), &VTABLE)) }
    }

    fn clones(&self) -> usize {
        self.clones.load(Ordering::SeqCst)
    }

    fn wakes(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }

    fn drops(&self) -> usize {
        self.drops.load(Ordering::SeqCst)
    }

    /// Wakers alive that came from this probe, the test's own included.
    fn alive(self: &Arc<Self>) -> usize {
        Arc::strong_count(self) - 1
    }
}

/// Polls `slot` once with `waker`.
///
/// # Safety
/// As [`GkOneshotSlot::poll_take`].
unsafe fn poll<T>(slot: Slot<T, Waker>, waker: &Waker) -> Poll<Result<T, GkTreiberChannelError>> {
    // Safety: forwarded.
    unsafe { GkOneshotSlot::poll_take(slot.get(), &mut Context::from_waker(waker)) }
}

// ==== Completed first ====

/// C2 then W2: a waiter whose `handle` and `wait` panic is never called.
#[test]
fn a_value_completed_first_is_taken_without_waiting() {
    let slot = Slot::<String>::new();
    // Safety: the one completion; delivered, so the memory stays the test's (the waiting side's).
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::wait(slot.get(), &mut Never, None) }.unwrap(), "reply");
    // Safety: the waiting side owns the memory after a delivery; nothing uses it afterwards.
    unsafe { slot.free() };
}

/// W4, W5, C3: the waiter is seen asleep before the completion, and the completion wakes it.
#[test]
fn a_waiting_thread_is_woken_by_the_completion() {
    within(10, || {
        let slot = Slot::<String>::new();
        let asleep = Arc::new(AtomicBool::new(false));
        let waiter = thread::spawn({
            let asleep = asleep.clone();
            move || {
                let mut waiter = Flagged { inner: GkThreadWaiter, asleep };
                // Safety: the one waiting side.
                let value = unsafe { GkOneshotSlot::wait(slot.get(), &mut waiter, None) };
                // Safety: whatever the outcome, the completion was delivered, so the memory is ours.
                unsafe { slot.free() };
                value
            }
        });
        until(&asleep);
        // Safety: the one completion. Delivered: the slot is the waiter's from here, untouched.
        assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
        assert_eq!(waiter.join().unwrap().unwrap(), "reply");
    });
}

/// `close` before the wait, and during it: the waiter gets `DISCONNECTED`.
#[test]
fn a_closed_slot_disconnects_the_waiter() {
    within(10, || {
        let before = Slot::<String>::new();
        // Safety: the one completion; delivered.
        assert!(unsafe { GkOneshotSlot::close(before.get()) });
        // Safety: the one waiting side.
        assert_eq!(unsafe { GkOneshotSlot::wait(before.get(), &mut Never, None) }, Err(GkTreiberChannelError::DISCONNECTED));
        // Safety: the waiting side owns the memory after a delivery.
        unsafe { before.free() };

        let during = Slot::<String>::new();
        let asleep = Arc::new(AtomicBool::new(false));
        let waiter = thread::spawn({
            let asleep = asleep.clone();
            move || {
                let mut waiter = Flagged { inner: GkThreadWaiter, asleep };
                // Safety: the one waiting side.
                let outcome = unsafe { GkOneshotSlot::wait(during.get(), &mut waiter, None) };
                // Safety: the close was delivered, so the memory is ours.
                unsafe { during.free() };
                outcome
            }
        });
        until(&asleep);
        // Safety: the one completion; delivered, the slot is the waiter's from here.
        assert!(unsafe { GkOneshotSlot::close(during.get()) });
        assert_eq!(waiter.join().unwrap(), Err(GkTreiberChannelError::DISCONNECTED));
    });
}

// ==== Abandoning ====

/// A2 then C4: the abandon hands the memory to the completer, which `is_abandoned` tells, and whose completion gets its
/// value back.
#[test]
fn a_completion_after_the_abandon_keeps_its_value() {
    let slot = Slot::<String>::new();
    // Safety: the completing side, before it completes.
    assert!(!unsafe { GkOneshotSlot::is_abandoned(slot.get()) });
    // Safety: the waiting side, which calls nothing afterwards.
    let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
    assert!(left.completer_owns);
    assert!(left.value.is_none() && left.handle.is_none());
    // Safety: the completing side, before it completes; the memory is its own now.
    assert!(unsafe { GkOneshotSlot::is_abandoned(slot.get()) }, "the completer can skip the work");
    // Safety: the one completion.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "late".to_string()) }, Err("late".to_string()));
    // Safety: abandoned, so the completing side owns the memory.
    unsafe { slot.free() };
}

/// C2 then A3: the abandon finds the value and returns it; the memory stays the waiting side's.
#[test]
fn an_abandon_after_the_completion_returns_the_value() {
    let slot = Slot::<String>::new();
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    // Safety: the waiting side, which calls nothing afterwards.
    let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
    assert!(!left.completer_owns);
    assert_eq!(left.value.as_deref(), Some("reply"));
    assert!(left.handle.is_none());
    // Safety: `completer_owns == false`: the memory is the waiting side's.
    unsafe { slot.free() };
}

/// A1: a handle registered through `poll_take` comes back from the abandon, unwoken, and the completer then gets `Err`.
#[test]
fn an_abandon_while_registered_returns_the_handle() {
    let slot = Slot::<String, Waker>::new();
    let probe = Probe::new();
    // Safety: the one waiting side.
    assert!(unsafe { poll(slot, &probe.waker()) }.is_pending());
    assert_eq!(probe.alive(), 1, "the slot keeps one clone");
    // Safety: the waiting side, which calls nothing afterwards.
    let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
    assert!(left.completer_owns);
    assert!(left.value.is_none());
    let handle = left.handle.expect("the registered waker comes back");
    assert!(handle.will_wake(&probe.waker()));
    drop(handle);
    assert_eq!((probe.wakes(), probe.alive()), (0, 0));
    // Safety: the one completion.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "late".to_string()) }, Err("late".to_string()));
    // Safety: abandoned, so the completing side owns the memory.
    unsafe { slot.free() };
}

// ==== Timeouts ====

/// W6 and R: a wait that timed out left nothing registered, and a second wait takes a later completion.
#[test]
fn a_wait_that_times_out_can_wait_again() {
    within(10, || {
        let slot = Slot::<String>::new();
        // Safety: the one waiting side.
        let first = unsafe { GkOneshotSlot::wait(slot.get(), &mut GkThreadWaiter, Some(Duration::from_millis(5))) };
        assert_eq!(first, Err(GkTreiberChannelError::TIMEOUT));
        // Safety: as above.
        assert_eq!(unsafe { GkOneshotSlot::try_take(slot.get()) }, Ok(None));
        let completer = thread::spawn(move || {
            // Safety: the one completion; the waiting side owns the memory afterwards.
            unsafe { GkOneshotSlot::complete(slot.get(), "late".to_string()) }
        });
        // Safety: the one waiting side, again.
        let second = unsafe { GkOneshotSlot::wait(slot.get(), &mut GkThreadWaiter, None) };
        assert_eq!(completer.join().unwrap(), Ok(()));
        assert_eq!(second.unwrap(), "late");
        // Safety: delivered, and the completer has returned.
        unsafe { slot.free() };
    });
}

/// W4's deadline check: a zero timeout never asks for a handle, and takes a value that is there.
#[test]
fn a_zero_timeout_is_a_try() {
    let slot = Slot::<String>::new();
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::wait(slot.get(), &mut Never, Some(Duration::ZERO)) }, Err(GkTreiberChannelError::TIMEOUT));
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::wait(slot.get(), &mut Never, Some(Duration::ZERO)) }.unwrap(), "reply");
    // Safety: the waiting side owns the memory after a delivery.
    unsafe { slot.free() };
}

/// W0: a timeout too long for the clock to add is no deadline, and no panic.
#[test]
fn the_longest_timeout_does_not_panic() {
    let slot = Slot::<String>::new();
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::wait(slot.get(), &mut Never, Some(Duration::MAX)) }.unwrap(), "reply");
    // Safety: the waiting side owns the memory after a delivery.
    unsafe { slot.free() };
}

/// W6 against C, many times: every value is taken exactly once (by the first or a second `wait`) or handed back to
/// the completer, and the slot is freed by the side that was told it owns it. The completion is put 0 to 99 µs after
/// the start, against a 1 to 50 µs timeout (both a hundred times longer under Miri), so the deadline falls before, on
/// and after it: both outcomes must occur.
#[test]
fn timeouts_race_completions() {
    // Miri's clock moves with the steps it interprets, and one step of the waiter takes several microseconds of it
    // (a line of output takes hundreds): under Miri the timeouts and delays are a hundred times longer.
    const MIRI_SCALE: u64 = load(1, 100);
    within(50, || {
        let rounds = load(2_000, 40);
        let start = Arc::new(Barrier::new(2));
        let (slots, taken_slots) = mpsc::channel::<(Slot<u64>, u64)>();
        let completer = thread::spawn({
            let start = start.clone();
            move || {
                let (mut returned, mut freed) = (Vec::new(), 0);
                for (slot, value) in taken_slots {
                    start.wait();
                    // The delay places the completion against the waiter's deadline (it stands in for no signal).
                    let delay = Duration::from_micros(value * 37 % 100 * MIRI_SCALE);
                    // BRANCH: Miri's clock moves only while a thread runs, so a busy completer nearly always completes
                    // before the waiter runs again; a sleep lets Miri move the clock to the earlier deadline first.
                    // Natively a busy wait, which is precise to a microsecond.
                    if cfg!(miri) {
                        thread::sleep(delay);
                    } else {
                        let at = Instant::now() + delay;
                        while Instant::now() < at {
                            std::hint::spin_loop();
                        }
                    }
                    // Safety: the one completion of this slot.
                    match unsafe { GkOneshotSlot::complete(slot.get(), value) } {
                        Ok(()) => {}
                        Err(back) => {
                            assert_eq!(back, value);
                            returned.push(back);
                            // Safety: abandoned first, so this side owns the memory.
                            unsafe { slot.free() };
                            freed += 1;
                        }
                    }
                }
                (returned, freed)
            }
        });
        let (mut taken, mut freed, mut timeouts, mut first_waits) = (Vec::new(), 0, 0, 0);
        for round in 0..rounds {
            let slot = Slot::<u64>::new();
            slots.send((slot, round)).unwrap();
            start.wait();
            let timeout = Duration::from_micros((1 + round % 50) * MIRI_SCALE);
            // Safety: the one waiting side of this slot.
            match unsafe { GkOneshotSlot::wait(slot.get(), &mut GkThreadWaiter, Some(timeout)) } {
                Ok(value) => {
                    first_waits += 1;
                    taken.push(value);
                }
                Err(error) => {
                    assert_eq!(error, GkTreiberChannelError::TIMEOUT);
                    timeouts += 1;
                    // BRANCH: half the rounds wait again, the other half give up
                    if round % 2 == 0 {
                        // Safety: as above; the completer always completes, so this returns.
                        taken.push(unsafe { GkOneshotSlot::wait(slot.get(), &mut GkThreadWaiter, None) }.unwrap());
                    } else {
                        // Safety: as above; nothing is called afterwards.
                        let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
                        if left.completer_owns {
                            assert!(left.value.is_none());
                            continue; // the completer frees it
                        }
                        taken.push(left.value.expect("completed before the abandon"));
                    }
                }
            }
            // Safety: delivered (the completion happened before the take), so the memory is ours.
            unsafe { slot.free() };
            freed += 1;
        }
        drop(slots);
        let (returned, freed_by_completer) = completer.join().unwrap();
        assert_eq!(freed + freed_by_completer, rounds, "every slot freed once");
        let mut all: Vec<u64> = taken.into_iter().chain(returned).collect();
        all.sort_unstable();
        assert_eq!(all, (0..rounds).collect::<Vec<_>>(), "every value taken or returned exactly once");
        eprintln!("timeouts_race_completions: {first_waits} taken by the first wait, {timeouts} timeouts in {rounds} rounds");
        assert!(first_waits > 0 && timeouts > 0, "the rounds did not race: {first_waits} first waits, {timeouts} timeouts");
    });
}

/// C3a before C3b: the completion reads the handle out of the slot before it publishes the outcome. The waiter never
/// parks (its `wait` only yields), so it may run between any two steps of the completer, and it frees the slot as soon
/// as it has the value: Miri reports a completer that still read the slot after its terminal store.
#[test]
fn a_waiter_that_does_not_park_frees_the_slot_at_once() {
    /// Yields in place of a sleep, and says when its handle is registered.
    struct Spinning(Arc<AtomicBool>);

    impl GkWaiter for Spinning {
        type Handle = Count;

        fn handle(&mut self) -> Count {
            Count(Arc::new(AtomicUsize::new(0)))
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            self.0.store(true, Ordering::SeqCst);
            thread::yield_now();
        }
    }

    within(30, || {
        for _ in 0..load(200, 40) {
            let slot = Slot::<u64, Count>::new();
            let registered = Arc::new(AtomicBool::new(false));
            let completer = thread::spawn({
                let registered = registered.clone();
                move || {
                    // The waiter is in its `wait`, so its handle is registered and the completion takes C3.
                    until(&registered);
                    // Safety: the one completion; delivered, so it touches nothing afterwards.
                    unsafe { GkOneshotSlot::complete(slot.get(), 7) }
                }
            });
            // Safety: the one waiting side.
            let value = unsafe { GkOneshotSlot::wait(slot.get(), &mut Spinning(registered), None) };
            // Safety: delivered, so the memory is ours, while the completer may still be inside `complete`.
            unsafe { slot.free() };
            assert_eq!(value, Ok(7));
            assert_eq!(completer.join().unwrap(), Ok(()));
        }
    });
}

// ==== Registering ====

/// W4b: a waker left by a poll is taken out by a thread's wait, which registers its own handle. The completion wakes
/// the thread, and the poll's waker is dropped unwoken.
#[test]
fn a_wait_after_a_poll_registers_its_own_handle() {
    within(10, || {
        let slot = Slot::<String, Waker>::new();
        let task = Probe::new();
        // Safety: the waiting side; the thread below continues it, one context at a time.
        assert!(unsafe { poll(slot, &task.waker()) }.is_pending());
        let asleep = Arc::new(AtomicBool::new(false));
        let waiter = thread::spawn({
            let asleep = asleep.clone();
            move || {
                let mut waiter = Flagged { inner: GkTaskThreadWaiter::new(), asleep };
                // Safety: the waiting side, now on this thread only.
                let value = unsafe { GkOneshotSlot::wait(slot.get(), &mut waiter, None) };
                // Safety: delivered, so the memory is ours.
                unsafe { slot.free() };
                value
            }
        });
        until(&asleep);
        // Safety: the one completion; the slot is the waiter's afterwards.
        assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
        assert_eq!(waiter.join().unwrap().unwrap(), "reply");
        assert_eq!((task.wakes(), task.alive()), (0, 0), "the poll's waker was dropped, not woken");
    });
}

/// W's `WAITING` arm: a `wait` that returns at once leaves its handle registered; the next round does not ask for
/// another one.
#[test]
fn an_early_return_does_not_register_again() {
    struct Impatient {
        slot: Slot<String, Count>,
        handles: usize,
        waits: usize,
        woken: Arc<AtomicUsize>,
    }

    impl GkWaiter for Impatient {
        type Handle = Count;

        fn handle(&mut self) -> Count {
            self.handles += 1;
            Count(self.woken.clone())
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            self.waits += 1;
            // BRANCH: the fifth early return completes the slot, which ends the wait
            if self.waits == 5 {
                // Safety: the one completion; delivered, the memory stays the test's.
                assert!(unsafe { GkOneshotSlot::complete(self.slot.get(), "reply".to_string()) }.is_ok());
            }
        }
    }

    let slot = Slot::<String, Count>::new();
    let mut waiter = Impatient { slot, handles: 0, waits: 0, woken: Arc::new(AtomicUsize::new(0)) };
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::wait(slot.get(), &mut waiter, None) }.unwrap(), "reply");
    assert_eq!((waiter.handles, waiter.waits), (1, 5));
    assert_eq!(waiter.woken.load(Ordering::SeqCst), 1, "the one handle was woken by the completion");
    // Safety: delivered, so the memory is ours.
    unsafe { slot.free() };
}

/// P4, C3c: a poll registers the task's waker, and the completion wakes it.
#[test]
fn a_poll_registers_and_the_completion_wakes_it() {
    let slot = Slot::<String, Waker>::new();
    let task = Probe::new();
    let waker = task.waker();
    // Safety: the one waiting side.
    assert!(unsafe { poll(slot, &waker) }.is_pending());
    assert_eq!(task.wakes(), 0);
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    assert_eq!(task.wakes(), 1);
    // Safety: the one waiting side.
    assert_eq!(unsafe { poll(slot, &waker) }, Poll::Ready(Ok("reply".to_string())));
    // Safety: delivered, so the memory is ours.
    unsafe { slot.free() };
    drop(waker);
    assert_eq!(task.alive(), 0);
}

/// P3: a poll with another task's waker replaces the first; only the last task is woken.
#[test]
fn a_poll_with_another_waker_wakes_only_the_last() {
    let slot = Slot::<String, Waker>::new();
    let (first, second) = (Probe::new(), Probe::new());
    // Safety: the one waiting side.
    assert!(unsafe { poll(slot, &first.waker()) }.is_pending());
    // Safety: as above.
    assert!(unsafe { poll(slot, &second.waker()) }.is_pending());
    assert_eq!((first.wakes(), first.alive()), (0, 0), "the first waker was dropped unwoken");
    assert_eq!(second.alive(), 1, "the slot keeps the second");
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    assert_eq!((first.wakes(), second.wakes()), (0, 1));
    // Safety: the one waiting side.
    assert_eq!(unsafe { poll(slot, &second.waker()) }, Poll::Ready(Ok("reply".to_string())));
    // Safety: delivered, so the memory is ours.
    unsafe { slot.free() };
    assert_eq!((first.alive(), second.alive()), (0, 0));
}

/// P3's `will_wake` arm: polling again with the same waker keeps the registered clone instead of cloning again.
#[test]
fn a_poll_with_the_same_waker_keeps_it() {
    let slot = Slot::<String, Waker>::new();
    let task = Probe::new();
    let waker = task.waker();
    // Safety: the one waiting side.
    assert!(unsafe { poll(slot, &waker) }.is_pending());
    assert_eq!(task.clones(), 1);
    // Safety: as above.
    assert!(unsafe { poll(slot, &waker) }.is_pending());
    assert_eq!((task.clones(), task.drops(), task.alive()), (1, 0, 2), "the same clone stays registered");
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    assert_eq!(task.wakes(), 1);
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::try_take(slot.get()) }, Ok(Some("reply".to_string())));
    // Safety: delivered, so the memory is ours.
    unsafe { slot.free() };
}

// ==== User code that panics ====

/// C3c: a wake-up that panics unwinds out of `complete`, after the value was delivered.
#[test]
fn a_panicking_wake_still_delivers() {
    let slot = Slot::<String, Waker>::new();
    let task = Probe::panicking();
    // Safety: the one waiting side.
    assert!(unsafe { poll(slot, &task.waker()) }.is_pending());
    // Safety: the one completion; it delivers before the wake-up panics.
    assert!(unwinds(|| drop(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) })));
    assert_eq!(task.wakes(), 1);
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::try_take(slot.get()) }, Ok(Some("reply".to_string())));
    // Safety: delivered, so the memory is ours.
    unsafe { slot.free() };
    assert_eq!(task.alive(), 0);
}

/// W4: a `handle` that panics leaves the slot as it was: empty, so the completion delivers.
#[test]
fn a_panicking_handle_leaves_the_slot_empty() {
    struct Broken;

    impl GkWaiter for Broken {
        type Handle = GkThreadWakeHandle;

        fn handle(&mut self) -> GkThreadWakeHandle {
            planned_panic()
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            panic!("wait() without a handle")
        }
    }

    let slot = Slot::<String>::new();
    // Safety: the one waiting side.
    assert!(unwinds(|| drop(unsafe { GkOneshotSlot::wait(slot.get(), &mut Broken, None) })));
    // Safety: the one completion; delivered.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }, Ok(()));
    // Safety: the one waiting side.
    assert_eq!(unsafe { GkOneshotSlot::try_take(slot.get()) }, Ok(Some("reply".to_string())));
    // Safety: delivered, so the memory is ours.
    unsafe { slot.free() };
}

/// W5: a `wait` that panics leaves its handle registered; the abandon hands it back unwoken.
#[test]
fn a_panicking_wait_leaves_a_handle_to_abandon() {
    struct Fainting(Arc<AtomicUsize>);

    impl GkWaiter for Fainting {
        type Handle = Count;

        fn handle(&mut self) -> Count {
            Count(self.0.clone())
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            planned_panic()
        }
    }

    let slot = Slot::<String, Count>::new();
    let woken = Arc::new(AtomicUsize::new(0));
    let mut waiter = Fainting(woken.clone());
    // Safety: the one waiting side.
    assert!(unwinds(|| drop(unsafe { GkOneshotSlot::wait(slot.get(), &mut waiter, None) })));
    // Safety: the waiting side, which calls nothing afterwards.
    let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
    assert!(left.completer_owns);
    assert!(left.handle.is_some(), "the handle stayed registered");
    drop(left);
    assert_eq!(woken.load(Ordering::SeqCst), 0);
    // Safety: the one completion.
    assert_eq!(unsafe { GkOneshotSlot::complete(slot.get(), "late".to_string()) }, Err("late".to_string()));
    // Safety: abandoned, so the completing side owns the memory.
    unsafe { slot.free() };
}

// ==== Beyond OS threads ====

/// The abstraction beyond threads: one OS thread whose waiter runs closures from a local queue until its handle set a
/// flag. One of those closures completes the slot. A `thread::park` here would hang.
#[test]
fn a_waiter_that_runs_other_work_while_it_waits() {
    type Ran = Rc<RefCell<Vec<&'static str>>>;
    type Jobs = Rc<RefCell<VecDeque<Job>>>;

    gk_dispatch! {
        /// The run loop's jobs: other work, the completing side, and one that must never run.
        enum Job {
            fn run(self);
            Record { ran: Ran, name: &'static str } => ran.borrow_mut().push(name),
            Complete { ran: Ran, slot: Slot<String, Flag> } => {
                ran.borrow_mut().push("complete");
                // Safety: the one completion; delivered, the memory stays the waiting side's.
                assert!(unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }.is_ok());
            },
            Fail => panic!("a job after the completion ran"),
        }
    }

    struct Flag(Arc<AtomicBool>);

    impl GkWakeHandle for Flag {
        fn wake(self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// A run loop: waiting means running other jobs until the handle was woken.
    struct RunLoop {
        jobs: Jobs,
        woken: Arc<AtomicBool>,
    }

    impl GkWaiter for RunLoop {
        type Handle = Flag;

        fn handle(&mut self) -> Flag {
            self.woken.store(false, Ordering::SeqCst);
            Flag(self.woken.clone())
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            while !self.woken.load(Ordering::SeqCst) {
                let job = self.jobs.borrow_mut().pop_front().expect("no job left to run, and nothing woke the loop");
                job.run();
            }
        }
    }

    within(10, || {
        let slot = Slot::<String, Flag>::new();
        let jobs: Jobs = Rc::default();
        let ran: Ran = Rc::default();
        for name in ["a", "b"] {
            jobs.borrow_mut().push_back(Job::Record { ran: ran.clone(), name });
        }
        jobs.borrow_mut().push_back(Job::Complete { ran: ran.clone(), slot });
        jobs.borrow_mut().push_back(Job::Fail);
        let mut waiter = RunLoop { jobs: jobs.clone(), woken: Arc::new(AtomicBool::new(false)) };
        // Safety: the one waiting side.
        assert_eq!(unsafe { GkOneshotSlot::wait(slot.get(), &mut waiter, None) }.unwrap(), "reply");
        // Safety: delivered, so the memory is ours.
        unsafe { slot.free() };
        assert_eq!(*ran.borrow(), ["a", "b", "complete"]);
        assert_eq!(jobs.borrow().len(), 1, "the loop stopped when it was woken");
        jobs.borrow_mut().clear();
    });
}

/// `GkTaskThreadWaiter` on a `GkOneshotSlot<_, Waker>`, completed from another thread.
#[test]
fn a_thread_waits_with_a_task_handle() {
    within(10, || {
        let slot = Slot::<String, Waker>::new();
        let completer = thread::spawn(move || {
            // Safety: the one completion; the waiting side owns the memory afterwards.
            unsafe { GkOneshotSlot::complete(slot.get(), "reply".to_string()) }
        });
        let mut waiter = GkTaskThreadWaiter::new();
        // Safety: the one waiting side.
        let value = unsafe { GkOneshotSlot::wait(slot.get(), &mut waiter, None) };
        assert_eq!(completer.join().unwrap(), Ok(()));
        assert_eq!(value.unwrap(), "reply");
        // Safety: delivered, and the completer has returned.
        unsafe { slot.free() };
    });
}

// ==== Drop ====

/// `Drop`: a value never taken is dropped with the slot, and so is a handle still registered (unwoken).
#[test]
fn a_slot_dropped_with_a_value_or_a_handle_drops_it() {
    let drops = Arc::new(AtomicUsize::new(0));
    let with_value = Slot::<Tracked>::new();
    // Safety: the one completion; delivered.
    assert!(unsafe { GkOneshotSlot::complete(with_value.get(), Tracked(drops.clone())) }.is_ok());
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    // Safety: the waiting side owns the memory; nothing uses it afterwards.
    unsafe { with_value.free() };
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    let with_handle = Slot::<Tracked, Waker>::new();
    let task = Probe::new();
    // Safety: the one waiting side.
    assert!(unsafe { poll(with_handle, &task.waker()) }.is_pending());
    assert_eq!(task.alive(), 1);
    // Safety: nothing completed; the test owns the memory and nothing uses it afterwards.
    unsafe { with_handle.free() };
    assert_eq!((task.wakes(), task.alive()), (0, 0));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
