//! Loom models of the oneshot that ships. With `--cfg gk_loom`, `GkOneshotSlot` takes its state from loom's atomics
//! and its two cells from loom's `UnsafeCell`, and `GkThreadWaiter` parks and unparks through `loom::thread`, so these
//! tests run the same code as a release build.
//!
//! What fails a model:
//! - a lost wake-up: a waiter parks through `GkThreadWaiter`, and a task waits for its own flag, so loom reports a
//!   deadlock;
//! - unsynchronised access to the value's or the handle's cell (both are loom cells);
//! - a value or a task that is leaked, or a value dropped twice: each holds a loom `Arc`, which loom checks at the end
//!   of each execution;
//! - a slot freed by both sides or by neither: the slot is a `Box`, freed only by the side the functions name, and its
//!   loom cells report a use after that.
//!
//! Loom has no clock, so `wait`'s deadline branch (W6) is not modelled: its compare-and-swap is the retract (R), which
//! the poll and abandon models run, and `timeouts_race_completions` in `tests/treiber_oneshot_slot.rs` runs the branch.
//!
//! Loom cannot show a completer that reads the handle after its terminal store (C3b before C3a): no loom operation lies
//! between the two, so no schedule puts the waiter there, and the fault is a use of freed memory, which loom does not
//! track. `a_waiter_that_does_not_park_frees_the_slot_at_once` in `tests/treiber_oneshot_slot.rs` shows it under Miri.
//!
//! The handle models at the end run the same slot through `GkOneshotSender` and `GkOneshotReceiver`, on nodes of a
//! `GkTreiberPool` in a counting memory: whichever end recycles the node sends it home, and the memory must be back at
//! zero once the pool is dropped. A node recycled twice is a value or payload dropped twice (their loom `Arc`s), a node
//! never recycled keeps the memory above zero. Loom cannot see the node's memory itself (plain memory): a touch after
//! the recycle is Miri's to report, in `tests/treiber_oneshot.rs`, whose nodes come from the heap.
//!
//! ```sh
//! RUSTFLAGS="--cfg gk_loom" cargo test --release --test loom_oneshot
//! ```
#![cfg(gk_loom)]

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GkChannelMemory, GkHeapMemory, GkOneshotPool, GkOneshotReceiver, GkOneshotSlot, GkThreadWaiter, GkThreadWakeHandle,
    GkTreiberChannelError, GkTreiberPoolConfig, GkWakeHandle,
};

use loom::{
    sync::{Arc, Condvar, Mutex, MutexGuard},
    thread,
};

use std::{
    alloc::Layout,
    future::Future,
    pin::Pin,
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Wake, Waker},
};

// ==== Helpers ====

fn check(model: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    // Loom reads these from the environment, and a run that one of them cuts short passes.
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.checkpoint_file = None;
    // `LOOM_MAX_PREEMPTIONS` is the one limit still taken from the environment (to try a deeper bound). Below 3 it
    // explores less than this gate is meant to: leave it unset for `just loom`.
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(3);
    }
    builder.max_branches = 10_000;
    // Counted with `std` types, which outlive the closure: a model that explores one schedule shows nothing.
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = runs.clone();
    builder.check(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        model()
    });
    assert!(runs.load(std::sync::atomic::Ordering::Relaxed) > 1, "the model explored one schedule only, so it shows nothing");
}

/// A flag to wait for. Any number of threads may set it, one waits.
struct Event {
    set: Mutex<bool>,
    changed: Condvar,
}

impl Event {
    fn new() -> Self {
        Self { set: Mutex::new(false), changed: Condvar::new() }
    }

    fn set(&self) {
        *self.set.lock().unwrap() = true;
        self.changed.notify_one();
    }

    fn wait(&self) {
        drop(self.locked_when_set());
    }

    /// Waits, then clears the flag, like a thread's park token.
    fn wait_and_clear(&self) {
        *self.locked_when_set() = false;
    }

    fn locked_when_set(&self) -> MutexGuard<'_, bool> {
        let mut set = self.set.lock().unwrap();
        while !*set {
            set = self.changed.wait(set).unwrap();
        }
        set
    }
}

/// A task. Waking one does not end the wait for another, so a wake-up of the wrong task becomes a deadlock.
struct Task {
    woken: Event,
    /// How often it was woken (`wake` and `wake_by_ref` alike), read after the joins.
    wakes: AtomicUsize,
    /// Reported as leaked by loom if the slot loses the task's waker.
    _alive: Arc<()>,
}

impl Task {
    fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self { woken: Event::new(), wakes: AtomicUsize::new(0), _alive: Arc::new(()) })
    }

    /// Sleeps until this very task is woken.
    fn wait(&self) {
        self.woken.wait();
    }

    /// Sleeps until this very task is woken, and takes the wake-up, as an executor does before it polls the task.
    fn wait_and_clear(&self) {
        self.woken.wait_and_clear();
    }

    fn wakes(&self) -> usize {
        self.wakes.load(Ordering::Relaxed)
    }
}

impl Wake for Task {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.woken.set();
    }
}

/// A value: leaked or dropped twice is reported by loom through its `Arc`.
#[derive(Debug)]
struct Value(u64, #[allow(dead_code)] Arc<()>);

impl Value {
    fn new(n: u64) -> Self {
        Self(n, Arc::new(()))
    }
}

/// The slot on the heap, shared between the model's threads as a raw pointer.
struct Slot<K: GkWakeHandle>(*const GkOneshotSlot<Value, K>);

impl<K: GkWakeHandle> Clone for Slot<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K: GkWakeHandle> Copy for Slot<K> {}

// Safety: the slot is `Send` and `Sync` for a `Send` value; who touches it when is what the models check.
unsafe impl<K: GkWakeHandle> Send for Slot<K> {}

impl<K: GkWakeHandle> Slot<K> {
    fn new() -> Self {
        Self(Box::into_raw(Box::new(GkOneshotSlot::new())))
    }

    /// The pointer. (A method, so a closure captures the whole `Slot`, which is `Send`, not its field.)
    fn get(self) -> *const GkOneshotSlot<Value, K> {
        self.0
    }

    /// # Safety
    /// The caller owns the slot's memory, and nothing uses it afterwards.
    unsafe fn free(self) {
        // Safety: from `Box::into_raw` in `new`; forwarded.
        drop(unsafe { Box::from_raw(self.0.cast_mut()) });
    }
}

/// Polls `slot` once with `task`'s waker.
///
/// # Safety
/// As [`GkOneshotSlot::poll_take`].
unsafe fn poll(slot: Slot<Waker>, task: &std::sync::Arc<Task>) -> Poll<Result<Value, GkTreiberChannelError>> {
    let waker = Waker::from(task.clone());
    // Safety: forwarded.
    unsafe { GkOneshotSlot::poll_take(slot.get(), &mut Context::from_waker(&waker)) }
}

/// The completing side of the abandon models: `complete`, and on `Err` it owns and frees the slot. True if delivered.
fn complete_or_free<K: GkWakeHandle>(slot: Slot<K>, n: u64) -> bool {
    // Safety: the one completion of this slot.
    match unsafe { GkOneshotSlot::complete(slot.get(), Value::new(n)) } {
        Ok(()) => true,
        Err(value) => {
            assert_eq!(value.0, n, "the value comes back unchanged");
            // Safety: abandoned first, so this side owns the memory.
            unsafe { slot.free() };
            false
        }
    }
}

/// How many executions ended delivered (`[1]`) and abandoned first (`[0]`). `std` types, which outlive the model's
/// closure: a model of a race whose executions all end one way has not raced.
fn delivered_tally() -> std::sync::Arc<[AtomicUsize; 2]> {
    std::sync::Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)])
}

/// Fails unless both outcomes of [`delivered_tally`] occurred.
fn assert_both_outcomes(tally: &[AtomicUsize; 2]) {
    let [abandoned, delivered] = [0, 1].map(|i| tally[i].load(Ordering::Relaxed));
    assert!(abandoned > 0 && delivered > 0, "one outcome only: {delivered} delivered, {abandoned} abandoned first");
}

// ==== Models ====

/// `complete` against `wait(None)`: the value arrives; a lost wake-up is a deadlock.
#[test]
fn a_completion_races_the_wait() {
    check(|| {
        let slot = Slot::<GkThreadWakeHandle>::new();
        // Safety: the one completion; delivered, so it touches nothing afterwards.
        let completer = thread::spawn(move || unsafe { GkOneshotSlot::complete(slot.get(), Value::new(7)) }.is_ok());
        let waiter = thread::spawn(move || {
            // Safety: the one waiting side.
            let value = unsafe { GkOneshotSlot::wait(slot.get(), &mut GkThreadWaiter, None) };
            // Safety: a delivered completion leaves the memory to the waiting side.
            unsafe { slot.free() };
            value.unwrap().0
        });
        assert!(completer.join().unwrap());
        assert_eq!(waiter.join().unwrap(), 7);
    });
}

/// `close` against `wait(None)`: `DISCONNECTED`, no deadlock.
#[test]
fn a_close_races_the_wait() {
    check(|| {
        let slot = Slot::<GkThreadWakeHandle>::new();
        // Safety: the one completion; delivered.
        let closer = thread::spawn(move || unsafe { GkOneshotSlot::close(slot.get()) });
        let waiter = thread::spawn(move || {
            // Safety: the one waiting side.
            let outcome = unsafe { GkOneshotSlot::wait(slot.get(), &mut GkThreadWaiter, None) };
            // Safety: delivered, so the memory is ours.
            unsafe { slot.free() };
            outcome.map(|value| value.0)
        });
        assert!(closer.join().unwrap());
        assert_eq!(waiter.join().unwrap(), Err(GkTreiberChannelError::DISCONNECTED));
    });
}

/// `complete` against a poll; a poller that got `Pending` waits for its task's flag and polls again. `Ready(Ok)` at
/// the first or the second poll; P2's self-wake counts as a wake-up.
#[test]
fn a_completion_races_a_poll() {
    let outcomes = std::sync::Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let seen = outcomes.clone();
    check(move || {
        let slot = Slot::<Waker>::new();
        // Safety: the one completion; delivered.
        let completer = thread::spawn(move || unsafe { GkOneshotSlot::complete(slot.get(), Value::new(7)) }.is_ok());
        let seen = seen.clone();
        let poller = thread::spawn(move || {
            let task = Task::new();
            // Safety: the one waiting side.
            let value = match unsafe { poll(slot, &task) } {
                Poll::Ready(value) => {
                    seen[0].fetch_add(1, Ordering::Relaxed);
                    value
                }
                Poll::Pending => {
                    task.wait();
                    seen[1].fetch_add(1, Ordering::Relaxed);
                    // Safety: as above.
                    match unsafe { poll(slot, &task) } {
                        Poll::Ready(value) => value,
                        Poll::Pending => panic!("woken, but the second poll found nothing"),
                    }
                }
            };
            // Safety: delivered, so the memory is ours.
            unsafe { slot.free() };
            value.unwrap().0
        });
        assert!(completer.join().unwrap());
        assert_eq!(poller.join().unwrap(), 7);
    });
    assert!(outcomes.iter().all(|count| count.load(Ordering::Relaxed) > 0), "both outcomes were reached");
}

/// `complete` against two polls by two tasks: the value arrives by a poll after the last task was woken or woke itself
/// (P2); the first task's waker is dropped or woken, never leaked. A task that woke itself because the completion was
/// a few instructions away may find it still on its way: like an executor, the poller then runs it again.
#[test]
fn a_completion_races_a_second_poll() {
    check(|| {
        let slot = Slot::<Waker>::new();
        // Safety: the one completion; delivered.
        let completer = thread::spawn(move || unsafe { GkOneshotSlot::complete(slot.get(), Value::new(7)) }.is_ok());
        let poller = thread::spawn(move || {
            let (first, second) = (Task::new(), Task::new());
            // Safety: the one waiting side, one poll at a time.
            let value = match unsafe { poll(slot, &first) } {
                Poll::Ready(value) => value,
                Poll::Pending => loop {
                    // Safety: as above.
                    match unsafe { poll(slot, &second) } {
                        Poll::Ready(value) => break value,
                        Poll::Pending => {
                            // Only a wake-up of this very task ends the wait: a lost one is a deadlock.
                            second.wait_and_clear();
                            // An executor runs other tasks before this one again; loom must be told the same.
                            thread::yield_now();
                        }
                    }
                },
            };
            // Safety: delivered, so the memory is ours.
            unsafe { slot.free() };
            assert!(first.wakes() <= 1, "the first task's waker is woken at most once");
            value.unwrap().0
        });
        assert!(completer.join().unwrap());
        assert_eq!(poller.join().unwrap(), 7);
    });
}

/// `complete` against `abandon`, nothing registered: either the completer is told `Err` and owns the slot, or it
/// delivered and the abandon returns the value. The slot is freed once, by its owner. Both outcomes occur.
#[test]
fn a_completion_races_the_abandon() {
    let tally = delivered_tally();
    let seen = tally.clone();
    check(move || {
        let slot = Slot::<GkThreadWakeHandle>::new();
        let completer = thread::spawn(move || complete_or_free(slot, 7));
        let waiter = thread::spawn(move || {
            // Safety: the waiting side, which calls nothing afterwards.
            let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
            assert!(left.handle.is_none());
            // BRANCH: not handed over, so the memory is still ours
            if !left.completer_owns {
                // Safety: `completer_owns == false`: the memory is the waiting side's.
                unsafe { slot.free() };
            }
            (left.completer_owns, left.value.map(|value| value.0))
        });
        let delivered = completer.join().unwrap();
        let (completer_owns, value) = waiter.join().unwrap();
        assert!(
            (!delivered && completer_owns && value.is_none()) || (delivered && !completer_owns && value == Some(7)),
            "delivered {delivered}, completer_owns {completer_owns}, value {value:?}"
        );
        seen[usize::from(delivered)].fetch_add(1, Ordering::Relaxed);
    });
    assert_both_outcomes(&tally);
}

/// `complete` against a poll and then `abandon`: as above, and the registered handle is woken or returned, once. Both
/// outcomes occur.
#[test]
fn a_completion_races_the_abandon_of_a_registered_waiter() {
    let tally = delivered_tally();
    let seen = tally.clone();
    check(move || {
        let slot = Slot::<Waker>::new();
        let completer = thread::spawn(move || complete_or_free(slot, 7));
        let waiter = thread::spawn(move || {
            let task = Task::new();
            // Safety: the one waiting side.
            match unsafe { poll(slot, &task) } {
                Poll::Ready(value) => {
                    // Safety: delivered, so the memory is ours.
                    unsafe { slot.free() };
                    (false, value.ok().map(|value| value.0), 0, task)
                }
                Poll::Pending => {
                    // Safety: the waiting side, which calls nothing afterwards.
                    let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
                    // BRANCH: not handed over, so the memory is still ours
                    if !left.completer_owns {
                        // Safety: `completer_owns == false`: the memory is the waiting side's.
                        unsafe { slot.free() };
                    }
                    let returned = usize::from(left.handle.is_some());
                    drop(left.handle);
                    (left.completer_owns, left.value.map(|value| value.0), returned, task)
                }
            }
        });
        let delivered = completer.join().unwrap();
        let (completer_owns, value, returned, task) = waiter.join().unwrap();
        assert!(
            (!delivered && completer_owns && value.is_none()) || (delivered && !completer_owns && value == Some(7)),
            "delivered {delivered}, completer_owns {completer_owns}, value {value:?}"
        );
        assert!(returned + task.wakes() <= 1, "the handle is woken or returned, at most once");
        // BRANCH: the poll registered (the value was not there yet): its handle met exactly one fate
        if returned + task.wakes() == 0 {
            assert!(delivered && value == Some(7), "a handle neither woken nor returned: only if the poll took the value");
        }
        seen[usize::from(delivered)].fetch_add(1, Ordering::Relaxed);
    });
    assert_both_outcomes(&tally);
}

/// `close` against `abandon`: `close`'s answer and `completer_owns` agree; the slot is freed once. Both outcomes occur.
#[test]
fn a_close_races_the_abandon() {
    let tally = delivered_tally();
    let seen = tally.clone();
    check(move || {
        let slot = Slot::<GkThreadWakeHandle>::new();
        let closer = thread::spawn(move || {
            // Safety: the one completion.
            let delivered = unsafe { GkOneshotSlot::close(slot.get()) };
            // BRANCH: abandoned first, so this side owns the memory
            if !delivered {
                // Safety: as the branch says.
                unsafe { slot.free() };
            }
            delivered
        });
        let waiter = thread::spawn(move || {
            // Safety: the waiting side, which calls nothing afterwards.
            let left = unsafe { GkOneshotSlot::abandon(slot.get()) };
            assert!(left.value.is_none() && left.handle.is_none());
            // BRANCH: not handed over, so the memory is still ours
            if !left.completer_owns {
                // Safety: `completer_owns == false`: the memory is the waiting side's.
                unsafe { slot.free() };
            }
            left.completer_owns
        });
        let delivered = closer.join().unwrap();
        let completer_owns = waiter.join().unwrap();
        assert_ne!(delivered, completer_owns);
        seen[usize::from(delivered)].fetch_add(1, Ordering::Relaxed);
    });
    assert_both_outcomes(&tally);
}

// ==== Handle models ====

/// The heap, counting the blocks out. A `std` atomic: the count is the test's bookkeeping, not part of the protocol.
#[derive(Clone, Default)]
struct Blocks(std::sync::Arc<AtomicUsize>);

impl Blocks {
    fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

// Safety: forwards to the heap.
unsafe impl GkChannelMemory for Blocks {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0.fetch_sub(1, Ordering::Relaxed);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(ptr, layout) }
    }
}

/// A bounded pool of one oneshot node in `memory`, whose calls carry a `Value` each way.
fn pool<K: GkWakeHandle>(memory: &Blocks) -> GkOneshotPool<Value, K, Value, Blocks> {
    let config = GkTreiberPoolConfig::DEFAULT.with_slab_nodes(1).with_bounded(true);
    GkOneshotPool::with_memory(config, memory.clone()).unwrap()
}

/// Polls `rx` once with `task`'s waker.
fn poll_receiver(
    rx: &mut GkOneshotReceiver<Value, Waker, Value>,
    task: &std::sync::Arc<Task>,
) -> Poll<Result<Value, GkTreiberChannelError>> {
    let waker = Waker::from(task.clone());
    Pin::new(rx).poll(&mut Context::from_waker(&waker))
}

/// `send` against `recv(GkThreadWaiter)`: the value arrives, and the receiver sends the node home.
#[test]
fn a_send_races_the_receive() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = pool::<GkThreadWakeHandle>(&memory);
        let (tx, rx) = pool.oneshot(Value::new(1)).ok().unwrap();
        let sender = thread::spawn(move || tx.send(Value::new(7)).is_ok());
        let receiver = thread::spawn(move || rx.recv(&mut GkThreadWaiter).map(|value| value.0));
        assert!(sender.join().unwrap());
        assert_eq!(receiver.join().unwrap(), Ok(7));
        drop(pool);
        assert_eq!(memory.get(), 0, "the node did not come home");
    });
}

/// `send` against the receiver's drop: `Ok` (the drop drops the value and recycles) or `Err(value)` (the sender
/// recycles). Value and payload are dropped once (their loom `Arc`s), the node comes home once. Both outcomes occur.
#[test]
fn a_send_races_the_receivers_drop() {
    let tally = delivered_tally();
    let seen = tally.clone();
    check(move || {
        let memory = Blocks::default();
        let mut pool = pool::<GkThreadWakeHandle>(&memory);
        let (tx, rx) = pool.oneshot(Value::new(1)).ok().unwrap();
        let sender = thread::spawn(move || match tx.send(Value::new(7)) {
            Ok(()) => true,
            Err(value) => {
                assert_eq!(value.0, 7, "the value comes back unchanged");
                false
            }
        });
        let receiver = thread::spawn(move || drop(rx));
        let delivered = sender.join().unwrap();
        receiver.join().unwrap();
        drop(pool);
        assert_eq!(memory.get(), 0, "the node did not come home");
        seen[usize::from(delivered)].fetch_add(1, Ordering::Relaxed);
    });
    assert_both_outcomes(&tally);
}

/// The sender's drop against `recv`: `DISCONNECTED`, and the receiver sends the node home.
#[test]
fn the_senders_drop_races_the_receive() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = pool::<GkThreadWakeHandle>(&memory);
        let (tx, rx) = pool.oneshot(Value::new(1)).ok().unwrap();
        let sender = thread::spawn(move || drop(tx));
        let receiver = thread::spawn(move || rx.recv(&mut GkThreadWaiter).map(|value| value.0));
        sender.join().unwrap();
        assert_eq!(receiver.join().unwrap(), Err(GkTreiberChannelError::DISCONNECTED));
        drop(pool);
        assert_eq!(memory.get(), 0, "the node did not come home");
    });
}

/// Both ends dropped at once: one of them sends the node home.
#[test]
fn both_ends_are_dropped() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = pool::<GkThreadWakeHandle>(&memory);
        let (tx, rx) = pool.oneshot(Value::new(1)).ok().unwrap();
        let sender = thread::spawn(move || drop(tx));
        let receiver = thread::spawn(move || drop(rx));
        sender.join().unwrap();
        receiver.join().unwrap();
        drop(pool);
        assert_eq!(memory.get(), 0, "the node did not come home");
    });
}

/// `send` against a poll of the receiver as a `Future`; a poll that got `Pending` waits for its task and polls again:
/// `Ready(Ok)`, and the receiver sends the node home.
#[test]
fn a_send_races_the_future() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = pool::<Waker>(&memory);
        let (tx, mut rx) = pool.oneshot(Value::new(1)).ok().unwrap();
        let sender = thread::spawn(move || tx.send(Value::new(7)).is_ok());
        let poller = thread::spawn(move || {
            let task = Task::new();
            let value = match poll_receiver(&mut rx, &task) {
                Poll::Ready(value) => value,
                Poll::Pending => {
                    // Only a wake-up of this very task ends the wait: a lost one is a deadlock.
                    task.wait();
                    match poll_receiver(&mut rx, &task) {
                        Poll::Ready(value) => value,
                        Poll::Pending => panic!("woken, but the second poll found nothing"),
                    }
                }
            };
            value.map(|value| value.0)
        });
        assert!(sender.join().unwrap());
        assert_eq!(poller.join().unwrap(), Ok(7));
        drop(pool);
        assert_eq!(memory.get(), 0, "the node did not come home");
    });
}

/// `send` and `recv` race each other while the model's own thread drops the pool: the end that recycles sends the node
/// home against the owner's drop, and whichever comes last frees the memory.
#[test]
fn the_node_comes_home_while_its_pool_is_dropped() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = pool::<GkThreadWakeHandle>(&memory);
        let (tx, rx) = pool.oneshot(Value::new(1)).ok().unwrap();
        let sender = thread::spawn(move || tx.send(Value::new(7)).is_ok());
        let receiver = thread::spawn(move || rx.recv(&mut GkThreadWaiter).map(|value| value.0));
        drop(pool);
        assert!(sender.join().unwrap());
        assert_eq!(receiver.join().unwrap(), Ok(7));
        assert_eq!(memory.get(), 0, "the memory was not freed");
    });
}
