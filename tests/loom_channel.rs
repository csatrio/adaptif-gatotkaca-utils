//! Loom models of the channel that ships. With `--cfg gk_loom`, `treiber_channel` and its `wake_slot` take every atomic
//! that synchronises threads, the fences, and the task cells from loom, so these tests run the same code as a release
//! build, not a copy. (`tests/loom_channel_park.rs` is a copy of the sleep protocol, and has a faulty variant.)
//!
//! What fails a model:
//! - a lost wake-up, or a wake-up of the wrong task: each task has its own flag, and the receiver waits only for the
//!   task it polled last, so loom reports a deadlock. The senders stay alive until the receiver is done (a dropping
//!   sender wakes the receiver too, which would hide a lost wake-up), except in the models of the disconnect;
//! - a receiver that waits for a sender: the senders inside `unpark` stay there until the receiver is done, so loom
//!   reports a model that never ends;
//! - unsynchronised access to the hook, a task cell or a value: all of them contain a `loom::cell::UnsafeCell`;
//! - a value that is stranded, dropped twice, or both returned and dropped (counted), and a leaked value or task (they
//!   hold a loom `Arc`, which loom checks at the end of each execution).
//!
//! Limits:
//! - Loom's `SeqCst` fences also synchronise with each other, which C++ and Rust do not promise. So loom could accept a
//!   missing `Acquire` or `Release` when a fence of each thread always lies between the two accesses. In each model
//!   here some interleavings have none. Miri's fences have the same limit. Loom treats `SeqCst` accesses as `AcqRel`,
//!   which is why the channel uses none for its handshakes.
//! - At most 3 preemptions per execution (like the other models), `LOOM_MAX_PREEMPTIONS` sets another bound. Loom
//!   doesn't reorder a load after a later store, so it can't show what that could break (see `wake_slot`: the claims
//!   read the pointer's target only after the compare-and-swap).
//! - The links inside chains (`next`, `registry_next`) are `std` atomics: they synchronise nothing. The owner's `gone`
//!   flag, inbox and counts are loom's, like the rest.
//!
//! ```sh
//! RUSTFLAGS="--cfg gk_loom" cargo test --release --test loom_channel
//! ```
#![cfg(gk_loom)]

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GkAsyncWaker, GkChannelMemory, GkHeapMemory, GkReceiver, GkSender, GkTreiberChannel, GkTreiberChannelConfig, GkTreiberChannelError,
    GkTrySendError, GkWaker,
};

use loom::{
    cell::UnsafeCell,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use std::{
    alloc::Layout,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    ptr::NonNull,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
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
///
/// Everything here that blocks uses this, never `thread::park`: loom can't handle an `unpark` of a thread that waits for
/// something else (a join), which a late wake-up of an earlier task would be. Loom's `Notify` can wake up early, which
/// adds nothing here and multiplies the interleavings.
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
    /// Reported as leaked by loom if the channel loses the task's waker.
    _alive: Arc<()>,
}

impl Task {
    fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self { woken: Event::new(), _alive: Arc::new(()) })
    }

    /// Sleeps until this very task is woken.
    fn wait(&self) {
        self.woken.wait();
    }
}

impl Wake for Task {
    fn wake(self: std::sync::Arc<Self>) {
        self.woken.set();
    }
}

/// What a [`Hook`] does in `unpark`, after it woke the receiver.
#[derive(Clone)]
enum Then {
    Return,
    /// Stay there until the event opens.
    Hold(Arc<Event>),
    /// The first one panics. A `std` flag: it is not part of the model.
    PanicOnce(std::sync::Arc<std::sync::atomic::AtomicBool>),
}

/// Whom a [`Hook`] wakes.
enum Wakes {
    Nobody,
    Task(Waker),
    Thread,
}

/// A hook for tasks and for threads. Its state is in a loom cell, so loom reports any change during `unpark`, and any
/// `unpark` that does not see the last change.
struct Hook {
    wakes: UnsafeCell<Wakes>,
    token: Event,
    then: Then,
    _alive: Arc<()>,
}

// Safety (both): loom runs one thread at a time and checks every access to the cell.
unsafe impl Send for Hook {}
unsafe impl Sync for Hook {}

impl Hook {
    fn new(then: Then) -> Self {
        Self { wakes: UnsafeCell::new(Wakes::Nobody), token: Event::new(), then, _alive: Arc::new(()) }
    }
}

impl GkWaker for Hook {
    fn prepare(&mut self) {
        self.wakes.with_mut(|wakes| unsafe { *wakes = Wakes::Thread });
    }

    fn park(&self, _timeout: Option<Duration>) {
        self.token.wait_and_clear();
    }

    fn unpark(&self) {
        // Two looks with a scheduling point between them: a change in between is a race as well.
        self.wakes.with(|wakes| unsafe {
            match &*wakes {
                Wakes::Task(task) => task.wake_by_ref(),
                Wakes::Thread => self.token.set(),
                Wakes::Nobody => unreachable!("published without `prepare` or `register`"),
            }
        });
        match &self.then {
            Then::Return => {}
            Then::Hold(event) => event.wait(),
            // BRANCH: only the first panics
            Then::PanicOnce(done) => {
                if !done.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    resume_unwind(Box::new("planned"));
                }
            }
        }
        self.wakes.with(|wakes| unsafe { assert!(!matches!(*wakes, Wakes::Nobody)) });
    }
}

impl GkAsyncWaker for Hook {
    fn register(&mut self, waker: &Waker) {
        let waker = waker.clone();
        self.wakes.with_mut(|wakes| unsafe { *wakes = Wakes::Task(waker) });
    }
}

/// How many values were dropped by anyone but [`Value::take`]. A `std` atomic: it is read after the joins.
type Drops = std::sync::Arc<std::sync::atomic::AtomicUsize>;

/// A value whose content is only visible to a thread that synchronised with the sender, also when it is dropped.
struct Value {
    number: Arc<UnsafeCell<u32>>,
    drops: Drops,
}

// Safety: loom checks every access to the cell.
unsafe impl Send for Value {}

impl Value {
    fn new(number: u32, drops: &Drops) -> Self {
        let cell = Arc::new(UnsafeCell::new(0));
        cell.with_mut(|cell| unsafe { *cell = number });
        Self { number: cell, drops: drops.clone() }
    }

    fn read(&self) -> u32 {
        self.number.with(|number| unsafe { *number })
    }

    /// The number, without counting a drop.
    fn take(self) -> u32 {
        let number = self.read();
        self.drops.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        number
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        assert!(self.read() > 0);
        self.drops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

type Channel = GkTreiberChannel<Value, Hook>;
type Sender = GkSender<Value, Hook>;
type Receiver = GkReceiver<Value, Hook>;

fn small() -> GkTreiberChannelConfig {
    GkTreiberChannelConfig::DEFAULT.with_slab_nodes(3).with_grow_nodes(1).with_spin_polls(0).with_return_batch(1)
}

fn channel(then: Then) -> (Channel, Receiver) {
    let channel = Channel::with_config(small()).unwrap();
    let rx = channel.receiver_with_waker(Hook::new(then)).unwrap();
    (channel, rx)
}

/// One poll, with a task of its own.
fn poll(rx: &mut Receiver) -> (Poll<Result<u32, GkTreiberChannelError>>, std::sync::Arc<Task>) {
    let task = Task::new();
    let polled = rx.poll_recv(&mut Context::from_waker(&Waker::from(task.clone())));
    (polled.map(|result| result.map(Value::take)), task)
}

/// Receives `count` values and adds them up. Each poll has a new task, and only that one may end the wait.
fn receive(rx: &mut Receiver, count: usize) -> u32 {
    let (mut sum, mut got) = (0, 0);
    while got < count {
        match poll(rx) {
            (Poll::Ready(value), _) => {
                sum += value.unwrap();
                got += 1;
            }
            (Poll::Pending, task) => task.wait(),
        }
    }
    sum
}

/// Sends `values` on a thread, which hands the sender back so that it lives until the join.
fn send_all(mut tx: Sender, values: &'static [u32], drops: &Drops) -> thread::JoinHandle<Sender> {
    let drops = drops.clone();
    thread::spawn(move || {
        for &value in values {
            assert!(tx.try_send(Value::new(value, &drops)).is_ok());
        }
        tx
    })
}

fn dropped(drops: &Drops) -> usize {
    drops.load(std::sync::atomic::Ordering::Relaxed)
}

// ==== Waking the receiver ====

/// Wake vs registering again with another task: one sender, whose second wake-up may find the first one's hook back, or
/// still with itself on the way out.
#[test]
fn a_wake_races_polls_by_other_tasks() {
    check(|| {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let sender = send_all(channel.sender().unwrap(), &[1, 2], &drops);
        assert_eq!(receive(&mut rx, 2), 3);
        assert!(poll(&mut rx).0.is_pending());
        drop(sender.join().unwrap());
        drop(rx);
        assert_eq!(dropped(&drops), 0);
    });
}

/// The same with two senders, so that one may look for the receiver, or claim it, while the other is still inside
/// `unpark` for an earlier task.
#[test]
fn two_wakes_race_polls_by_other_tasks() {
    check(|| {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let senders = [send_all(channel.sender().unwrap(), &[1], &drops), send_all(channel.sender().unwrap(), &[2], &drops)];
        assert_eq!(receive(&mut rx, 2), 3);
        for sender in senders {
            drop(sender.join().unwrap());
        }
    });
}

/// Wake vs empty poll: whoever claims the first sleep stays inside `unpark` until the receiver has received everything
/// and polled the empty channel. No poll may wait for it.
#[test]
fn no_poll_waits_for_a_held_unpark() {
    check(|| {
        let release = Arc::new(Event::new());
        let (channel, mut rx) = channel(Then::Hold(release.clone()));
        let drops = Drops::default();
        let senders = [channel.sender().unwrap(), channel.sender().unwrap()];
        let (pending, task) = poll(&mut rx);
        assert!(pending.is_pending());
        let [first, second] = senders;
        let senders = [send_all(first, &[1], &drops), send_all(second, &[2], &drops)];
        task.wait();
        assert_eq!(receive(&mut rx, 2), 3);
        assert!(poll(&mut rx).0.is_pending());
        release.set();
        for sender in senders {
            drop(sender.join().unwrap());
        }
    });
}

/// Three sleeps with task cells, while one sender holds the hook. The other one claims two of them, so each cell that
/// the receiver uses last was donated, and the last of those was read by the sender before.
#[test]
fn task_cells_change_hands() {
    check(|| {
        let release = Arc::new(Event::new());
        let (channel, mut rx) = channel(Then::Hold(release.clone()));
        let drops = Drops::default();
        let (holder, sender) = (channel.sender().unwrap(), channel.sender().unwrap());
        let (pending, task) = poll(&mut rx);
        assert!(pending.is_pending());
        let holder = send_all(holder, &[4], &drops);
        task.wait();
        assert_eq!(receive(&mut rx, 1), 4);
        // From here on the holder only waits.
        let sender = send_all(sender, &[1, 2], &drops);
        assert_eq!(receive(&mut rx, 2), 3);
        assert!(poll(&mut rx).0.is_pending());
        drop(rx);
        release.set();
        drop(holder.join().unwrap());
        drop(sender.join().unwrap());
    });
}

/// The same with one sender that claims twice, so it donates a cell it has used, and a receiver that polls without
/// waiting. Nothing but the cell's own hand-over orders the sender's use of it before the receiver's (a receiver that
/// waits for its task is also synchronised by the wake-up).
#[test]
fn a_used_cell_is_handed_back() {
    check(|| {
        let release = Arc::new(Event::new());
        let (channel, mut rx) = channel(Then::Hold(release.clone()));
        let drops = Drops::default();
        let (stuck, quick) = (channel.sender().unwrap(), channel.sender().unwrap());
        let (pending, task) = poll(&mut rx);
        assert!(pending.is_pending());
        let stuck = send_all(stuck, &[9], &drops);
        task.wait();
        assert_eq!(poll(&mut rx).0, Poll::Ready(Ok(9)));
        assert!(poll(&mut rx).0.is_pending());
        let quick = send_all(quick, &[1, 2], &drops);
        for _ in 0..4 {
            drop(poll(&mut rx));
        }
        release.set();
        drop((stuck.join().unwrap(), quick.join().unwrap()));
    });
}

/// The hook comes back while the receiver sleeps with, or registers, a task cell: the first sender's way out of
/// `unpark` races a second sender's wake-up and the polls.
#[test]
fn the_hook_comes_back_while_a_task_sleeps_in_a_cell() {
    check(|| {
        let release = Arc::new(Event::new());
        let (channel, mut rx) = channel(Then::Hold(release.clone()));
        let drops = Drops::default();
        let (holder, sender) = (channel.sender().unwrap(), channel.sender().unwrap());
        let (pending, task) = poll(&mut rx);
        assert!(pending.is_pending());
        let holder = send_all(holder, &[4], &drops);
        task.wait();
        assert_eq!(receive(&mut rx, 1), 4);
        release.set();
        let sender = send_all(sender, &[1, 2], &drops);
        assert_eq!(receive(&mut rx, 2), 3);
        drop(holder.join().unwrap());
        drop(sender.join().unwrap());
    });
}

/// An `unpark` that panics, in a send: the polls go on, and the next sends wake them.
#[test]
fn a_panicking_unpark_loses_nothing() {
    check(|| {
        let (channel, mut rx) = channel(Then::PanicOnce(Default::default()));
        let drops = Drops::default();
        let mut tx = channel.sender().unwrap();
        let (pending, task) = poll(&mut rx);
        assert!(pending.is_pending());
        let sender = {
            let drops = drops.clone();
            thread::spawn(move || {
                let send = AssertUnwindSafe(|| assert!(tx.try_send(Value::new(1, &drops)).is_ok()));
                assert_eq!(catch_unwind(send).unwrap_err().downcast_ref(), Some(&"planned"));
                assert!(tx.try_send(Value::new(2, &drops)).is_ok());
                tx
            })
        };
        task.wait();
        assert_eq!(receive(&mut rx, 2), 3);
        assert!(poll(&mut rx).0.is_pending());
        drop(sender.join().unwrap());
        // The hook is at home again, so this publishes it, not the cell.
        let mut tx = channel.sender().unwrap();
        let (pending, task) = poll(&mut rx);
        assert!(pending.is_pending());
        assert!(tx.try_send(Value::new(3, &drops)).is_ok());
        task.wait();
        assert_eq!(receive(&mut rx, 1), 3);
    });
}

/// The same for the blocking receive, which needs the hook back to sleep again.
#[test]
fn the_blocking_receive_sleeps_again_after_a_panicking_unpark() {
    check(|| {
        let (channel, mut rx) = channel(Then::PanicOnce(Default::default()));
        let drops = Drops::default();
        let mut tx = channel.sender().unwrap();
        let sender = {
            let drops = drops.clone();
            thread::spawn(move || {
                for value in [1, 2] {
                    // BRANCH: it panics only if the receiver slept
                    let send = AssertUnwindSafe(|| assert!(tx.try_send(Value::new(value, &drops)).is_ok()));
                    if let Err(panic) = catch_unwind(send) {
                        assert_eq!(panic.downcast_ref(), Some(&"planned"));
                    }
                }
                tx
            })
        };
        for value in [1, 2] {
            assert_eq!(rx.recv().map(Value::take), Ok(value));
        }
        drop(sender.join().unwrap());
        assert!(rx.recv().is_err());
    });
}

/// The blocking receive and one sender that sends twice: through fresh markers, and markers left from an earlier sleep.
#[test]
fn the_blocking_receive_loses_no_wakeup() {
    check(|| {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let sender = send_all(channel.sender().unwrap(), &[1, 2], &drops);
        assert_eq!([1, 2].map(|_| rx.recv().unwrap().take()), [1, 2]);
        drop(sender.join().unwrap());
    });
}

/// The blocking receive, a sender it knows, and one that registers while it may be asleep. (The scenario of
/// `tests/loom_channel_park.rs` is this one and the one above in one model, which takes minutes on the real code.)
#[test]
fn the_blocking_receive_is_woken_by_a_new_sender() {
    check(|| {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let early = send_all(channel.sender().unwrap(), &[1], &drops);
        let late = {
            let (channel, drops) = (channel.clone(), drops.clone());
            thread::spawn(move || {
                let mut tx = channel.sender().unwrap();
                assert!(tx.try_send(Value::new(2, &drops)).is_ok());
                tx
            })
        };
        let sum: u32 = (0..2).map(|_| rx.recv().unwrap().take()).sum();
        assert_eq!(sum, 3);
        drop(early.join().unwrap());
        drop(late.join().unwrap());
    });
}

/// The last sender's disconnect vs registering, with two senders that only disconnect: either may be the last.
#[test]
fn the_last_disconnect_wakes_the_task_that_registers() {
    check(|| {
        let (channel, mut rx) = channel(Then::Return);
        let senders = [channel.sender().unwrap(), channel.sender().unwrap()];
        let threads = senders.map(|sender| thread::spawn(move || drop(sender)));
        loop {
            match poll(&mut rx) {
                (Poll::Ready(result), _) => {
                    assert_eq!(result, Err(GkTreiberChannelError::DISCONNECTED));
                    break;
                }
                (Poll::Pending, task) => task.wait(),
            }
        }
        for thread in threads {
            thread.join().unwrap();
        }
    });
}

/// The heap, with a count of its blocks. A `std` atomic: what matters is which wake-ups the receiver gets, and those
/// are modelled.
#[derive(Clone, Default)]
struct Blocks(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl Blocks {
    fn get(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
}

// Safety: forwards to the heap.
unsafe impl GkChannelMemory for Blocks {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(ptr, layout) }
    }
}

/// A sender that is not the last one is dropped after the receiver went to sleep, for a second task: that task is woken,
/// and the next poll frees the thread channel. No other sender does anything, so without the wake-up the model
/// deadlocks. `held`: another sender is inside `unpark` when the sender leaves, and returns from it at any time.
///
/// Only a receiver that already sleeps is woken. A sender that is dropped during the poll, after the poll looked at it,
/// may find nobody to wake, and the receiver's last look before it sleeps is for jobs and the last disconnect only. The
/// thread channel is then freed by the poll after the next wake-up. (0.17.0 did the same.)
fn a_sender_leaves(held: bool) {
    check(move || {
        let release = Arc::new(Event::new());
        let memory = Blocks::default();
        let channel = GkTreiberChannel::<Value, Hook, Blocks>::with_memory(small(), memory.clone()).unwrap();
        let mut rx = channel.receiver_with_waker(Hook::new(if held { Then::Hold(release.clone()) } else { Then::Return })).unwrap();
        let drops = Drops::default();
        let mut stays = channel.sender().unwrap();
        let before = memory.get();
        let leaves = channel.sender().unwrap();
        let mut poll = move || {
            let task = Task::new();
            (rx.poll_recv(&mut Context::from_waker(&Waker::from(task.clone()))).map(|value| value.unwrap().take()), task)
        };
        // BRANCH: one sender claims the hook and stays inside `unpark`
        let stuck = if held {
            let (pending, task) = poll();
            assert!(pending.is_pending());
            let drops = drops.clone();
            let stuck = thread::spawn(move || {
                assert!(stays.try_send(Value::new(1, &drops)).is_ok());
                stays
            });
            task.wait();
            assert_eq!(poll().0, Poll::Ready(1));
            Ok(stuck)
        } else {
            Err(stays)
        };
        assert!(poll().0.is_pending());
        let (pending, task) = poll();
        assert!(pending.is_pending());
        let leaving = thread::spawn(move || drop(leaves));
        release.set();
        task.wait();
        assert!(poll().0.is_pending());
        // The thread channel and its slab are freed; the sender frees its cell itself, after the wake-up.
        assert!(memory.get() <= before + 1);
        leaving.join().unwrap();
        assert_eq!(memory.get(), before);
        if let Ok(stuck) = stuck {
            drop(stuck.join().unwrap());
        }
    });
}

#[test]
fn a_sender_that_is_not_the_last_wakes_the_receiver_when_dropped() {
    a_sender_leaves(false);
}

#[test]
fn a_sender_that_is_not_the_last_wakes_the_receiver_when_dropped_while_an_unpark_is_held() {
    a_sender_leaves(true);
}

/// A sender sends twice and is dropped, and the receiver polls without waiting, so neither a wake-up nor (for the second
/// push, which replaces no parked marker) the fence of one orders its looks. A poll that sees the last disconnect, or
/// retires a sender that is gone (`others_left`), must see every push.
fn the_last_push_is_seen(others_left: bool) {
    check(move || {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let other = others_left.then(|| channel.sender().unwrap());
        let sender = {
            let (mut tx, drops) = (channel.sender().unwrap(), drops.clone());
            thread::spawn(move || {
                for value in [1, 2] {
                    assert!(tx.try_send(Value::new(value, &drops)).is_ok());
                }
            })
        };
        let mut got = 0;
        for _ in 0..4 {
            match poll(&mut rx).0 {
                Poll::Ready(Ok(_)) => got += 1,
                Poll::Ready(Err(_)) => assert_eq!(got, 2, "disconnected before the last value"),
                Poll::Pending => {}
            }
        }
        sender.join().unwrap();
        while let Poll::Ready(Ok(_)) = poll(&mut rx).0 {
            got += 1;
        }
        assert_eq!(got, 2, "a sender was retired before its last value");
        drop(other);
    });
}

#[test]
fn the_last_push_is_seen_before_the_disconnect() {
    the_last_push_is_seen(false);
}

#[test]
fn the_last_push_is_seen_before_a_sender_is_retired() {
    the_last_push_is_seen(true);
}

/// One sender that sends and is dropped at once, for both kinds of receive: the value arrives, then the disconnect.
#[test]
fn a_send_and_the_disconnect_are_both_seen() {
    for blocking in [false, true] {
        check(move || {
            let (channel, mut rx) = channel(Then::Return);
            let drops = Drops::default();
            let mut tx = channel.sender().unwrap();
            let sender = {
                let drops = drops.clone();
                thread::spawn(move || assert!(tx.try_send(Value::new(1, &drops)).is_ok()))
            };
            let mut results = Vec::new();
            while results.len() < 2 {
                // BRANCH: the two kinds of receive
                if blocking {
                    results.push(rx.recv().map(Value::take));
                } else {
                    match poll(&mut rx) {
                        (Poll::Ready(result), _) => results.push(result),
                        (Poll::Pending, task) => task.wait(),
                    }
                }
            }
            assert_eq!(results, [Ok(1), Err(GkTreiberChannelError::DISCONNECTED)]);
            sender.join().unwrap();
        });
    }
}

/// `unpark` in progress vs the receiver's drop, which takes back whatever is published: the hook (no poll after the
/// first), or the hook or a task cell (one more poll, and a second sender). The senders free what is left.
fn race_wakes_with_the_drop(senders: usize, more_polls: usize) {
    check(move || {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let senders: Vec<_> = (0..senders).map(|_| channel.sender().unwrap()).collect();
        drop(channel);
        assert!(poll(&mut rx).0.is_pending());
        let threads: Vec<_> = senders
            .into_iter()
            .map(|mut tx| {
                let drops = drops.clone();
                thread::spawn(move || {
                    // BRANCH: refused if the receiver is gone by now; dropped once either way
                    let sent = tx.try_send(Value::new(1, &drops));
                    assert!(matches!(sent, Ok(()) | Err(GkTrySendError::Closed(_))));
                })
            })
            .collect();
        let received = (0..more_polls).filter(|_| matches!(poll(&mut rx).0, Poll::Ready(Ok(_)))).count();
        drop(rx);
        let count = threads.len();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(dropped(&drops), count - received);
    });
}

#[test]
fn a_wake_races_the_receivers_drop() {
    race_wakes_with_the_drop(1, 0);
}

#[test]
fn two_wakes_race_a_poll_and_the_receivers_drop() {
    race_wakes_with_the_drop(2, 2);
}

// ==== A send and the receiver's drop ====

/// Sends `count` values. Returns the sender, how many were sent, and the refused values.
fn send_until_refused(tx: &mut Sender, count: u32, drops: &Drops) -> (usize, Vec<Value>) {
    let (mut sent, mut refused) = (0, Vec::new());
    for number in 1..=count {
        match tx.try_send(Value::new(number, drops)) {
            Ok(()) => {
                assert!(refused.is_empty(), "a channel that refused a value is closed for good");
                sent += 1;
            }
            Err(GkTrySendError::Closed(back)) => {
                assert_eq!(back.read(), number);
                refused.push(back);
            }
            Err(GkTrySendError::Full(_)) => unreachable!("the channel is unbounded"),
        }
    }
    (sent, refused)
}

/// After all the calls have returned, and with every sender alive: exactly the values that were sent are dropped, and
/// the refused ones are intact.
fn race_the_receivers_drop(senders: usize, count: u32, pending: bool) {
    check(move || {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let senders: Vec<_> = (0..senders).map(|_| channel.sender().unwrap()).collect();
        // BRANCH: the receiver knows the outboxes and has marked them, or has never seen them
        if pending {
            assert!(poll(&mut rx).0.is_pending());
        }
        let threads: Vec<_> = senders
            .into_iter()
            .map(|mut tx| {
                let drops = drops.clone();
                thread::spawn(move || {
                    let (sent, refused) = send_until_refused(&mut tx, count, &drops);
                    (tx, sent, refused)
                })
            })
            .collect();
        drop(rx);
        let ends: Vec<_> = threads.into_iter().map(|thread| thread.join().unwrap()).collect();
        let sent: usize = ends.iter().map(|(_, sent, _)| sent).sum();
        let refused: usize = ends.iter().map(|(.., refused)| refused.len()).sum();
        assert_eq!(dropped(&drops), sent, "every sent value is dropped, and only those");
        drop(ends);
        assert_eq!(dropped(&drops), sent + refused);
    });
}

#[test]
fn one_senders_values_are_not_stranded() {
    race_the_receivers_drop(1, 2, false);
    race_the_receivers_drop(1, 2, true);
}

#[test]
fn two_senders_values_are_not_stranded() {
    race_the_receivers_drop(2, 1, false);
    race_the_receivers_drop(2, 1, true);
}

/// A sender that is created, sends and stays alive while the receiver is dropped. A second thread creates one too, so
/// registrations race each other.
#[test]
fn a_sender_created_during_the_receivers_drop_strands_nothing() {
    check(|| {
        let (channel, rx) = channel(Then::Return);
        let drops = Drops::default();
        let opened = Arc::new(AtomicUsize::new(0));
        let creators: Vec<_> = (0..2)
            .map(|_| {
                let (channel, drops, opened) = (channel.clone(), drops.clone(), opened.clone());
                thread::spawn(move || match channel.sender() {
                    Ok(mut tx) => {
                        opened.fetch_add(1, Ordering::Relaxed);
                        let (sent, refused) = send_until_refused(&mut tx, 1, &drops);
                        (Some(tx), sent, refused)
                    }
                    Err(error) => {
                        assert_eq!(error, GkTreiberChannelError::CLOSED);
                        (None, 0, Vec::new())
                    }
                })
            })
            .collect();
        drop(rx);
        let ends: Vec<_> = creators.into_iter().map(|thread| thread.join().unwrap()).collect();
        let sent: usize = ends.iter().map(|(_, sent, _)| sent).sum();
        assert_eq!(ends.iter().filter(|(tx, ..)| tx.is_some()).count(), opened.load(Ordering::Relaxed));
        assert_eq!(dropped(&drops), sent);
        assert_eq!(channel.sender().err(), Some(GkTreiberChannelError::CLOSED));
    });
}

/// A sender that sends and is dropped while the receiver is dropped: the nodes of the last chain go home to a sender
/// that is leaving (an orphaned thread channel), whose memory is freed by whoever is last. A taken chain is in the
/// receiver's hands at the time.
#[test]
fn the_sender_and_the_receiver_are_dropped_together() {
    check(|| {
        let (channel, mut rx) = channel(Then::Return);
        let drops = Drops::default();
        let mut tx = channel.sender().unwrap();
        drop(channel);
        for number in [1, 2] {
            assert!(tx.try_send(Value::new(number, &drops)).is_ok());
        }
        assert_eq!(rx.try_recv().map(Value::take), Some(1));
        let sender = {
            let drops = drops.clone();
            thread::spawn(move || {
                let (sent, refused) = send_until_refused(&mut tx, 1, &drops);
                assert_eq!(sent + refused.len(), 1);
            })
        };
        drop(rx);
        sender.join().unwrap();
        assert_eq!(dropped(&drops), 2);
    });
}
