//! Two guarantees of the channel, and what they rest on:
//!
//! - **`poll_recv` never waits for another thread**, however long a sender stays inside `unpark` (an executor's
//!   `wake()`), and a wake that panics breaks nothing: later polls, sends and wake-ups work. The blocking receives
//!   recover from the panic too, and `recv_timeout` keeps its deadline.
//! - **No value is stranded**: once a send that returned `Ok` and the receiver's drop have both finished, the value was
//!   received or dropped, even while its sender lives. A refused value comes back, and is never dropped by the channel.
//!
//! The tests hold or fail user code (`unpark`, `wake`, `allocate`, `drop`) at a chosen point, so they reach the exact
//! interleaving without sleeping. They wait for events; the time limits only stop a regression from hanging the suite.
//! All of them run under Miri (`just miri`). The models of the same code are in `tests/loom_channel.rs`.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GkAsyncWaker, GkChannelMemory, GkHeapMemory, GkReceiver, GkSender, GkTaskWaker, GkThreadWaker, GkTreiberChannel,
    GkTreiberChannelConfig, GkTreiberChannelError, GkTrySendError, GkWaker, gk_dispatch,
};

use std::{
    alloc::Layout,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    ptr::NonNull,
    sync::{
        Arc, Barrier, Mutex, Weak,
        atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

// ==== Helpers ====

/// Far more than any step needs. Miri's clock counts interpreted steps, so it gets more.
const LIMIT: Duration = Duration::from_secs(if cfg!(miri) { 40 } else { 10 });

/// Runs `f` on a thread and fails the test if it does not finish. A thread that never finishes is left behind.
#[track_caller]
fn within<R: Send + 'static>(what: &str, f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    let thread = thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(LIMIT) {
        Ok(result) => {
            thread.join().unwrap();
            result
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => resume_unwind(thread.join().unwrap_err()),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("HANG, did not finish: {what}"),
    }
}

/// Like [`within`] for work that is long because it has many rounds: it fails when no round ends for [`LIMIT`], not when
/// all of them take longer than that. On a busy machine, rounds that start threads get many times slower. `f` adds to the
/// counter as its rounds end.
#[track_caller]
fn within_rounds(what: &str, f: impl FnOnce(&AtomicUsize) + Send + 'static) {
    let ended = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::channel();
    let thread = thread::spawn({
        let ended = ended.clone();
        move || {
            f(&ended);
            let _ = tx.send(());
        }
    });
    let mut seen = 0;
    loop {
        match rx.recv_timeout(LIMIT) {
            Ok(()) => return thread.join().unwrap(),
            Err(mpsc::RecvTimeoutError::Disconnected) => resume_unwind(thread.join().unwrap_err()),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let now = ended.load(Ordering::Relaxed);
                assert!(now > seen, "HANG, no progress after {now} rounds: {what}");
                seen = now;
            }
        }
    }
}

fn small() -> GkTreiberChannelConfig {
    GkTreiberChannelConfig::DEFAULT.with_slab_nodes(2).with_grow_nodes(2).with_spin_polls(1)
}

/// Unwinds without the panic hook's message.
fn planned_panic() {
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

/// A point in user code that reports that it was reached, then waits until the test opens it (or drops its end).
struct Gate {
    reached: mpsc::Sender<()>,
    open: Mutex<mpsc::Receiver<()>>,
}

/// The test's end of a [`Gate`]. Dropping it opens the gate for good.
struct Holder {
    reached: mpsc::Receiver<()>,
    open: mpsc::Sender<()>,
}

fn gate() -> (Arc<Gate>, Holder) {
    let (reached_tx, reached) = mpsc::channel();
    let (open, open_rx) = mpsc::channel();
    (Arc::new(Gate { reached: reached_tx, open: Mutex::new(open_rx) }), Holder { reached, open })
}

impl Gate {
    fn pass(&self) {
        // BRANCH: the test has failed already. Its unwinding may drop a sender, which wakes the task, before it drops the
        // `Holder`, so waiting here would turn the failure into a hang.
        if thread::panicking() {
            return;
        }
        let _ = self.reached.send(());
        let _ = self.open.lock().unwrap().recv();
    }
}

impl Holder {
    #[track_caller]
    fn wait_until_reached(&self) {
        self.reached.recv_timeout(LIMIT).expect("the gate was not reached");
    }

    fn open(&self) {
        let _ = self.open.send(());
    }
}

impl Wake for Gate {
    fn wake(self: Arc<Self>) {
        self.pass();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.pass();
    }
}

/// Counts its wake-ups.
#[derive(Default)]
struct Count(AtomicUsize);

impl Count {
    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Every wake-up panics.
struct PanicWake;

impl Wake for PanicWake {
    fn wake(self: Arc<Self>) {
        planned_panic();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        planned_panic();
    }
}

type AsyncSender<W = GkTaskWaker> = GkSender<u32, W>;
type AsyncReceiver<W = GkTaskWaker> = GkReceiver<u32, W>;

/// Polls on another thread, so a poll that never returns fails the test instead of hanging it.
#[track_caller]
fn poll<W: GkAsyncWaker>(mut rx: AsyncReceiver<W>, waker: &Waker) -> (Poll<Result<u32, GkTreiberChannelError>>, AsyncReceiver<W>) {
    let waker = waker.clone();
    within("poll_recv waited for another thread", move || (rx.poll_recv(&mut Context::from_waker(&waker)), rx))
}

/// `sender.try_send(value)` on its own thread, which may get stuck in a wake-up.
fn send_on_thread<W: GkWaker>(mut tx: AsyncSender<W>, value: u32) -> thread::JoinHandle<AsyncSender<W>> {
    thread::spawn(move || {
        tx.try_send(value).unwrap();
        tx
    })
}

// ==== A wake-up that takes its time ====

/// Polls, sends and wake-ups go on while one, then two, then three senders are inside a wake-up. The task registered
/// last is the one that is woken.
#[test]
fn poll_recv_does_not_wait_for_senders_inside_wake() {
    let channel = GkTreiberChannel::<u32, GkTaskWaker>::with_config(small()).unwrap();
    let mut rx = channel.receiver().unwrap();
    let mut quick = channel.sender().unwrap();
    let mut held = Vec::new();
    for round in 0..3u32 {
        let (gate, holder) = gate();
        let pending;
        (pending, rx) = poll(rx, &Waker::from(gate));
        assert!(pending.is_pending());
        let sender = send_on_thread(channel.sender().unwrap(), round);
        holder.wait_until_reached();
        held.push((holder, sender));
        // The sender is inside the wake-up of the task above, and stays there.
        let ready;
        (ready, rx) = poll(rx, Waker::noop());
        assert_eq!(ready, Poll::Ready(Ok(round)));
        // BRANCH: another task registers, is replaced by a third, and only that one is woken, once per sleep
        for value in [10, 11] {
            let (replaced, current) = (Arc::new(Count::default()), Arc::new(Count::default()));
            for count in [&replaced, &current] {
                let pending;
                (pending, rx) = poll(rx, &Waker::from(count.clone()));
                assert!(pending.is_pending());
            }
            quick.try_send(value).unwrap();
            quick.try_send(value).unwrap();
            assert_eq!((replaced.get(), current.get()), (0, 1));
            // The channel keeps no task it no longer needs.
            assert_eq!(Arc::strong_count(&replaced), 1);
            for _ in 0..2 {
                let ready;
                (ready, rx) = poll(rx, Waker::noop());
                assert_eq!(ready, Poll::Ready(Ok(value)));
            }
            assert_eq!(current.get(), 1);
        }
    }
    // Release the oldest first, then the others in reverse, with polls in between.
    for index in [0, 1, 0] {
        let (holder, sender) = held.remove(index);
        holder.open();
        drop(sender.join().unwrap());
        let count = Arc::new(Count::default());
        let pending;
        (pending, rx) = poll(rx, &Waker::from(count.clone()));
        assert!(pending.is_pending());
        quick.try_send(20).unwrap();
        assert_eq!(count.get(), 1);
        let ready;
        (ready, rx) = poll(rx, Waker::noop());
        assert_eq!(ready, Poll::Ready(Ok(20)));
    }
    drop(quick);
    assert_eq!(poll(rx, Waker::noop()).0, Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)));
}

/// A hook of the user's own: `register` and `unpark` like `GkTaskWaker`, with a gate in `unpark`. It also checks that
/// the channel never changes it while `unpark` runs.
struct HookWaker {
    task: Option<Waker>,
    gate: Arc<Gate>,
    /// Pass the gate in the next `unpark`.
    hold: Arc<AtomicBool>,
    unparks: Arc<AtomicUsize>,
    registers: Arc<AtomicUsize>,
    in_unpark: AtomicBool,
}

impl GkWaker for HookWaker {
    fn prepare(&mut self) {
        assert!(!*self.in_unpark.get_mut(), "prepare during unpark");
    }

    fn park(&self, _timeout: Option<Duration>) {
        thread::yield_now();
    }

    fn unpark(&self) {
        self.in_unpark.store(true, Ordering::SeqCst);
        self.unparks.fetch_add(1, Ordering::SeqCst);
        // BRANCH: the test wants this one held
        if self.hold.swap(false, Ordering::SeqCst) {
            self.gate.pass();
        }
        self.task.as_ref().unwrap().wake_by_ref();
        self.in_unpark.store(false, Ordering::SeqCst);
    }
}

impl GkAsyncWaker for HookWaker {
    fn register(&mut self, waker: &Waker) {
        assert!(!*self.in_unpark.get_mut(), "register during unpark");
        self.registers.fetch_add(1, Ordering::SeqCst);
        self.task = Some(waker.clone());
    }
}

/// With a hook of the user's own: it is used whenever no `unpark` runs. While one runs, the hook is left alone and the
/// task is woken directly.
#[test]
fn a_custom_hook_is_left_alone_while_its_unpark_runs_and_used_again_afterwards() {
    let channel = GkTreiberChannel::<u32, HookWaker>::with_config(small()).unwrap();
    let (gate, holder) = gate();
    let (hold, unparks, registers) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let hook =
        HookWaker { task: None, gate, hold, unparks: unparks.clone(), registers: registers.clone(), in_unpark: AtomicBool::new(false) };
    let mut rx = channel.receiver_with_waker(hook).unwrap();
    let mut quick = channel.sender().unwrap();
    let uses = || (registers.load(Ordering::SeqCst), unparks.load(Ordering::SeqCst));

    let first = Arc::new(Count::default());
    let pending;
    (pending, rx) = poll(rx, &Waker::from(first.clone()));
    assert!(pending.is_pending());
    let sender = send_on_thread(channel.sender().unwrap(), 1);
    holder.wait_until_reached();
    assert_eq!(uses(), (1, 1));

    let ready;
    (ready, rx) = poll(rx, Waker::noop());
    assert_eq!(ready, Poll::Ready(Ok(1)));
    let second = Arc::new(Count::default());
    let pending;
    (pending, rx) = poll(rx, &Waker::from(second.clone()));
    assert!(pending.is_pending());
    quick.try_send(2).unwrap();
    assert_eq!((first.get(), second.get(), uses()), (0, 1, (1, 1)));

    holder.open();
    drop(sender.join().unwrap());
    // The wake-up that was in flight reached the task it was for, and nobody else.
    assert_eq!((first.get(), second.get()), (1, 1));
    let ready;
    (ready, rx) = poll(rx, Waker::noop());
    assert_eq!(ready, Poll::Ready(Ok(2)));
    let third = Arc::new(Count::default());
    let (pending, _rx) = poll(rx, &Waker::from(third.clone()));
    assert!(pending.is_pending());
    quick.try_send(3).unwrap();
    assert_eq!((third.get(), uses()), (1, (2, 2)));
}

/// A dropping sender wakes the receiver too, and can be held there: the receiver sees the disconnect at once, or goes
/// on with the senders that are left.
#[test]
fn poll_recv_does_not_wait_for_a_sender_whose_drop_is_inside_wake() {
    for others_left in [false, true] {
        let channel = GkTreiberChannel::<u32, GkTaskWaker>::with_config(small()).unwrap();
        let rx = channel.receiver().unwrap();
        let dropped = channel.sender().unwrap();
        let other = others_left.then(|| channel.sender().unwrap());
        let (gate, holder) = gate();
        let (pending, rx) = poll(rx, &Waker::from(gate));
        assert!(pending.is_pending());
        let dropper = thread::spawn(move || drop(dropped));
        holder.wait_until_reached();
        let count = Arc::new(Count::default());
        let (polled, rx) = poll(rx, &Waker::from(count.clone()));
        // BRANCH: a sender is left, so its send, or its drop, wakes the new task
        if let Some(mut other) = other {
            assert!(polled.is_pending());
            other.try_send(5).unwrap();
            assert_eq!(count.get(), 1);
            let (ready, rx) = poll(rx, &Waker::from(count.clone()));
            assert_eq!(ready, Poll::Ready(Ok(5)));
            let (pending, rx) = poll(rx, &Waker::from(count.clone()));
            assert!(pending.is_pending());
            drop(other);
            assert_eq!(count.get(), 2);
            assert_eq!(poll(rx, Waker::noop()).0, Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)));
        } else {
            assert_eq!(polled, Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)));
        }
        holder.open();
        dropper.join().unwrap();
    }
}

/// A sender that is dropped while the receiver sleeps wakes it, also when other senders are left, so the next poll frees
/// its thread channel. Only the task of the last poll is woken. With the hook, and, while another sender is inside
/// `unpark`, with a task cell.
#[test]
fn a_sender_that_is_not_the_last_wakes_the_receiver_when_dropped_and_is_freed_by_the_next_poll() {
    for held in [false, true] {
        let memory = Counted::default();
        let channel = GkTreiberChannel::<u32, GkTaskWaker, _>::with_memory(small(), memory.clone()).unwrap();
        let mut rx = channel.receiver().unwrap();
        let (mut busy, mut stays) = (Some(channel.sender().unwrap()), channel.sender().unwrap());
        let base = memory.live.load(Ordering::SeqCst);
        let leaves = [channel.sender().unwrap(), channel.sender().unwrap()];
        let one = (memory.live.load(Ordering::SeqCst) - base) / 2;
        // BRANCH: one sender stays inside `unpark` until the end
        let (gate, holder) = gate();
        let stuck = busy.take_if(|_| held).map(|mut busy| {
            assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(gate))).is_pending());
            let stuck = thread::spawn(move || busy.try_send(1).unwrap());
            holder.wait_until_reached();
            stuck
        });
        let mut leaves = Vec::from(leaves);
        let rx = within("poll_recv waited for another thread", move || {
            // BRANCH: the value of the sender that is stuck
            if held {
                assert_eq!(rx.poll_recv(&mut Context::from_waker(Waker::noop())), Poll::Ready(Ok(1)));
            }
            while let Some(sender) = leaves.pop() {
                let (old, new) = (Arc::new(Count::default()), Arc::new(Count::default()));
                for task in [&old, &new] {
                    assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(task.clone()))).is_pending());
                }
                drop(sender);
                assert_eq!((old.get(), new.get()), (0, 1), "only the task of the last poll is woken");
                assert!(rx.poll_recv(&mut Context::from_waker(Waker::noop())).is_pending());
                assert_eq!(memory.live.load(Ordering::SeqCst), base + leaves.len() as isize * one, "the thread channel is freed");
            }
            // The order of one sender's values holds.
            for value in 2..5 {
                stays.try_send(value).unwrap();
            }
            for value in 2..5 {
                assert_eq!(rx.poll_recv(&mut Context::from_waker(Waker::noop())), Poll::Ready(Ok(value)));
            }
            rx
        });
        holder.open();
        if let Some(stuck) = stuck {
            stuck.join().unwrap();
        }
        drop((rx, busy));
    }
}

/// The receiver may be dropped while senders are inside wake-ups, and it forgets a task that still waits.
#[test]
fn the_receiver_can_be_dropped_while_senders_are_inside_wake() {
    for pending_again in [false, true] {
        let channel = GkTreiberChannel::<u32, GkTaskWaker>::with_config(small()).unwrap();
        let mut rx = channel.receiver().unwrap();
        let mut idle = channel.sender().unwrap();
        let mut held = Vec::new();
        for value in 0..2 {
            let (gate, holder) = gate();
            let pending;
            (pending, rx) = poll(rx, &Waker::from(gate));
            assert!(pending.is_pending());
            let sender = send_on_thread(channel.sender().unwrap(), value);
            holder.wait_until_reached();
            held.push((holder, sender));
            let ready;
            (ready, rx) = poll(rx, Waker::noop());
            assert_eq!(ready, Poll::Ready(Ok(value)));
        }
        let waiting = Arc::new(Count::default());
        // BRANCH: with a third task still registered, or with none
        if pending_again {
            let pending;
            (pending, rx) = poll(rx, &Waker::from(waiting.clone()));
            assert!(pending.is_pending());
        }
        within("the receiver's drop waited for another thread", move || drop(rx));
        assert_eq!((waiting.get(), Arc::strong_count(&waiting)), (0, 1));
        assert_eq!(idle.try_send(8), Err(GkTrySendError::Closed(8)));
        drop((idle, channel));
        for (holder, sender) in held {
            holder.open();
            let mut sender = sender.join().unwrap();
            assert_eq!(sender.try_send(9), Err(GkTrySendError::Closed(9)));
        }
        assert_eq!(waiting.get(), 0);
    }
}

/// An executor may poll the woken task inside `wake()`, on the sender's thread.
#[test]
fn a_wake_may_poll_the_receiver_itself() {
    struct Inline {
        rx: Mutex<Option<AsyncReceiver>>,
        got: Mutex<Vec<u32>>,
    }
    impl Wake for Inline {
        fn wake(self: Arc<Self>) {
            let waker = Waker::from(self.clone());
            let mut rx = self.rx.lock().unwrap();
            while let Poll::Ready(Ok(value)) = rx.as_mut().unwrap().poll_recv(&mut Context::from_waker(&waker)) {
                self.got.lock().unwrap().push(value);
            }
        }
    }
    within("a wake that polls the receiver", || {
        let channel = GkTreiberChannel::<u32, GkTaskWaker>::with_config(small()).unwrap();
        let mut tx = channel.sender().unwrap();
        let task = Arc::new(Inline { rx: Mutex::new(Some(channel.receiver().unwrap())), got: Mutex::new(Vec::new()) });
        Waker::from(task.clone()).wake();
        for value in 0..5 {
            tx.try_send(value).unwrap();
            assert_eq!(task.got.lock().unwrap().len() as u32, value + 1);
        }
        assert_eq!(*task.got.lock().unwrap(), [0, 1, 2, 3, 4]);
        // The task holds the receiver, and the receiver the task: break the cycle.
        let rx = task.rx.lock().unwrap().take();
        drop(rx);
    });
}

/// Registering while a wake-up is held allocates nothing, and neither does a wake-up; every block is given back.
#[test]
fn registering_and_waking_allocate_nothing() {
    let memory = Counted::default();
    let channel = GkTreiberChannel::<u32, GkTaskWaker, _>::with_memory(small(), memory.clone()).unwrap();
    let mut rx = channel.receiver().unwrap();
    let (mut tx, mut quick) = (channel.sender().unwrap(), channel.sender().unwrap());
    let calls = memory.calls.load(Ordering::SeqCst);
    let (gate, holder) = gate();
    assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(gate))).is_pending());
    let sender = thread::spawn(move || {
        tx.try_send(1).unwrap();
        tx
    });
    holder.wait_until_reached();
    let mut rx = within("poll_recv waited for another thread", move || {
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Ok(1)));
        for value in 0..5 {
            assert!(rx.poll_recv(&mut cx).is_pending());
            quick.try_send(value).unwrap();
            assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Ok(value)));
        }
        assert!(rx.poll_recv(&mut cx).is_pending());
        rx
    });
    holder.open();
    let tx = sender.join().unwrap();
    assert!(rx.poll_recv(&mut Context::from_waker(Waker::noop())).is_pending());
    assert_eq!(memory.calls.load(Ordering::SeqCst), calls);
    drop((channel, tx, rx));
    assert_eq!(memory.live.load(Ordering::SeqCst), 0);
}

/// Creating a sender or the receiver fails cleanly wherever the memory runs out: nothing stays allocated, the waker is
/// dropped, and a later try works.
#[test]
fn running_out_of_memory_at_any_allocation_leaves_nothing_behind() {
    let memory = Counted::default();
    let config = small().with_single_producer(true);
    let channel = GkTreiberChannel::<u32, TokenWaker, _>::with_memory(config, memory.clone()).unwrap();
    let idle = memory.live.load(Ordering::SeqCst);
    let token = Arc::new(());
    let mut failures = 0;
    // BRANCH: the receiver: fail its first allocation, then its second, and so on until none fails
    let mut rx = loop {
        memory.budget.store(failures, Ordering::SeqCst);
        match channel.receiver_with_waker(TokenWaker(token.clone())) {
            Ok(rx) => break rx,
            Err(error) => assert_eq!(error, GkTreiberChannelError::OUT_OF_MEMORY),
        }
        assert_eq!((memory.live.load(Ordering::SeqCst), Arc::strong_count(&token)), (idle, 1));
        failures += 1;
    };
    assert!(failures >= 1);
    let idle = memory.live.load(Ordering::SeqCst);
    failures = 0;
    // BRANCH: the same for the sender
    let mut tx = loop {
        memory.budget.store(failures, Ordering::SeqCst);
        match channel.sender() {
            Ok(tx) => break tx,
            Err(error) => assert_eq!(error, GkTreiberChannelError::OUT_OF_MEMORY),
        }
        assert_eq!(memory.live.load(Ordering::SeqCst), idle);
        failures += 1;
    };
    assert!(failures >= 2);
    tx.try_send(1).unwrap();
    assert_eq!(rx.try_recv(), Some(1));
    drop((channel, tx, rx));
    assert_eq!((memory.live.load(Ordering::SeqCst), Arc::strong_count(&token)), (0, 1));
}

/// A waker that does nothing and shows whether it was dropped.
struct TokenWaker(Arc<()>);

impl GkWaker for TokenWaker {
    fn prepare(&mut self) {}

    fn park(&self, _timeout: Option<Duration>) {
        assert!(Arc::strong_count(&self.0) > 0);
    }

    fn unpark(&self) {}
}

// ==== A wake-up that panics ====

/// Each wake-up of a panicking task costs that wake-up only. Through a send and through a sender's drop; with the hook
/// free and with the hook held by another sender.
#[test]
fn the_async_receiver_recovers_from_wakes_that_panic() {
    for hook_held in [false, true] {
        let channel = GkTreiberChannel::<u32, GkTaskWaker>::with_config(small()).unwrap();
        let mut rx = channel.receiver().unwrap();
        let mut quick = channel.sender().unwrap();
        let mut held = None;
        // BRANCH: keep one sender inside the hook's `unpark` for the whole test
        if hook_held {
            let (gate, holder) = gate();
            let pending;
            (pending, rx) = poll(rx, &Waker::from(gate));
            assert!(pending.is_pending());
            let sender = send_on_thread(channel.sender().unwrap(), 0);
            holder.wait_until_reached();
            let ready;
            (ready, rx) = poll(rx, Waker::noop());
            assert_eq!(ready, Poll::Ready(Ok(0)));
            held = Some((holder, sender));
        }
        for by_drop in [false, true, false, true] {
            let mut tx = channel.sender().unwrap();
            let task = Arc::new(PanicWake);
            let pending;
            (pending, rx) = poll(rx, &Waker::from(task.clone()));
            assert!(pending.is_pending());
            // BRANCH: a dropping sender wakes the receiver too
            if by_drop {
                assert!(unwinds(move || drop(tx)));
            } else {
                assert!(unwinds(|| tx.try_send(7).unwrap()));
                // The wake-up failed, the send did not.
                let ready;
                (ready, rx) = poll(rx, Waker::noop());
                assert_eq!(ready, Poll::Ready(Ok(7)));
                drop(tx);
            }
            // An empty poll returns, and the next send wakes.
            let count = Arc::new(Count::default());
            let pending;
            (pending, rx) = poll(rx, &Waker::from(count.clone()));
            assert!(pending.is_pending());
            assert_eq!(Arc::strong_count(&task), 1, "the panicked task is not kept");
            quick.try_send(8).unwrap();
            assert_eq!(count.get(), 1);
            let ready;
            (ready, rx) = poll(rx, Waker::noop());
            assert_eq!(ready, Poll::Ready(Ok(8)));
        }
        if let Some((holder, sender)) = held {
            holder.open();
            drop(sender.join().unwrap());
        }
        drop(quick);
        assert_eq!(poll(rx, Waker::noop()).0, Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)));
    }
}

/// The memory of a sender is given back even if the wake-up in its drop panics. With the hook, and with a task cell.
#[test]
fn a_wake_that_panics_in_a_senders_drop_leaks_nothing() {
    for held in [false, true] {
        let memory = Counted::default();
        let channel = GkTreiberChannel::<u32, GkTaskWaker, _>::with_memory(small(), memory.clone()).unwrap();
        let mut rx = channel.receiver().unwrap();
        let (mut busy, leaves, stays) = (Some(channel.sender().unwrap()), channel.sender().unwrap(), channel.sender().unwrap());
        let (gate, holder) = gate();
        let mut stuck = None;
        // BRANCH: one sender stays inside `unpark`
        if held {
            assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(gate))).is_pending());
            let mut busy = busy.take().unwrap();
            stuck = Some(thread::spawn(move || busy.try_send(1).unwrap()));
            holder.wait_until_reached();
            rx = within("poll_recv waited for another thread", move || {
                assert_eq!(rx.poll_recv(&mut Context::from_waker(Waker::noop())), Poll::Ready(Ok(1)));
                rx
            });
        }
        assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(Arc::new(PanicWake)))).is_pending());
        assert!(unwinds(move || drop(leaves)));
        holder.open();
        if let Some(stuck) = stuck {
            stuck.join().unwrap();
        }
        drop((rx, busy, stays, channel));
        assert_eq!(memory.live.load(Ordering::SeqCst), 0);
    }
}

/// A task waker that panics when it is cloned, or when its last clone is dropped.
struct Fragile {
    on_clone: AtomicBool,
    on_drop: AtomicBool,
}

impl Fragile {
    /// Panics on the clone after `new`'s, if told to.
    fn waker(on_clone: bool, on_drop: bool) -> Waker {
        const VTABLE: RawWakerVTable = RawWakerVTable::new(
            |data| {
                // Safety: `data` is a leaked `Arc<Fragile>`, alive while a waker is.
                let this = unsafe { &*data.cast::<Fragile>() };
                if this.on_clone.swap(false, Ordering::SeqCst) {
                    planned_panic();
                }
                // Safety: as above; the new waker owns the new count.
                unsafe { Arc::increment_strong_count(data.cast::<Fragile>()) };
                RawWaker::new(data, &VTABLE)
            },
            // Safety: waking by value gives up the waker's count.
            |data| drop(unsafe { Arc::from_raw(data.cast::<Fragile>()) }),
            |_| {},
            |data| {
                // Safety: dropping gives up the waker's count.
                let this = unsafe { Arc::from_raw(data.cast::<Fragile>()) };
                if this.on_drop.swap(false, Ordering::SeqCst) {
                    drop(this);
                    planned_panic();
                }
            },
        );
        let this = Arc::new(Fragile { on_clone: AtomicBool::new(on_clone), on_drop: AtomicBool::new(on_drop) });
        // Safety: the functions above keep the contract of `RawWaker`.
        unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(this).cast(), &VTABLE)) }
    }
}

/// With the hook held, so that tasks sleep in cells: a task that is woken is not kept; a waker whose clone panics leaves
/// the receiver usable; and one whose drop panics, when the receiver's drop takes it back, does not stop that drop.
#[test]
fn task_cells_survive_wakers_that_panic_and_keep_no_task() {
    let memory = Counted::default();
    let channel = Scripts2::with_memory(small(), memory.clone()).unwrap();
    let mut rx = channel.receiver().unwrap();
    let (mut busy, mut tx) = (channel.sender().unwrap(), channel.sender().unwrap());
    let drops = Arc::new(AtomicUsize::new(0));
    let value = {
        let drops = drops.clone();
        move || Scripted { drops: drops.clone(), on_drop: None }
    };
    let (gate, holder) = gate();
    assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(gate))).is_pending());
    let first = value();
    let stuck = thread::spawn(move || assert!(busy.try_send(first).is_ok()));
    holder.wait_until_reached();
    within("poll_recv waited for another thread", move || {
        let noop = &mut Context::from_waker(Waker::noop());
        assert!(matches!(rx.poll_recv(noop), Poll::Ready(Ok(_))));

        let task = Arc::new(Count::default());
        assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(task.clone()))).is_pending());
        assert!(tx.try_send(value()).is_ok());
        assert_eq!((task.get(), Arc::strong_count(&task)), (1, 1), "a woken task is not kept");
        assert!(matches!(rx.poll_recv(noop), Poll::Ready(Ok(_))));

        let fragile = Fragile::waker(true, false);
        assert!(unwinds(|| drop(rx.poll_recv(&mut Context::from_waker(&fragile)))));
        assert!(rx.poll_recv(noop).is_pending());
        assert!(tx.try_send(value()).is_ok());
        assert!(matches!(rx.poll_recv(noop), Poll::Ready(Ok(_))));
        assert_eq!(drops.load(Ordering::SeqCst), 3);

        // The receiver's drop takes the last task back, and dropping that panics. It still closes the channel and
        // frees everything (checked below).
        let task = Arc::new(Count::default());
        assert!(rx.poll_recv(&mut Context::from_waker(&Waker::from(task.clone()))).is_pending());
        let fragile = Fragile::waker(false, true);
        assert!(rx.poll_recv(&mut Context::from_waker(&fragile)).is_pending());
        assert!(unwinds(move || drop(rx)));
        assert_eq!(Arc::strong_count(&task), 1);
        assert!(matches!(tx.try_send(value()), Err(GkTrySendError::Closed(_))));
    });
    holder.open();
    stuck.join().unwrap();
    drop(channel);
    assert_eq!(memory.live.load(Ordering::SeqCst), 0);
}

/// What the next call of one of [`ThreadHook`]'s methods does besides its work.
#[derive(Default)]
struct Faults {
    /// `unpark` panics, after it woke the receiver.
    unpark: AtomicBool,
    /// `park`, `prepare` and `register` panic at once.
    park: AtomicBool,
    prepare: AtomicBool,
    register: AtomicBool,
}

/// `GkThreadWaker` with faults, and an event for each park. Its `unpark` can be held at a gate, after it woke the
/// receiver.
struct ThreadHook {
    inner: GkThreadWaker,
    faults: Arc<Faults>,
    parking: mpsc::Sender<()>,
    gate: Option<Arc<Gate>>,
}

impl ThreadHook {
    fn new(gate: Option<Arc<Gate>>) -> (Self, Arc<Faults>, mpsc::Receiver<()>) {
        let (parking, parked) = mpsc::channel();
        let faults = Arc::new(Faults::default());
        (Self { inner: GkThreadWaker::default(), faults: faults.clone(), parking, gate }, faults, parked)
    }
}

impl GkWaker for ThreadHook {
    fn prepare(&mut self) {
        // BRANCH: a fault was planned
        if self.faults.prepare.swap(false, Ordering::SeqCst) {
            planned_panic();
        }
        self.inner.prepare();
    }

    fn park(&self, timeout: Option<Duration>) {
        // BRANCH: a fault was planned
        if self.faults.park.swap(false, Ordering::SeqCst) {
            planned_panic();
        }
        let _ = self.parking.send(());
        self.inner.park(timeout);
    }

    fn unpark(&self) {
        self.inner.unpark();
        if let Some(gate) = &self.gate {
            gate.pass();
        }
        // BRANCH: a fault was planned
        if self.faults.unpark.swap(false, Ordering::SeqCst) {
            planned_panic();
        }
    }
}

impl GkAsyncWaker for ThreadHook {
    fn register(&mut self, _waker: &Waker) {
        // BRANCH: a fault was planned
        if self.faults.register.swap(false, Ordering::SeqCst) {
            planned_panic();
        }
    }
}

/// After an `unpark` that panicked, `recv_timeout` times out, and `recv` parks and is woken. Through a send and through
/// a sender's drop.
#[test]
fn the_blocking_receiver_recovers_from_an_unpark_that_panics() {
    for by_drop in [false, true] {
        let channel = GkTreiberChannel::<u32, ThreadHook>::with_config(small()).unwrap();
        let (hook, faults, parked) = ThreadHook::new(None);
        let mut rx = channel.receiver_with_waker(hook).unwrap();
        let (mut tx, mut other) = (channel.sender().unwrap(), channel.sender().unwrap());
        let (results_tx, results) = mpsc::channel();
        let consumer = thread::spawn(move || {
            results_tx.send(rx.recv()).unwrap();
            results_tx.send(rx.recv_timeout(Duration::from_millis(1))).unwrap();
            results_tx.send(rx.recv()).unwrap();
            results_tx.send(rx.recv()).unwrap();
        });
        // BRANCH: the panic is in a dropping sender's wake-up, or in a send's; a job for the first `recv` either way
        parked.recv_timeout(LIMIT).unwrap();
        faults.unpark.store(true, Ordering::SeqCst);
        if by_drop {
            assert!(unwinds(move || drop(tx)));
            other.try_send(1).unwrap();
        } else {
            assert!(unwinds(|| tx.try_send(1).unwrap()));
            drop(tx);
        }
        let next = |what: &str| results.recv_timeout(LIMIT).unwrap_or_else(|_| panic!("did not return: {what}"));
        assert_eq!(next("recv"), Ok(1));
        assert_eq!(next("recv_timeout after the panic"), Err(GkTreiberChannelError::TIMEOUT));
        // Whether the receiver sleeps by now or not, the send must reach it.
        other.try_send(2).unwrap();
        assert_eq!(next("recv after the panic"), Ok(2));
        drop(other);
        assert_eq!(next("recv at the disconnect"), Err(GkTreiberChannelError::DISCONNECTED));
        consumer.join().unwrap();
    }
}

/// While an `unpark` is held, a blocking receive can't prepare its waker for the next sleep. It still delivers jobs,
/// keeps its deadline and sees the disconnect, and afterwards it parks again.
#[test]
fn the_blocking_receiver_keeps_working_while_an_unpark_is_held() {
    let channel = GkTreiberChannel::<u32, ThreadHook>::with_config(small()).unwrap();
    let (gate, holder) = gate();
    let (hook, _faults, parked) = ThreadHook::new(Some(gate));
    let mut rx = channel.receiver_with_waker(hook).unwrap();
    let mut quick = channel.sender().unwrap();
    let consumer = thread::spawn(move || (rx.recv(), rx));
    parked.recv_timeout(LIMIT).unwrap();
    let sender = send_on_thread(channel.sender().unwrap(), 1);
    holder.wait_until_reached();
    let (first, mut rx) = consumer.join().unwrap();
    assert_eq!(first, Ok(1));

    let mut rx = within("recv_timeout did not keep its deadline", move || {
        let start = Instant::now();
        assert_eq!(rx.recv_timeout(Duration::from_millis(2)), Err(GkTreiberChannelError::TIMEOUT));
        assert!(start.elapsed() >= Duration::from_millis(2));
        rx
    });
    let (results_tx, results) = mpsc::channel();
    let consumer = thread::spawn(move || {
        for _ in 0..2 {
            results_tx.send(rx.recv()).unwrap();
        }
        rx
    });
    for value in 2..4 {
        quick.try_send(value).unwrap();
        assert_eq!(results.recv_timeout(LIMIT).unwrap(), Ok(value));
    }
    rx = consumer.join().unwrap();

    while parked.try_recv().is_ok() {}
    let consumer = thread::spawn(move || (rx.recv(), rx));
    holder.open();
    let tx = sender.join().unwrap();
    // The receiver parks again; the next wake-up is held too, with the receiver awake.
    parked.recv_timeout(LIMIT).unwrap();
    let sender = send_on_thread(quick, 4);
    holder.wait_until_reached();
    let (last, mut rx) = consumer.join().unwrap();
    assert_eq!(last, Ok(4));
    // The last sender that is free goes; the held one still counts, until it finishes and goes too.
    drop(tx);
    let consumer = thread::spawn(move || rx.recv());
    holder.open();
    drop(holder);
    drop(sender.join().unwrap());
    assert_eq!(within("the disconnect", move || consumer.join().unwrap()), Err(GkTreiberChannelError::DISCONNECTED));
}

/// `prepare`, `park` and `register` may panic too: the next call works.
#[test]
fn the_receiver_recovers_from_a_hook_that_panics_on_its_own_thread() {
    let channel = GkTreiberChannel::<u32, ThreadHook>::with_config(small()).unwrap();
    let (hook, faults, parked) = ThreadHook::new(None);
    let mut rx = channel.receiver_with_waker(hook).unwrap();
    let mut tx = channel.sender().unwrap();
    for _ in 0..2 {
        for fault in [&faults.prepare, &faults.park] {
            fault.store(true, Ordering::SeqCst);
            rx = within("recv after a panic", move || {
                assert!(unwinds(|| assert!(rx.recv().is_err())));
                rx
            });
            rx = within("recv_timeout after the panic", move || {
                assert_eq!(rx.recv_timeout(Duration::from_millis(1)), Err(GkTreiberChannelError::TIMEOUT));
                rx
            });
        }
        faults.register.store(true, Ordering::SeqCst);
        assert!(unwinds(|| assert!(rx.poll_recv(&mut Context::from_waker(Waker::noop())).is_ready())));
        let pending;
        (pending, rx) = poll(rx, Waker::noop());
        assert!(pending.is_pending());
        while parked.try_recv().is_ok() {}
        let consumer = thread::spawn(move || (rx.recv(), rx));
        parked.recv_timeout(LIMIT).unwrap();
        tx.try_send(3).unwrap();
        let got;
        (got, rx) = within("recv after the panics", move || consumer.join().unwrap());
        assert_eq!(got, Ok(3));
    }
}

// ==== A send and the receiver's drop ====

/// The heap, with a count of live bytes and calls, a budget of allocations, and a gate before the next one.
#[derive(Clone)]
struct Counted {
    live: Arc<AtomicIsize>,
    calls: Arc<AtomicUsize>,
    /// Allocations left before the memory is exhausted.
    budget: Arc<AtomicIsize>,
    gate: Arc<Mutex<Option<Arc<Gate>>>>,
}

impl Default for Counted {
    fn default() -> Self {
        Self { live: Arc::default(), calls: Arc::default(), budget: Arc::new(AtomicIsize::new(isize::MAX)), gate: Arc::default() }
    }
}

// Safety: forwards to the heap.
unsafe impl GkChannelMemory for Counted {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let gate = self.gate.lock().unwrap().take();
        // BRANCH: the test wants this one held
        if let Some(gate) = gate {
            gate.pass();
        }
        // BRANCH: exhausted
        if self.budget.fetch_sub(1, Ordering::SeqCst) <= 0 {
            return None;
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.live.fetch_add(layout.size() as isize, Ordering::SeqCst);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.live.fetch_sub(layout.size() as isize, Ordering::SeqCst);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(ptr, layout) }
    }
}

/// The exact interleaving: `try_send` has checked that the channel is open, then the receiver is dropped, then the value
/// is submitted. A sender without an empty node allocates between the two, and the test holds it there.
#[test]
fn a_send_overtaken_by_the_receivers_drop_hands_the_value_back() {
    let memory = Counted::default();
    let value = Arc::new(());
    let channel = GkTreiberChannel::<Arc<()>, GkThreadWaker, _>::with_memory(small(), memory.clone()).unwrap();
    let (rx, mut tx) = (channel.receiver().unwrap(), channel.sender().unwrap());
    for _ in 0..2 {
        tx.try_send(value.clone()).unwrap();
    }
    let (gate, holder) = gate();
    *memory.gate.lock().unwrap() = Some(gate);
    let copy = value.clone();
    let sender = thread::spawn(move || (tx.try_send(copy), tx));
    holder.wait_until_reached();
    drop(rx);
    assert_eq!(Arc::strong_count(&value), 2, "the queued values are dropped with the receiver, the new one is not there yet");
    holder.open();
    let (sent, mut tx) = sender.join().unwrap();
    // The sender is alive, and both calls have finished.
    match sent {
        Ok(()) => assert_eq!(Arc::strong_count(&value), 1, "the value is stranded"),
        Err(GkTrySendError::Closed(back)) => assert!(Arc::ptr_eq(&back, &value) && Arc::strong_count(&value) == 2),
        Err(error) => panic!("{error:?}"),
    }
    assert_eq!(Arc::strong_count(&value), 1);
    // The node of the refused value is back with its sender.
    assert_eq!((tx.allocated(), tx.shrink(), tx.allocated()), (4, 2, 2));
    assert!(matches!(tx.try_send(value.clone()), Err(GkTrySendError::Closed(_))));
    drop((tx, channel));
    assert_eq!((memory.live.load(Ordering::SeqCst), Arc::strong_count(&value)), (0, 1));
}

/// The same for a new sender: it is refused, or the receiver's drop knows it. Nothing stays allocated.
#[test]
fn a_sender_overtaken_by_the_receivers_drop_is_refused() {
    let memory = Counted::default();
    let config = small().with_single_producer(true);
    let channel = GkTreiberChannel::<Arc<()>, GkThreadWaker, _>::with_memory(config, memory.clone()).unwrap();
    let rx = channel.receiver().unwrap();
    let (gate, holder) = gate();
    *memory.gate.lock().unwrap() = Some(gate);
    let creator = thread::spawn(move || (channel.sender().err(), channel));
    holder.wait_until_reached();
    drop(rx);
    holder.open();
    let (error, channel) = creator.join().unwrap();
    assert_eq!(error, Some(GkTreiberChannelError::CLOSED));
    assert_eq!(channel.sender().err(), Some(GkTreiberChannelError::CLOSED));
    drop(channel);
    assert_eq!(memory.live.load(Ordering::SeqCst), 0);
}

/// Stress: senders, some of them new, race the receiver's drop. While every sender is alive, each value that was sent
/// is gone; each refused one came back; none was dropped twice. The exact interleavings are in `tests/loom_channel.rs`.
#[test]
fn no_value_is_stranded_by_a_send_that_races_the_receivers_drop() {
    const SENDERS: usize = 2;
    const PER: usize = 3;
    const ROUNDS: usize = if cfg!(miri) { 12 } else { 20_000 };

    struct Tracked(Arc<AtomicUsize>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    within_rounds("a send that races the receiver's drop", |ended| {
        for round in 0..ROUNDS {
            let config = small().with_bounded(round % 2 == 1).with_slab_nodes(1 + round % 3);
            let channel = GkTreiberChannel::<Tracked, GkTaskWaker>::with_config(config).unwrap();
            let mut rx = channel.receiver().unwrap();
            // BRANCH: in some rounds the receiver has already seen the senders, sleeps, or holds a taken chain
            let mut seen: Vec<_> = (0..SENDERS).map(|_| (round % 4 != 0).then(|| channel.sender().unwrap())).collect();
            let (drops, mut early) = (Arc::new(AtomicUsize::new(0)), 0);
            if round % 4 == 2 {
                assert!(rx.poll_recv(&mut Context::from_waker(Waker::noop())).is_pending());
            }
            if round % 4 == 3 && seen[0].as_mut().unwrap().try_send(Tracked(drops.clone())).is_ok() {
                early = 1;
                assert_eq!(rx.try_recv().is_some() as usize, 1);
            }
            let start = Arc::new(Barrier::new(SENDERS + 1));
            let threads: Vec<_> = seen
                .into_iter()
                .map(|sender| {
                    let (channel, start, drops) = (channel.clone(), start.clone(), drops.clone());
                    thread::spawn(move || {
                        start.wait();
                        let (mut sent, mut refused) = (0, Vec::new());
                        let Some(mut sender) = sender.or_else(|| channel.sender().ok()) else {
                            return (sent, refused, None);
                        };
                        for _ in 0..PER {
                            match sender.try_send(Tracked(drops.clone())) {
                                Ok(()) => sent += 1,
                                Err(GkTrySendError::Closed(back) | GkTrySendError::Full(back)) => refused.push(back),
                            }
                        }
                        (sent, refused, Some(sender))
                    })
                })
                .collect();
            start.wait();
            // Moves the drop across the sends.
            (0..round % 97).for_each(|_| std::hint::spin_loop());
            drop(rx);
            let ends: Vec<_> = threads.into_iter().map(|thread| thread.join().unwrap()).collect();
            let sent = early + ends.iter().map(|(sent, ..)| sent).sum::<usize>();
            assert_eq!(drops.load(Ordering::SeqCst), sent, "round {round}: every sent value, and only those");
            let refused: usize = ends.iter().map(|(_, refused, _)| refused.len()).sum();
            drop(ends);
            assert_eq!(drops.load(Ordering::SeqCst), sent + refused, "round {round}: nothing is dropped twice");
            ended.fetch_add(1, Ordering::Relaxed);
        }
    });
}

/// A value whose drop does what the test tells it to.
struct Scripted {
    drops: Arc<AtomicUsize>,
    on_drop: Option<OnDrop>,
}

gk_dispatch! {
    /// What a `Scripted` value does when it is dropped.
    enum OnDrop {
        fn run(self);
        /// Unwinds with `planned_panic`.
        Panic => planned_panic(),
        /// Reports the thread it is dropped on.
        Report { to: mpsc::Sender<thread::ThreadId> } => to.send(thread::current().id()).unwrap(),
        /// Tries to send through `sender` and to create a sender, and counts the refusals.
        UseChannel { sender: Weak<Mutex<Option<ScriptSender>>>, drops: Arc<AtomicUsize>, refused: Arc<AtomicUsize>, channel: Scripts } => {
            let sender = sender.upgrade().unwrap();
            let mut sender = sender.lock().unwrap();
            let back = sender.as_mut().unwrap().try_send(Scripted { drops, on_drop: None });
            assert!(matches!(back, Err(GkTrySendError::Closed(_))));
            assert_eq!(channel.sender().err(), Some(GkTreiberChannelError::CLOSED));
            refused.fetch_add(1, Ordering::SeqCst);
        },
        /// Drops the sender this value was sent through.
        DropSender { own: Arc<Mutex<Option<ScriptSender>>> } => drop(own.lock().unwrap().take()),
    }
}

impl Drop for Scripted {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        if let Some(on_drop) = self.on_drop.take() {
            on_drop.run();
        }
    }
}

type ScriptSender = GkSender<Scripted, GkThreadWaker, Counted>;
type Scripts = GkTreiberChannel<Scripted, GkThreadWaker, Counted>;
type Scripts2 = GkTreiberChannel<Scripted, GkTaskWaker, Counted>;

/// Values whose drop panics, in a chain already taken and in an outbox: each panic leaks the rest of its own chain, as
/// before 0.17.1. The other senders' values are all dropped, on this thread and before the receiver's drop ends, every
/// outbox is closed, and the first panic leaves the receiver's drop. The senders can still be used and dropped.
#[test]
#[cfg_attr(miri, ignore = "leaks on purpose; Miri's leak check is on")]
fn a_value_whose_drop_panics_strands_only_its_own_chain() {
    let channel = Scripts::with_memory(small(), Counted::default()).unwrap();
    let mut rx = channel.receiver().unwrap();
    let mut senders = [channel.sender().unwrap(), channel.sender().unwrap(), channel.sender().unwrap()];
    let gone = channel.sender().unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let value = |panics: bool| Scripted { drops: drops.clone(), on_drop: panics.then_some(OnDrop::Panic) };
    // The chain that is taken: one value is received, one panics, one is leaked.
    for panics in [false, true, false] {
        assert!(senders[0].try_send(value(panics)).is_ok());
    }
    drop(rx.try_recv().expect("the first of a chain of three"));
    // The outboxes. Chains are dropped newest first, so the second sender's older value is leaked.
    for (sender, panics) in [(0, false), (1, false), (1, true), (2, false), (2, false)] {
        assert!(senders[sender].try_send(value(panics)).is_ok());
    }
    let mut gone = gone;
    assert!(gone.try_send(value(false)).is_ok());
    drop(gone);
    assert!(unwinds(move || drop(rx)));
    // Received 1, taken 1, outboxes 1 + 1 + 2, and 1 of the sender that was gone.
    assert_eq!(drops.load(Ordering::SeqCst), 7);
    for sender in &mut senders {
        assert!(matches!(sender.try_send(value(false)), Err(GkTrySendError::Closed(_))));
    }
    assert_eq!(drops.load(Ordering::SeqCst), 10);
    assert_eq!(channel.sender().err(), Some(GkTreiberChannelError::CLOSED));
    drop((senders, channel));
    assert_eq!(drops.load(Ordering::SeqCst), 10);
}

/// The values that a receiver's drop drops are dropped on its thread, also while their sender lives, and one that
/// raced a sender's drop.
#[test]
fn values_are_dropped_on_the_thread_that_drops_the_receiver() {
    let channel = Scripts::with_memory(small(), Counted::default()).unwrap();
    let rx = channel.receiver().unwrap();
    let mut tx = channel.sender().unwrap();
    let (report, dropped_on) = mpsc::channel();
    let on_drop = Some(OnDrop::Report { to: report });
    assert!(tx.try_send(Scripted { drops: Arc::default(), on_drop }).is_ok());
    let dropper = thread::spawn(move || drop(rx));
    let id = dropper.thread().id();
    dropper.join().unwrap();
    assert_eq!(dropped_on.try_recv(), Ok(id));
    drop(tx);
}

/// A value's drop may use the channel: during the receiver's drop it can neither send nor create a sender, and it may
/// drop a sender, its own included.
#[test]
fn a_values_drop_may_use_the_channel() {
    let memory = Counted::default();
    let channel = Scripts::with_memory(small(), memory.clone()).unwrap();
    let rx = channel.receiver().unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let refused = Arc::new(AtomicUsize::new(0));
    let (first, mut second) = (channel.sender().unwrap(), channel.sender().unwrap());
    let first = Arc::new(Mutex::new(Some(first)));
    let send = |sender: &Weak<Mutex<Option<ScriptSender>>>| {
        let on_drop =
            OnDrop::UseChannel { sender: sender.clone(), drops: drops.clone(), refused: refused.clone(), channel: channel.clone() };
        Scripted { drops: drops.clone(), on_drop: Some(on_drop) }
    };
    let (from_first, from_second) = (send(&Arc::downgrade(&first)), send(&Arc::downgrade(&first)));
    assert!(first.lock().unwrap().as_mut().unwrap().try_send(from_first).is_ok());
    assert!(second.try_send(from_second).is_ok());
    // The value that owns `second` is in `second`'s own outbox, with one value before it and one after it.
    let carrier = Arc::new(Mutex::new(Some(second)));
    let own = carrier.clone();
    let owner = Scripted { drops: drops.clone(), on_drop: Some(OnDrop::DropSender { own }) };
    {
        let mut second = carrier.lock().unwrap();
        assert!(second.as_mut().unwrap().try_send(owner).is_ok());
        assert!(second.as_mut().unwrap().try_send(Scripted { drops: drops.clone(), on_drop: None }).is_ok());
    }
    drop(carrier);
    drop(rx);
    assert_eq!(refused.load(Ordering::SeqCst), 2);
    // Four queued values and the two that were refused.
    assert_eq!(drops.load(Ordering::SeqCst), 6);
    drop((first, channel));
    assert_eq!((drops.load(Ordering::SeqCst), memory.live.load(Ordering::SeqCst)), (6, 0));
}

/// Without a receiver, the last handle drops the queued values.
#[test]
fn values_are_dropped_with_a_channel_whose_receiver_was_never_taken() {
    let memory = Counted::default();
    let channel = Scripts::with_memory(small(), memory.clone()).unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    for _ in 0..2 {
        let mut sender = channel.sender().unwrap();
        for _ in 0..3 {
            assert!(sender.try_send(Scripted { drops: drops.clone(), on_drop: None }).is_ok());
        }
    }
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(channel);
    assert_eq!((drops.load(Ordering::SeqCst), memory.live.load(Ordering::SeqCst)), (6, 0));
}
