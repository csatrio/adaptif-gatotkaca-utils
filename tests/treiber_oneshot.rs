//! The oneshot's node and its two ends: `gk_oneshot`, `gk_oneshot_with` and `GkTreiberPool::oneshot`, sending,
//! receiving (blocking, with a timeout, without waiting, as a `Future`), dropping either end, the payload, calls carried
//! through `GkTreiberChannel` and `GkTreiberMpmc`, panicking user code, and who sends the node home.
//!
//! Nodes come from the heap (`gk_oneshot`) unless a test says pooled, so Miri reports a touch of a node after the end
//! that recycled it.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GkChannelMemory, GkHeapMemory, GkOneshotNode, GkOneshotPool, GkOneshotReceiver, GkOneshotSender, GkParkingStack, GkTaskThreadWaiter,
    GkThreadWaiter, GkThreadWakeHandle, GkTreiberChannel, GkTreiberChannelError, GkTreiberMpmc, GkTreiberMpmcConfig, GkTreiberPoolConfig,
    GkWaiter, GkWakeHandle, gk_dispatch, gk_oneshot, gk_oneshot_with,
};

use std::{
    alloc::Layout,
    cell::RefCell,
    collections::VecDeque,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    ptr::NonNull,
    rc::Rc,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicIsize, AtomicU8, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

// ==== Helpers ====

/// Runs `f` on its own thread and panics with `HANG` if it is not done within `seconds` (a longer limit under Miri),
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

/// The tests that run long under Miri take turns: Miri's clock counts the steps of every thread in the process, so two
/// of them side by side would each be charged for the other's work against the limit of [`within`].
fn one_long_test_at_a_time() -> MutexGuard<'static, ()> {
    static LONG: Mutex<()> = Mutex::new(());
    LONG.lock().unwrap_or_else(PoisonError::into_inner)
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

/// A value or a payload that counts its drops.
#[derive(Debug)]
struct Tracked(Arc<AtomicUsize>);

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn count(drops: &AtomicUsize) -> usize {
    drops.load(Ordering::SeqCst)
}

/// The heap, counting the blocks out.
#[derive(Clone, Default)]
struct Counting(Arc<AtomicIsize>);

impl Counting {
    fn blocks(&self) -> isize {
        self.0.load(Ordering::SeqCst)
    }
}

// Safety: the heap memory does the allocating.
unsafe impl GkChannelMemory for Counting {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, block: NonNull<u8>, layout: Layout) {
        self.0.fetch_sub(1, Ordering::SeqCst);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(block, layout) }
    }
}

fn pool_config(slab_nodes: usize, grow_nodes: usize, bounded: bool) -> GkTreiberPoolConfig {
    GkTreiberPoolConfig::DEFAULT.with_slab_nodes(slab_nodes).with_grow_nodes(grow_nodes).with_bounded(bounded)
}

/// A waiter that must never be asked for anything: the value is there, or the call never comes.
struct Never;

impl GkWaiter for Never {
    type Handle = GkThreadWakeHandle;

    fn handle(&mut self) -> GkThreadWakeHandle {
        panic!("handle() called, but the receive needed no handle")
    }

    fn wait(&mut self, _timeout: Option<Duration>) {
        panic!("wait() called, but the receive needed no sleep")
    }
}

/// A thread's waiter that says when it is about to sleep: once it is in `wait`, its handle is registered.
struct Flagged {
    asleep: Arc<AtomicBool>,
}

impl GkWaiter for Flagged {
    type Handle = GkThreadWakeHandle;

    fn handle(&mut self) -> GkThreadWakeHandle {
        GkThreadWaiter.handle()
    }

    fn wait(&mut self, timeout: Option<Duration>) {
        self.asleep.store(true, Ordering::SeqCst);
        GkThreadWaiter.wait(timeout);
    }
}

/// Waits (yielding) until `flag` is set.
fn until(flag: &AtomicBool) {
    while !flag.load(Ordering::SeqCst) {
        thread::yield_now();
    }
}

/// A task's waker that records that it was woken.
#[derive(Default)]
struct Flag(AtomicBool);

impl Flag {
    fn woken(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Polls `rx` once with `waker`.
fn poll<T, P>(rx: &mut GkOneshotReceiver<T, Waker, P>, waker: &Waker) -> Poll<Result<T, GkTreiberChannelError>> {
    Pin::new(rx).poll(&mut Context::from_waker(waker))
}

/// A call through the job queue: a request, and the reply its worker sends.
type Job = GkOneshotNode<u64, GkThreadWakeHandle, u64>;

/// Worker side of a call: the reply is the request plus one.
fn answer(call: GkOneshotSender<u64, GkThreadWakeHandle, u64>) -> Result<(), u64> {
    let request = *call.payload();
    call.send(request + 1)
}

// ==== Sending and receiving ====

/// S then RV: the value is there before the receive, which neither asks for a handle nor sleeps.
#[test]
fn a_value_sent_first_is_received_without_sleeping() {
    let (tx, rx) = gk_oneshot::<String, GkThreadWakeHandle>();
    assert_eq!(tx.send("reply".to_string()), Ok(()));
    assert_eq!(rx.recv(&mut Never).unwrap(), "reply");
}

/// RV then S across two threads: the receiver is seen asleep before the send, and the send wakes it.
#[test]
fn a_receiver_that_sleeps_is_woken_by_the_send() {
    within(10, || {
        let (tx, rx) = gk_oneshot::<String, GkThreadWakeHandle>();
        let asleep = Arc::new(AtomicBool::new(false));
        let receiver = thread::spawn({
            let asleep = asleep.clone();
            move || rx.recv(&mut Flagged { asleep })
        });
        until(&asleep);
        assert_eq!(tx.send("reply".to_string()), Ok(()));
        assert_eq!(receiver.join().unwrap().unwrap(), "reply");
    });
}

/// SD before the receive and during it: `DISCONNECTED` both times.
#[test]
fn a_dropped_sender_disconnects_the_receiver() {
    within(10, || {
        let (tx, rx) = gk_oneshot::<String, GkThreadWakeHandle>();
        drop(tx);
        assert_eq!(rx.recv(&mut Never), Err(GkTreiberChannelError::DISCONNECTED));

        let (tx, rx) = gk_oneshot::<String, GkThreadWakeHandle>();
        let asleep = Arc::new(AtomicBool::new(false));
        let receiver = thread::spawn({
            let asleep = asleep.clone();
            move || rx.recv(&mut Flagged { asleep })
        });
        until(&asleep);
        drop(tx);
        assert_eq!(receiver.join().unwrap(), Err(GkTreiberChannelError::DISCONNECTED));
    });
}

/// SD, then `try_recv` and a poll: each gives `DISCONNECTED`, sends the node home at once (a bounded pool of one
/// hands it out again while the receiver still exists), and leaves the receiver spent.
#[test]
fn a_dropped_sender_disconnects_try_recv_and_the_future() {
    let memory = Counting::default();
    let mut pool = GkOneshotPool::<String, GkThreadWakeHandle, (), Counting>::with_memory(pool_config(1, 1, true), memory.clone()).unwrap();
    let Ok((tx, mut rx)) = pool.oneshot(()) else { panic!("an empty bounded pool of one had no node") };
    drop(tx);
    assert_eq!(rx.try_recv(), Err(GkTreiberChannelError::DISCONNECTED));
    assert!(pool.oneshot(()).is_ok(), "try_recv's DISCONNECTED did not send the node home");
    assert_eq!(rx.try_recv(), Err(GkTreiberChannelError::DISCONNECTED), "spent");
    drop((rx, pool));
    assert_eq!(memory.blocks(), 0);

    let memory = Counting::default();
    let mut pool = GkOneshotPool::<String, Waker, (), Counting>::with_memory(pool_config(1, 1, true), memory.clone()).unwrap();
    let Ok((tx, mut rx)) = pool.oneshot(()) else { panic!("an empty bounded pool of one had no node") };
    let waker = Waker::from(Arc::new(Flag::default()));
    assert!(poll(&mut rx, &waker).is_pending());
    drop(tx);
    assert_eq!(poll(&mut rx, &waker), Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)));
    assert!(pool.oneshot(()).is_ok(), "the future's DISCONNECTED did not send the node home");
    assert_eq!(poll(&mut rx, &waker), Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)), "spent");
    drop((rx, pool));
    assert_eq!(memory.blocks(), 0);
}

/// RD then S: `is_closed` turns true, and the send hands the value back (the sender recycles the node).
#[test]
fn a_send_to_a_dropped_receiver_hands_the_value_back() {
    let (tx, rx) = gk_oneshot::<String, GkThreadWakeHandle>();
    assert!(!tx.is_closed());
    drop(rx);
    assert!(tx.is_closed());
    assert_eq!(tx.send("reply".to_string()), Err("reply".to_string()));
}

/// `recv_timeout` gives `TIMEOUT` and keeps the receiver; the value sent afterwards is taken by `try_recv`.
#[test]
fn a_receive_that_times_out_can_receive_later() {
    within(10, || {
        let (tx, mut rx) = gk_oneshot::<String, GkThreadWakeHandle>();
        assert_eq!(rx.recv_timeout(&mut GkThreadWaiter, Duration::from_millis(1)), Err(GkTreiberChannelError::TIMEOUT));
        assert_eq!(rx.try_recv(), Ok(None));
        assert_eq!(tx.send("reply".to_string()), Ok(()));
        assert_eq!(rx.try_recv(), Ok(Some("reply".to_string())));
    });
}

/// After `try_recv` returned the value the receiver is spent: `try_recv` and `recv_timeout` give `DISCONNECTED`, and
/// its drop touches nothing (the node is freed once).
#[test]
fn a_spent_receiver_is_disconnected() {
    let (tx, mut rx) = gk_oneshot::<String, GkThreadWakeHandle>();
    assert_eq!(tx.send("reply".to_string()), Ok(()));
    assert_eq!(rx.try_recv(), Ok(Some("reply".to_string())));
    assert_eq!(rx.try_recv(), Err(GkTreiberChannelError::DISCONNECTED));
    assert_eq!(rx.recv_timeout(&mut Never, Duration::from_secs(1)), Err(GkTreiberChannelError::DISCONNECTED));
    drop(rx);
}

/// The payload is the sender's: it reads it and may change it before it answers.
#[test]
fn the_payload_reaches_the_sender_and_can_be_changed() {
    let (mut tx, rx) = gk_oneshot_with::<usize, GkThreadWakeHandle, String>("request".to_string());
    assert_eq!(tx.payload(), "request");
    tx.payload_mut().push_str(" seen");
    assert_eq!(tx.payload(), "request seen");
    let length = tx.payload().len();
    assert_eq!(tx.send(length), Ok(()));
    assert_eq!(rx.recv(&mut Never), Ok(12));
}

// ==== Futures and other waiters ====

/// `K = Waker`, polled by hand: `Pending`, then the send wakes the task, and the next poll is `Ready(Ok)`.
#[test]
fn the_future_resolves_when_the_value_is_sent() {
    let (tx, mut rx) = gk_oneshot::<String, Waker>();
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    assert!(poll(&mut rx, &waker).is_pending());
    assert!(!flag.woken());
    assert_eq!(tx.send("reply".to_string()), Ok(()));
    assert!(flag.woken());
    assert_eq!(poll(&mut rx, &waker), Poll::Ready(Ok("reply".to_string())));
    assert_eq!(poll(&mut rx, &waker), Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED)), "spent");
}

/// The receiver awaited on tokio while a thread sends.
#[test]
#[cfg_attr(miri, ignore = "tokio's runtime")]
fn the_future_works_on_a_runtime() {
    within(10, || {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).build().unwrap();
        let (tx, rx) = gk_oneshot::<String, Waker>();
        let task = runtime.spawn(rx);
        let sender = thread::spawn(move || {
            thread::sleep(Duration::from_millis(5)); // let the task register first (either order is correct)
            tx.send("reply".to_string())
        });
        assert_eq!(runtime.block_on(task).unwrap(), Ok("reply".to_string()));
        assert_eq!(sender.join().unwrap(), Ok(()));
    });
}

/// RD after a poll: the registered waker is dropped with the receiver, unwoken, and a later send gets its value back.
#[test]
fn a_future_dropped_while_pending_gives_up() {
    let (tx, mut rx) = gk_oneshot::<String, Waker>();
    let flag = Arc::new(Flag::default());
    assert!(poll(&mut rx, &Waker::from(flag.clone())).is_pending());
    assert_eq!(Arc::strong_count(&flag), 2, "the slot holds the task's waker");
    drop(rx);
    assert_eq!(Arc::strong_count(&flag), 1, "the waker was dropped with the receiver");
    assert!(!flag.woken());
    assert!(tx.is_closed());
    assert_eq!(tx.send("reply".to_string()), Err("reply".to_string()));
}

/// `GkTaskThreadWaiter` waits on a `Waker` oneshot, sent from another thread.
#[test]
fn a_thread_waits_with_a_task_handle() {
    within(10, || {
        let (tx, rx) = gk_oneshot::<String, Waker>();
        let sender = thread::spawn(move || tx.send("reply".to_string()));
        assert_eq!(rx.recv(&mut GkTaskThreadWaiter::new()).unwrap(), "reply");
        assert_eq!(sender.join().unwrap(), Ok(()));
    });
}

/// One OS thread whose waiter runs other jobs until its handle set a flag; one of those jobs is the sender's. A
/// `thread::park` here would hang.
#[test]
fn a_waiter_that_runs_other_work_receives_on_one_thread() {
    type Ran = Rc<RefCell<Vec<&'static str>>>;
    type Jobs = Rc<RefCell<VecDeque<Job>>>;

    gk_dispatch! {
        /// The run loop's jobs: other work, the sender's job, and one that must never run.
        enum Job {
            fn run(self);
            Record { ran: Ran, name: &'static str } => ran.borrow_mut().push(name),
            Send { ran: Ran, tx: GkOneshotSender<String, Woken> } => {
                ran.borrow_mut().push("send");
                assert_eq!(tx.send("reply".to_string()), Ok(()));
            },
            Fail => panic!("a job after the send ran"),
        }
    }

    struct Woken(Arc<AtomicBool>);

    impl GkWakeHandle for Woken {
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
        type Handle = Woken;

        fn handle(&mut self) -> Woken {
            self.woken.store(false, Ordering::SeqCst);
            Woken(self.woken.clone())
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            while !self.woken.load(Ordering::SeqCst) {
                let job = self.jobs.borrow_mut().pop_front().expect("no job left to run, and nothing woke the loop");
                job.run();
            }
        }
    }

    within(10, || {
        let (tx, rx) = gk_oneshot::<String, Woken>();
        let jobs: Jobs = Rc::default();
        let ran: Ran = Rc::default();
        for name in ["a", "b"] {
            jobs.borrow_mut().push_back(Job::Record { ran: ran.clone(), name });
        }
        jobs.borrow_mut().push_back(Job::Send { ran: ran.clone(), tx });
        jobs.borrow_mut().push_back(Job::Fail);
        let mut waiter = RunLoop { jobs: jobs.clone(), woken: Arc::new(AtomicBool::new(false)) };
        assert_eq!(rx.recv(&mut waiter).unwrap(), "reply");
        assert_eq!(*ran.borrow(), ["a", "b", "send"]);
        assert_eq!(jobs.borrow().len(), 1, "the loop stopped when it was woken");
        jobs.borrow_mut().clear();
    });
}

// ==== Every ending ====

/// The ends of a pooled call whose value and payload count their drops.
type Sender = GkOneshotSender<Tracked, GkThreadWakeHandle, Tracked>;
type Receiver = GkOneshotReceiver<Tracked, GkThreadWakeHandle, Tracked>;

/// Runs one ending of a call on a pooled node, in a counting memory: `case` gets both ends and the value to send (it
/// drops the value itself if it sends nothing). Afterwards the value and the payload were each dropped once, and,
/// with the pool dropped, every block is back.
fn ending(case: impl FnOnce(Sender, Receiver, Tracked)) {
    let (values, payloads) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let memory = Counting::default();
    let mut pool =
        GkOneshotPool::<Tracked, GkThreadWakeHandle, Tracked, Counting>::with_memory(pool_config(1, 1, true), memory.clone()).unwrap();
    let Ok((tx, rx)) = pool.oneshot(Tracked(payloads.clone())) else { panic!("a bounded pool of one had no node") };
    case(tx, rx, Tracked(values.clone()));
    assert_eq!((count(&values), count(&payloads)), (1, 1), "value and payload drops");
    drop(pool);
    assert_eq!(memory.blocks(), 0, "a node did not come home");
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_send_then_recv() {
    ending(|tx, rx, value| {
        assert!(tx.send(value).is_ok());
        drop(rx.recv(&mut Never).unwrap());
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_send_then_receiver_dropped() {
    ending(|tx, rx, value| {
        assert!(tx.send(value).is_ok());
        drop(rx);
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_sender_dropped_then_recv() {
    ending(|tx, rx, value| {
        drop((tx, value));
        assert_eq!(rx.recv(&mut Never).err(), Some(GkTreiberChannelError::DISCONNECTED));
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_both_dropped_sender_first() {
    ending(|tx, rx, value| {
        drop((tx, value));
        drop(rx);
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_both_dropped_receiver_first() {
    ending(|tx, rx, value| {
        drop((rx, value));
        drop(tx);
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_timeout_then_both_dropped() {
    ending(|tx, mut rx, value| {
        assert_eq!(rx.recv_timeout(&mut GkThreadWaiter, Duration::ZERO).err(), Some(GkTreiberChannelError::TIMEOUT));
        drop((rx, value));
        drop(tx);
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_send_returning_err() {
    ending(|tx, rx, value| {
        drop(rx);
        let Err(back) = tx.send(value) else { panic!("a send to a dropped receiver was accepted") };
        drop(back);
    });
}

#[test]
fn every_ending_drops_the_value_and_the_payload_once_queued_job_dropped_by_drop_node() {
    ending(|tx, rx, value| {
        drop(value);
        let stack = GkParkingStack::<GkOneshotNode<Tracked, GkThreadWakeHandle, Tracked>>::new();
        // Safety: a node fresh from the pool, in no other stack; the call is not touched again here. (Nobody consumes
        // the stack, so its answer, whether to wake a consumer, is not needed.)
        let _wake = unsafe { stack.push(tx.into_raw()) };
        drop(stack);
        assert_eq!(rx.recv(&mut Never).err(), Some(GkTreiberChannelError::DISCONNECTED));
    });
}

// ==== Pools ====

/// A bounded pool of one node serves a long run of calls: each call's node is home before the next one starts.
#[test]
fn pooled_calls_reuse_one_node() {
    let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::with_config(pool_config(1, 1, true)).unwrap();
    for request in 0..load(1_000, 50) {
        let Ok((tx, rx)) = pool.oneshot(request) else { panic!("call {request} found no node") };
        assert_eq!(answer(tx), Ok(()));
        assert_eq!(rx.recv(&mut Never), Ok(request + 1));
    }
    assert_eq!(pool.allocated(), 1);
}

/// `oneshot` on a bounded pool with every node out hands the payload back.
#[test]
fn a_pool_without_a_node_hands_the_payload_back() {
    let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, String>::with_config(pool_config(1, 1, true)).unwrap();
    let Ok((tx, rx)) = pool.oneshot("first".to_string()) else { panic!("an empty bounded pool of one had no node") };
    let Err(back) = pool.oneshot("second".to_string()) else { panic!("a bounded pool of one handed out two nodes") };
    assert_eq!(back, "second");
    drop((tx, rx));
    assert!(pool.oneshot("third".to_string()).is_ok(), "the node came home when both ends were dropped");
}

// ==== Through the channel and the job queue ====

/// The module-docs example: a server receives calls as values and answers each with its payload plus one; two clients,
/// each with its own pool, make their calls one after the other.
#[test]
fn a_call_through_the_channel() {
    let _turn = one_long_test_at_a_time();
    within(40, || {
        let calls = load(20_000, 200);
        let channel = GkTreiberChannel::<GkOneshotSender<u64, GkThreadWakeHandle, u64>>::new();
        let mut requests = channel.receiver().unwrap();
        // Made before the server starts: a receive with no sender at all is `DISCONNECTED`.
        let senders: Vec<_> = (0..2).map(|_| channel.sender().unwrap()).collect();
        let server = thread::spawn(move || {
            let mut answered = 0u64;
            while let Ok(call) = requests.recv() {
                assert_eq!(answer(call), Ok(()));
                answered += 1;
            }
            answered
        });
        let clients: Vec<_> = (0..2u64)
            .zip(senders)
            .map(|(client, mut sender)| {
                thread::spawn(move || {
                    let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
                    for seq in 0..calls {
                        let request = client * calls + seq;
                        let Ok((call, reply)) = pool.oneshot(request) else { panic!("an unbounded pool had no node") };
                        assert!(sender.send(call).is_ok(), "the server is gone");
                        assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(request + 1));
                    }
                    assert_eq!(pool.allocated(), pool.config().slab_nodes, "one call at a time never grows the pool");
                })
            })
            .collect();
        drop(channel);
        for client in clients {
            client.join().unwrap();
        }
        assert_eq!(server.join().unwrap(), 2 * calls);
    });
}

/// The other module-docs example: calls are jobs of a `GkTreiberMpmc`, run by 3 workers; 2 producers, each with a lane
/// and a pool, keep up to 16 calls in flight. Every reply is its payload plus one.
#[test]
fn a_call_through_the_job_queue() {
    let _turn = one_long_test_at_a_time();
    within(40, || {
        // Under Miri 50, not the page's 200: above the window of 16, so it fills and drains many times. Each call costs
        // about 0.3 s of Miri's clock here (3 workers polling the queue), so 200 would overrun the limit of `within`
        // (measured alone: 25 calls 5.7 s, 50 calls 13.2 s, 100 calls 31.6 s).
        let calls = load(20_000, 50);
        let queue = GkTreiberMpmc::<Job>::with_config(GkTreiberMpmcConfig::DEFAULT.with_max_lanes(2)).unwrap();
        let producing = Arc::new(AtomicUsize::new(2));
        let producers: Vec<_> = (0..2u64)
            .map(|producer| {
                let (queue, producing) = (queue.clone(), producing.clone());
                thread::spawn(move || {
                    let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
                    let mut lane = queue.lane().unwrap();
                    let mut in_flight = VecDeque::new();
                    for seq in 0..calls {
                        let request = producer * calls + seq;
                        let Ok((call, reply)) = pool.oneshot(request) else { panic!("an unbounded pool had no node") };
                        // Safety: a node fresh from the pool, in no other queue; the call is not touched again here.
                        unsafe { lane.push(call.into_raw()) };
                        in_flight.push_back((request, reply));
                        if in_flight.len() == 16 {
                            let (request, reply) = in_flight.pop_front().unwrap();
                            assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(request + 1));
                        }
                    }
                    for (request, reply) in in_flight {
                        assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(request + 1));
                    }
                    producing.fetch_sub(1, Ordering::Release);
                })
            })
            .collect();
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let (queue, producing) = (queue.clone(), producing.clone());
                thread::spawn(move || {
                    let mut ran = 0u64;
                    loop {
                        let done = producing.load(Ordering::Acquire) == 0;
                        match queue.try_reap() {
                            Some(jobs) => {
                                for job in jobs {
                                    // Safety: from `into_raw` on a producer, handed out once by the queue.
                                    assert_eq!(answer(unsafe { GkOneshotSender::from_raw(job) }), Ok(()));
                                    ran += 1;
                                }
                            }
                            None if done && !queue.has_work() && queue.shared_chains() == 0 => return ran,
                            None => thread::yield_now(),
                        }
                    }
                })
            })
            .collect();
        for producer in producers {
            producer.join().unwrap();
        }
        let ran: u64 = workers.into_iter().map(|worker| worker.join().unwrap()).sum();
        assert_eq!(ran, 2 * calls);
    });
}

/// `drop_node`: calls pushed and never run are closed when their queue is dropped, and their callers get
/// `DISCONNECTED` (a `drop_node` that does nothing leaves them waiting: a hang).
#[test]
fn calls_left_in_a_dropped_queue_are_disconnected() {
    within(10, || {
        let queue = GkTreiberMpmc::<Job>::new();
        let mut lane = queue.lane().unwrap();
        let mut replies = Vec::new();
        for request in 0..3 {
            let (call, reply) = gk_oneshot_with(request);
            // Safety: a fresh node, in no other queue; the call is not touched again here.
            unsafe { lane.push(call.into_raw()) };
            replies.push(reply);
        }
        drop((lane, queue));
        for reply in replies {
            assert_eq!(reply.recv(&mut GkThreadWaiter), Err(GkTreiberChannelError::DISCONNECTED));
        }
    });
}

/// Calls sent through a channel and never received are dropped with the channel's receiver: their callers get
/// `DISCONNECTED`.
#[test]
fn calls_left_in_a_dropped_channel_are_disconnected() {
    within(10, || {
        let channel = GkTreiberChannel::<GkOneshotSender<u64, GkThreadWakeHandle, u64>>::new();
        let requests = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        let replies: Vec<_> = (0..3)
            .map(|request| {
                let (call, reply) = gk_oneshot_with(request);
                assert!(sender.send(call).is_ok());
                reply
            })
            .collect();
        drop(requests);
        for reply in replies {
            assert_eq!(reply.recv(&mut GkThreadWaiter), Err(GkTreiberChannelError::DISCONNECTED));
        }
    });
}

// ==== Panics ====

/// A task's waker that panics when it is woken.
struct Bomb;

impl Wake for Bomb {
    fn wake(self: Arc<Self>) {
        planned_panic();
    }
}

/// The wake-up panics: `send` unwinds after the value was delivered, `try_recv` takes it, and the node is freed once
/// (by the receiver).
#[test]
fn a_panicking_wake_handle_still_delivers() {
    let (tx, mut rx) = gk_oneshot::<String, Waker>();
    assert!(poll(&mut rx, &Waker::from(Arc::new(Bomb))).is_pending());
    assert!(unwinds(|| drop(tx.send("reply".to_string()))));
    assert_eq!(rx.try_recv(), Ok(Some("reply".to_string())));
}

/// The waiter's `wait` panics with its handle registered: `recv` unwinds, the receiver it consumed gives up on the
/// way out, and the send gets its value back.
#[test]
fn a_panicking_waiter_leaves_a_pair_that_ends_cleanly() {
    struct Panics;

    impl GkWaiter for Panics {
        type Handle = GkThreadWakeHandle;

        fn handle(&mut self) -> GkThreadWakeHandle {
            GkThreadWaiter.handle()
        }

        fn wait(&mut self, _timeout: Option<Duration>) {
            planned_panic();
        }
    }

    let (tx, rx) = gk_oneshot::<String, GkThreadWakeHandle>();
    assert!(unwinds(|| drop(rx.recv(&mut Panics))));
    assert!(tx.is_closed());
    assert_eq!(tx.send("reply".to_string()), Err("reply".to_string()));
}

/// The payload's `Drop` panics when the receiver recycles the node: the panic leaves `recv`, and the node is home (the
/// bounded pool of one hands it out again).
#[test]
fn a_panicking_payload_drop_still_frees_the_node() {
    struct Explosive(bool);

    impl Drop for Explosive {
        fn drop(&mut self) {
            if self.0 {
                planned_panic();
            }
        }
    }

    let memory = Counting::default();
    let mut pool =
        GkOneshotPool::<u64, GkThreadWakeHandle, Explosive, Counting>::with_memory(pool_config(1, 1, true), memory.clone()).unwrap();
    let Ok((tx, rx)) = pool.oneshot(Explosive(true)) else { panic!("an empty bounded pool of one had no node") };
    assert_eq!(tx.send(7), Ok(()));
    assert!(unwinds(|| {
        let _ = rx.recv(&mut Never);
    }));
    let Ok((tx, rx)) = pool.oneshot(Explosive(false)) else { panic!("the node did not come home") };
    drop((tx, rx));
    drop(pool);
    assert_eq!(memory.blocks(), 0);
}

// ==== Many at once ====

/// How a call ended, as each side saw it (bits of one byte per call).
const REPLIED: u8 = 1;
const TIMED_OUT: u8 = 2;
const SENT_OK: u8 = 4;
const SENT_BACK: u8 = 8;

/// A small generator for the timeouts; the seed is the caller's index, so a failure repeats.
fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// 4 callers and 4 workers through a job queue; a quarter of the calls wait at most 0 to 200 µs, and the caller then
/// drops the receiver. Every call ends as exactly one of: replied; timed out with the value handed back to the worker;
/// timed out and replied late (the receiver's drop drops the value). Every value is dropped once, and each pool ends
/// with every node home.
#[test]
fn many_callers_and_workers_lose_nothing() {
    let _turn = one_long_test_at_a_time();
    within(40, || {
        let calls = load(5_000, 40);
        let (slab, grow) = (2, 2);
        let queue =
            GkTreiberMpmc::<GkOneshotNode<Tracked, GkThreadWakeHandle, u64>>::with_config(GkTreiberMpmcConfig::DEFAULT.with_max_lanes(4))
                .unwrap();
        let ends = Arc::new((0..4 * calls).map(|_| AtomicU8::new(0)).collect::<Vec<_>>());
        let values = Arc::new(AtomicUsize::new(0));
        let calling = Arc::new(AtomicUsize::new(4));
        let callers: Vec<_> = (0..4u64)
            .map(|caller| {
                let (queue, ends, calling) = (queue.clone(), ends.clone(), calling.clone());
                thread::spawn(move || {
                    let mut pool = GkOneshotPool::<Tracked, GkThreadWakeHandle, u64>::with_config(pool_config(slab, grow, false)).unwrap();
                    let mut lane = queue.lane().unwrap();
                    let mut random = caller + 1;
                    for seq in 0..calls {
                        let id = caller * calls + seq;
                        let Ok((call, mut reply)) = pool.oneshot(id) else { panic!("an unbounded pool had no node") };
                        // Safety: a node fresh from the pool, in no other queue; the call is not touched again here.
                        unsafe { lane.push(call.into_raw()) };
                        // BRANCH: a quarter of the calls wait at most 0 to 200 µs, then give up
                        let end = if seq % 4 == 0 {
                            let timeout = Duration::from_micros(next_random(&mut random) % 201);
                            match reply.recv_timeout(&mut GkThreadWaiter, timeout) {
                                Ok(value) => {
                                    drop(value);
                                    REPLIED
                                }
                                Err(GkTreiberChannelError::TIMEOUT) => {
                                    drop(reply);
                                    TIMED_OUT
                                }
                                Err(other) => panic!("call {id} ended with {other:?}"),
                            }
                        } else {
                            drop(reply.recv(&mut GkThreadWaiter).unwrap());
                            REPLIED
                        };
                        ends[id as usize].fetch_or(end, Ordering::SeqCst);
                    }
                    calling.fetch_sub(1, Ordering::Release);
                    (pool, lane)
                })
            })
            .collect();
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let (queue, ends, values, calling) = (queue.clone(), ends.clone(), values.clone(), calling.clone());
                thread::spawn(move || {
                    loop {
                        let done = calling.load(Ordering::Acquire) == 0;
                        match queue.try_reap() {
                            Some(jobs) => {
                                for job in jobs {
                                    // Safety: from `into_raw` on a caller, handed out once by the queue.
                                    let call = unsafe { GkOneshotSender::from_raw(job) };
                                    let id = *call.payload();
                                    // BRANCH: a call that may time out is answered after 0 to 300 µs, so that the reply
                                    // races the caller's deadline: before it, just after it, or after the receiver's drop
                                    if id % 4 == 0 {
                                        let started = Instant::now();
                                        let delay = Duration::from_micros(id * 37 % 301);
                                        while started.elapsed() < delay {
                                            std::hint::spin_loop();
                                        }
                                    }
                                    let bit = match call.send(Tracked(values.clone())) {
                                        Ok(()) => SENT_OK,
                                        Err(back) => {
                                            drop(back);
                                            SENT_BACK
                                        }
                                    };
                                    assert_eq!(ends[id as usize].fetch_or(bit, Ordering::SeqCst) & (SENT_OK | SENT_BACK), 0, "ran twice");
                                }
                            }
                            None if done && !queue.has_work() && queue.shared_chains() == 0 => return,
                            None => thread::yield_now(),
                        }
                    }
                })
            })
            .collect();
        let pools: Vec<_> = callers.into_iter().map(|caller| caller.join().unwrap()).collect();
        for worker in workers {
            worker.join().unwrap();
        }
        let (mut replied, mut handed_back, mut late) = (0, 0, 0);
        for (id, end) in ends.iter().enumerate() {
            match end.load(Ordering::SeqCst) {
                ends if ends == REPLIED | SENT_OK => replied += 1,
                ends if ends == TIMED_OUT | SENT_BACK => handed_back += 1,
                ends if ends == TIMED_OUT | SENT_OK => late += 1,
                ends => panic!("call {id} ended as {ends:#06b}"),
            }
        }
        assert_eq!(count(&values), 4 * calls as usize, "every value dropped once");
        assert_eq!(replied + handed_back + late, 4 * calls);
        for (mut pool, lane) in pools {
            drop(lane);
            pool.shrink();
            assert_eq!(pool.allocated(), slab, "a node is still out");
        }
        // Natively all three endings occur (measured: about 17 400, 2 590 and 3 to 6 of 20 000); a late reply needs the
        // send between the timeout and the receiver's drop, too narrow a window to assert.
        if !cfg!(miri) {
            assert!(replied > 0 && handed_back > 0, "{replied} replied, {handed_back} handed back, {late} late");
        }
    });
}
