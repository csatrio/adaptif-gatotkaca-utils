//! The oneshot and the node pool against what one writes without them (measurement, `--ignored`, release only):
//! `cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1`
//!
//! - `bench_oneshot_calls`: a call sends a `u64` and gets back that `u64` + 1. Clients 1, 2 and 4, `CALLS` each, one
//!   server thread or `WORKERS` workers. Contenders:
//!   - `treiber + pooled`: `GkTreiberChannel` of `GkOneshotSender`s to one server, the reply on a node of the client's
//!     `GkOneshotPool`, waited for with `GkThreadWaiter`;
//!   - `treiber + heap`: the same with `gk_oneshot_with` (a node from the heap per call);
//!   - `cb + bounded(1)`: `crossbeam_channel::unbounded` of `(u64, Sender<u64>)`, a new `bounded(1)` per call;
//!   - `std + sync(1)`: `std::sync::mpsc::channel` of `(u64, SyncSender<u64>)`, a new `sync_channel(1)` per call;
//!   - `mpmc + pooled`: the pooled node pushed as a job of `GkTreiberMpmc` (a lane per client), `WORKERS` workers
//!     spinning on `try_reap` as in `bench_mpmc_throughput`;
//!   - `cb workers`: one `crossbeam_channel::unbounded` shared by `WORKERS` workers, a new `bounded(1)` per call.
//!
//!   Thousand calls per second, and for one client the round trip (`Instant` before the send, after the reply).
//! - `bench_pool_nodes`: 64-byte nodes from a `GkTreiberPool` against `Box`: alloc and free on one thread; a producer
//!   allocating from a bounded pool of `POOL_BOUND` and a consumer freeing through a `GkTreiberChannel`; producers and
//!   workers of a `GkTreiberMpmc`.
//! - `bench_spin_polls`: the ping-pong of `bench_treiber_channel` (unbounded treiber) for several `spin_polls`, for
//!   the user's tuning; no default changes.
//!
//! Threads, channels, pools and lanes are made before the clock starts; the threads start together on a `Barrier`.
//! Each number is the median of `ROUNDS` runs (a latency: the run with the median p50); every run is bounded by
//! `RUN_LIMIT`. Every reply depends on its request, and each client sums its replies; the sums are asserted.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::treiber_channel::{GkTreiberChannel, GkTreiberChannelConfig};
use adaptif_gatotkaca_utils::{
    GkOneshotNode, GkOneshotPool, GkOneshotSender, GkPoolBox, GkThreadWaiter, GkThreadWakeHandle, GkTreiberMpmc, GkTreiberPool,
    GkTreiberPoolConfig, TreiberNode, gk_dispatch, gk_oneshot_with,
};

use std::{
    hint::black_box,
    marker::PhantomData,
    ptr::NonNull,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicPtr, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

// ==== Parameters ====

const CALLS: u64 = 100_000;
const CLIENT_COUNTS: [usize; 3] = [1, 2, 4];
const WORKERS: usize = 4;
const SAME_THREAD_PAIRS: u64 = 5_000_000;
const CROSS_THREAD_NODES: u64 = 1_000_000;
const JOB_PRODUCERS: usize = 2;
const JOB_WORKERS: usize = 4;
const JOBS_PER_PRODUCER: u64 = 500_000;
/// Nodes of each bounded pool of `bench_pool_nodes`.
const POOL_BOUND: usize = 4096;
const PING_PONGS: usize = 30_000;
const SPIN_POLLS: [usize; 5] = [0, 1, 4, 16, 64];
const ROUNDS: usize = 5;
const RUN_LIMIT: Duration = Duration::from_secs(120);

// ==== Helpers ====

/// Runs `f` on a thread; the benchmark fails instead of hanging if it takes longer than `RUN_LIMIT`.
fn within_limit<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(RUN_LIMIT).expect("benchmark run timed out")
}

fn median(mut runs: Vec<f64>) -> f64 {
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    runs[runs.len() / 2]
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    sorted[((sorted.len() - 1) as f64 * p) as usize]
}

/// The run whose p50 is the median of the runs' p50s (each run sorted).
fn median_run(mut runs: Vec<Vec<u64>>) -> Vec<u64> {
    runs.sort_by_key(|times| percentile(times, 0.5));
    runs.swap_remove(runs.len() / 2)
}

/// p50 / p99 / max of sorted nanoseconds, in microseconds.
fn latency_cells(sorted: &[u64]) -> String {
    format!(
        "{:.1} / {:.1} / {:.1}",
        percentile(sorted, 0.5) as f64 / 1e3,
        percentile(sorted, 0.99) as f64 / 1e3,
        *sorted.last().unwrap() as f64 / 1e3
    )
}

/// The sum of the replies of one client: request `i` is answered with `i + 1`.
const fn expected_sum(calls: u64) -> u64 {
    calls * (calls + 1) / 2
}

/// Starts `clients` client threads that wait on a barrier with this thread, runs them from the barrier to their
/// joins, and returns the elapsed seconds and each client's (reply sum, sorted round trips in ns when timed).
fn run_clients<C: FnOnce(bool) -> (u64, Vec<u64>) + Send + 'static>(clients: Vec<C>) -> (f64, Vec<(u64, Vec<u64>)>) {
    let timed = clients.len() == 1;
    let barrier = Arc::new(Barrier::new(clients.len() + 1));
    let handles: Vec<JoinHandle<(u64, Vec<u64>)>> = clients
        .into_iter()
        .map(|client| {
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                client(timed)
            })
        })
        .collect();
    barrier.wait();
    let start = Instant::now();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    (start.elapsed().as_secs_f64(), results)
}

/// One client's loop: `call(i)` makes one call and returns its reply. Times each call when `timed`.
fn client_loop(timed: bool, mut call: impl FnMut(u64) -> u64) -> (u64, Vec<u64>) {
    let mut times = Vec::with_capacity(if timed { CALLS as usize } else { 0 });
    let mut sum = 0u64;
    for i in 0..CALLS {
        // BRANCH: one client is timed per call, more clients only in total
        if timed {
            let start = Instant::now();
            sum += call(i);
            times.push(start.elapsed().as_nanos() as u64);
        } else {
            sum += call(i);
        }
    }
    times.sort_unstable();
    (sum, times)
}

// ==== B1: calls ====

/// The contenders of `bench_oneshot_calls`.
#[derive(Clone, Copy)]
enum Call {
    TreiberPooled,
    TreiberHeap,
    CrossbeamBounded,
    StdSync,
    MpmcPooled,
    CrossbeamWorkers,
}

const CALL_KINDS: [Call; 6] =
    [Call::TreiberPooled, Call::TreiberHeap, Call::CrossbeamBounded, Call::StdSync, Call::MpmcPooled, Call::CrossbeamWorkers];

impl Call {
    fn name(self) -> &'static str {
        // BRANCH: one name per contender
        match self {
            Call::TreiberPooled => "treiber + pooled",
            Call::TreiberHeap => "treiber + heap",
            Call::CrossbeamBounded => "cb + bounded(1)",
            Call::StdSync => "std + sync(1)",
            Call::MpmcPooled => "mpmc + pooled",
            Call::CrossbeamWorkers => "cb workers",
        }
    }

    /// Calls per second for `clients` clients, and the sorted round trips of a single client.
    fn run(self, clients: usize) -> (f64, Vec<u64>) {
        let (secs, results) = within_limit(move || {
            // BRANCH: one runner per contender
            match self {
                Call::TreiberPooled => treiber_calls(clients, true),
                Call::TreiberHeap => treiber_calls(clients, false),
                Call::CrossbeamBounded => crossbeam_calls(clients, 1),
                Call::StdSync => std_calls(clients),
                Call::MpmcPooled => mpmc_calls(clients),
                Call::CrossbeamWorkers => crossbeam_calls(clients, WORKERS),
            }
        });
        assert_eq!(results.len(), clients);
        let mut times = Vec::new();
        for (sum, client_times) in results {
            assert_eq!(sum, expected_sum(CALLS), "a reply was not its request + 1");
            times = client_times;
        }
        ((clients as u64 * CALLS) as f64 / secs, times)
    }
}

/// The request a treiber call carries and the reply it waits for.
type OneshotCall = GkOneshotSender<u64, GkThreadWakeHandle, u64>;

/// One server answering through a `GkTreiberChannel`; the reply on a pooled or a heap node.
fn treiber_calls(clients: usize, pooled: bool) -> (f64, Vec<(u64, Vec<u64>)>) {
    let channel = GkTreiberChannel::<OneshotCall>::new();
    let mut requests = channel.receiver().unwrap();
    let senders: Vec<_> = (0..clients).map(|_| channel.sender().unwrap()).collect();
    drop(channel);
    let server = thread::spawn(move || {
        while let Ok(call) = requests.recv() {
            let request = *call.payload();
            let _ = call.send(request + 1);
        }
    });
    let clients: Vec<_> = senders
        .into_iter()
        .map(|mut sender| {
            let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
            move |timed| {
                client_loop(timed, |i| {
                    // BRANCH: the contender: a node of the client's pool, or one from the heap
                    let (call, reply) = if pooled { pool.oneshot(i).ok().unwrap() } else { gk_oneshot_with(i) };
                    assert!(sender.send(call).is_ok());
                    reply.recv(&mut GkThreadWaiter).unwrap()
                })
            }
        })
        .collect();
    let result = run_clients(clients);
    server.join().unwrap();
    result
}

/// Crossbeam with a reply channel per call: one server (`servers == 1`) or a pool of workers sharing the request
/// channel.
fn crossbeam_calls(clients: usize, servers: usize) -> (f64, Vec<(u64, Vec<u64>)>) {
    let (tx, rx) = crossbeam_channel::unbounded::<(u64, crossbeam_channel::Sender<u64>)>();
    let servers: Vec<_> = (0..servers)
        .map(|_| {
            let rx = rx.clone();
            thread::spawn(move || {
                while let Ok((request, reply)) = rx.recv() {
                    let _ = reply.send(request + 1);
                }
            })
        })
        .collect();
    drop(rx);
    let clients: Vec<_> = (0..clients)
        .map(|_| {
            let tx = tx.clone();
            move |timed| {
                client_loop(timed, |i| {
                    let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
                    tx.send((i, reply_tx)).unwrap();
                    reply_rx.recv().unwrap()
                })
            }
        })
        .collect();
    drop(tx);
    let result = run_clients(clients);
    for server in servers {
        server.join().unwrap();
    }
    result
}

/// `std::sync::mpsc` with a `sync_channel(1)` per call, one server.
fn std_calls(clients: usize) -> (f64, Vec<(u64, Vec<u64>)>) {
    let (tx, rx) = mpsc::channel::<(u64, mpsc::SyncSender<u64>)>();
    let server = thread::spawn(move || {
        while let Ok((request, reply)) = rx.recv() {
            let _ = reply.send(request + 1);
        }
    });
    let clients: Vec<_> = (0..clients)
        .map(|_| {
            let tx = tx.clone();
            move |timed| {
                client_loop(timed, |i| {
                    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
                    tx.send((i, reply_tx)).unwrap();
                    reply_rx.recv().unwrap()
                })
            }
        })
        .collect();
    drop(tx);
    let result = run_clients(clients);
    server.join().unwrap();
    result
}

/// Pooled oneshot nodes as jobs of a `GkTreiberMpmc`, a lane per client, `WORKERS` spinning workers.
fn mpmc_calls(clients: usize) -> (f64, Vec<(u64, Vec<u64>)>) {
    let queue = GkTreiberMpmc::<GkOneshotNode<u64, GkThreadWakeHandle, u64>>::new();
    let done = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..WORKERS)
        .map(|_| {
            let (queue, done) = (queue.clone(), done.clone());
            thread::spawn(move || {
                loop {
                    // BRANCH: a chain, answered here; otherwise stop once the clients are finished and nothing is left
                    if let Some(chain) = queue.try_reap() {
                        for job in chain {
                            // Safety: the node came from `into_raw` of a client, and the queue hands it out once.
                            let call = unsafe { GkOneshotSender::from_raw(job) };
                            let request = *call.payload();
                            let _ = call.send(request + 1);
                        }
                    } else if done.load(Ordering::Acquire) && !queue.has_work() && queue.shared_chains() == 0 {
                        return;
                    } else {
                        std::hint::spin_loop();
                    }
                }
            })
        })
        .collect();
    let clients: Vec<_> = (0..clients)
        .map(|_| {
            let mut lane = queue.lane().unwrap();
            let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
            move |timed| {
                client_loop(timed, |i| {
                    let (call, reply) = pool.oneshot(i).ok().unwrap();
                    // Safety: a node fresh from the pool, in no other queue; the call is not touched again here.
                    unsafe { lane.push(call.into_raw()) };
                    reply.recv(&mut GkThreadWaiter).unwrap()
                })
            }
        })
        .collect();
    let result = run_clients(clients);
    done.store(true, Ordering::Release);
    for worker in workers {
        worker.join().unwrap();
    }
    result
}

#[test]
#[ignore = "measurement; run with --release --ignored --nocapture"]
fn bench_oneshot_calls() {
    println!("\noneshot calls: thousand calls per second (median of {ROUNDS}; {CALLS} calls per client, u64 -> u64 + 1)");
    print!("{:>16}", "clients");
    for clients in CLIENT_COUNTS {
        print!(" {clients:>10}");
    }
    println!("   1 client round trip p50 / p99 / max, µs (run with the median p50)");
    for kind in CALL_KINDS {
        print!("{:>16}", kind.name());
        let mut latency = String::new();
        for clients in CLIENT_COUNTS {
            let runs: Vec<(f64, Vec<u64>)> = (0..ROUNDS).map(|_| kind.run(clients)).collect();
            // BRANCH: one client is timed per call
            if clients == 1 {
                latency = latency_cells(&median_run(runs.iter().map(|(_, times)| times.clone()).collect()));
            }
            print!(" {:>10.1}", median(runs.into_iter().map(|(rate, _)| rate).collect()) / 1e3);
        }
        println!("   {latency}");
    }
}

// ==== B2: pool nodes ====

/// Marks a node that lives in a `GkTreiberPool`.
struct Pooled;
/// Marks a node that lives in a `Box`.
struct Boxed;

/// A 64-byte node: a link and seven words. `H` says how its queue frees it.
struct Node<H> {
    next: AtomicPtr<Node<H>>,
    data: [u64; 7],
    _home: PhantomData<fn() -> H>,
}

impl<H> Node<H> {
    fn new(value: u64) -> Self {
        Self { next: AtomicPtr::default(), data: [value; 7], _home: PhantomData }
    }
}

const _: () = assert!(size_of::<Node<Pooled>>() == 64);

impl TreiberNode for Node<Pooled> {
    type Value = u64;

    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    fn value(&self) -> &u64 {
        &self.data[0]
    }

    unsafe fn drop_node(ptr: *mut Self) {
        // BRANCH: a null pointer is ignored
        if let Some(node) = NonNull::new(ptr) {
            // Safety: every pooled node is pushed as `GkPoolBox::into_raw`, and the queue hands it back once.
            drop(unsafe { GkPoolBox::from_raw(node) });
        }
    }
}

impl TreiberNode for Node<Boxed> {
    type Value = u64;

    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    fn value(&self) -> &u64 {
        &self.data[0]
    }
}

/// A bounded pool of `POOL_BOUND` nodes.
fn bounded_pool() -> GkTreiberPool<Node<Pooled>> {
    GkTreiberPool::with_config(GkTreiberPoolConfig::DEFAULT.with_slab_nodes(POOL_BOUND).with_bounded(true)).unwrap()
}

/// A node of `pool`, spinning while every node is out.
fn alloc_spinning<H>(pool: &mut GkTreiberPool<Node<H>>, value: u64) -> GkPoolBox<Node<H>> {
    let mut node = Node::new(value);
    loop {
        match pool.alloc(node) {
            Ok(boxed) => return boxed,
            // BRANCH: every node is out: wait for one to come home
            Err(back) => {
                node = back;
                std::hint::spin_loop();
            }
        }
    }
}

/// Nanoseconds per alloc-and-free pair on one thread.
fn same_thread(pooled: bool) -> f64 {
    within_limit(move || {
        let mut pool = GkTreiberPool::<Node<Pooled>>::new();
        let mut sum = 0u64;
        let start = Instant::now();
        // BRANCH: the contender
        if pooled {
            for i in 0..SAME_THREAD_PAIRS {
                let node = black_box(pool.alloc(Node::new(i)).ok().unwrap());
                sum = sum.wrapping_add(node.data[6]);
                pool.free(node);
            }
        } else {
            for i in 0..SAME_THREAD_PAIRS {
                let node = black_box(Box::new(Node::<Boxed>::new(i)));
                sum = sum.wrapping_add(node.data[6]);
                drop(node);
            }
        }
        let secs = start.elapsed().as_secs_f64();
        assert_eq!(sum, expected_sum(SAME_THREAD_PAIRS - 1));
        secs * 1e9 / SAME_THREAD_PAIRS as f64
    })
}

/// Nodes per second: one producer allocates and sends, one consumer receives and drops.
fn other_thread_frees(pooled: bool) -> f64 {
    within_limit(move || {
        /// The consumer: counts and sums what arrives, drops it, until the producer is gone.
        fn consume<T: Send + 'static>(
            mut receiver: adaptif_gatotkaca_utils::treiber_channel::GkReceiver<T>,
            data: impl Fn(&T) -> u64 + Send + 'static,
            barrier: Arc<Barrier>,
        ) -> JoinHandle<(u64, u64)> {
            thread::spawn(move || {
                barrier.wait();
                let (mut count, mut sum) = (0u64, 0u64);
                while let Ok(node) = receiver.recv() {
                    count += 1;
                    sum += data(&node);
                }
                (count, sum)
            })
        }

        let barrier = Arc::new(Barrier::new(3));
        // BRANCH: the contender: a bounded pool's boxes, or `Box`es, through the same kind of channel
        let (producer, consumer) = if pooled {
            let channel = GkTreiberChannel::<GkPoolBox<Node<Pooled>>>::new();
            let (mut sender, receiver) = (channel.sender().unwrap(), channel.receiver().unwrap());
            let mut pool = bounded_pool();
            let start_barrier = barrier.clone();
            let producer = thread::spawn(move || {
                start_barrier.wait();
                for i in 0..CROSS_THREAD_NODES {
                    assert!(sender.send(alloc_spinning(&mut pool, i)).is_ok());
                }
            });
            (producer, consume(receiver, |node| node.data[3], barrier.clone()))
        } else {
            let channel = GkTreiberChannel::<Box<Node<Boxed>>>::new();
            let (mut sender, receiver) = (channel.sender().unwrap(), channel.receiver().unwrap());
            let start_barrier = barrier.clone();
            let producer = thread::spawn(move || {
                start_barrier.wait();
                for i in 0..CROSS_THREAD_NODES {
                    assert!(sender.send(Box::new(Node::new(i))).is_ok());
                }
            });
            (producer, consume(receiver, |node| node.data[3], barrier.clone()))
        };
        barrier.wait();
        let start = Instant::now();
        producer.join().unwrap();
        let (count, sum) = consumer.join().unwrap();
        let secs = start.elapsed().as_secs_f64();
        assert_eq!((count, sum), (CROSS_THREAD_NODES, expected_sum(CROSS_THREAD_NODES - 1)));
        CROSS_THREAD_NODES as f64 / secs
    })
}

gk_dispatch! {
    /// How a producer of `jobs` allocates its nodes. The case goes with `H` (`FromPool` with `Pooled`, `FromHeap` with
    /// `Boxed`), because the workers free every node with the one function given for `H`.
    enum Alloc<H> {
        fn alloc(&mut self, value: u64) -> NonNull<Node<H>>;
        FromPool { pool: GkTreiberPool<Node<H>> } => GkPoolBox::into_raw(alloc_spinning(pool, value)),
        FromHeap => NonNull::from(Box::leak(Box::new(Node::new(value)))),
    }
}

/// Jobs per second: `JOB_PRODUCERS` producers allocate and push, `JOB_WORKERS` spinning workers drop.
fn jobs<H: Send + 'static>(mut make: impl FnMut() -> Alloc<H> + Send + 'static, free: fn(NonNull<Node<H>>)) -> f64
where
    Node<H>: TreiberNode,
{
    within_limit(move || {
        let queue = GkTreiberMpmc::<Node<H>>::new();
        let done = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(JOB_PRODUCERS + JOB_WORKERS + 1));
        let producers: Vec<_> = (0..JOB_PRODUCERS)
            .map(|_| {
                let (mut lane, mut allocator, barrier) = (queue.lane().unwrap(), make(), barrier.clone());
                thread::spawn(move || {
                    barrier.wait();
                    for i in 0..JOBS_PER_PRODUCER {
                        // Safety: a fresh node in no other queue.
                        unsafe { lane.push(allocator.alloc(i)) };
                    }
                })
            })
            .collect();
        let workers: Vec<_> = (0..JOB_WORKERS)
            .map(|_| {
                let (queue, done, barrier) = (queue.clone(), done.clone(), barrier.clone());
                thread::spawn(move || {
                    barrier.wait();
                    let (mut taken, mut sum) = (0u64, 0u64);
                    loop {
                        // BRANCH: a chain, dropped here; otherwise stop once the producers are finished and nothing is
                        // left
                        if let Some(chain) = queue.try_reap() {
                            for job in chain {
                                // Safety: the queue handed the node out once; it is ours to read and free.
                                sum += unsafe { job.as_ref() }.data[5];
                                free(job);
                                taken += 1;
                            }
                        } else if done.load(Ordering::Acquire) && !queue.has_work() && queue.shared_chains() == 0 {
                            return (taken, sum);
                        } else {
                            std::hint::spin_loop();
                        }
                    }
                })
            })
            .collect();
        barrier.wait();
        let start = Instant::now();
        for producer in producers {
            producer.join().unwrap();
        }
        done.store(true, Ordering::Release);
        let (taken, sum) = workers.into_iter().map(|w| w.join().unwrap()).fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
        let secs = start.elapsed().as_secs_f64();
        assert_eq!((taken, sum), (JOB_PRODUCERS as u64 * JOBS_PER_PRODUCER, JOB_PRODUCERS as u64 * expected_sum(JOBS_PER_PRODUCER - 1)));
        taken as f64 / secs
    })
}

/// `jobs` with each producer's nodes from its own bounded pool.
fn pooled_jobs() -> f64 {
    jobs::<Pooled>(
        || Alloc::FromPool { pool: bounded_pool() },
        // Safety: the node came from `GkPoolBox::into_raw` and the queue handed it out once.
        |job| drop(unsafe { GkPoolBox::from_raw(job) }),
    )
}

/// `jobs` with each node in a `Box`, allocated by the producer and freed by the worker.
fn boxed_jobs() -> f64 {
    jobs::<Boxed>(
        || Alloc::FromHeap,
        // Safety: the node came from `Box::leak` and the queue handed it out once.
        |job| drop(unsafe { Box::from_raw(job.as_ptr()) }),
    )
}

/// A row of `bench_pool_nodes`: its name, its run (`true` for the pool, `false` for `Box`), and whether it is a rate.
type PoolRow = (&'static str, fn(bool) -> f64, bool);

#[test]
#[ignore = "measurement; run with --release --ignored --nocapture"]
fn bench_pool_nodes() {
    println!("\npool nodes: 64-byte nodes, GkTreiberPool against Box (median of {ROUNDS})");
    println!("{:>48} {:>12} {:>12} {:>10}", "case", "pool", "Box", "pool / Box");
    let rows: [PoolRow; 3] = [
        ("same thread: alloc + free, ns per pair", same_thread, false),
        ("other thread frees (bounded 4096), M nodes/s", other_thread_frees, true),
        ("jobs: 2 producers, 4 workers, M jobs/s", |pooled| if pooled { pooled_jobs() } else { boxed_jobs() }, true),
    ];
    for (name, run, rate) in rows {
        let pool = median((0..ROUNDS).map(|_| run(true)).collect());
        let boxed = median((0..ROUNDS).map(|_| run(false)).collect());
        // BRANCH: a rate is shown in millions, a time as it is
        let scale = if rate { 1e6 } else { 1.0 };
        println!("{name:>48} {:>12.2} {:>12.2} {:>9.2}x", pool / scale, boxed / scale, pool / boxed);
    }
}

// ==== B3: spin_polls ====

/// Sorted round-trip times in nanoseconds of the ping-pong of `bench_treiber_channel` with `spin_polls`.
fn ping_pong(spin_polls: usize) -> Vec<u64> {
    within_limit(move || {
        let config = GkTreiberChannelConfig::DEFAULT.with_spin_polls(spin_polls);
        let (request, reply) =
            (GkTreiberChannel::<u64>::with_config(config).unwrap(), GkTreiberChannel::<u64>::with_config(config).unwrap());
        let mut request_tx = request.sender().unwrap();
        let mut request_rx = request.receiver().unwrap();
        let mut reply_tx = reply.sender().unwrap();
        let mut reply_rx = reply.receiver().unwrap();
        let server = thread::spawn(move || {
            while let Ok(job) = request_rx.recv() {
                reply_tx.send(job).unwrap();
            }
        });
        let mut times = Vec::with_capacity(PING_PONGS);
        for i in 0..PING_PONGS as u64 {
            let start = Instant::now();
            request_tx.send(i).unwrap();
            assert_eq!(reply_rx.recv().unwrap(), i);
            times.push(start.elapsed().as_nanos() as u64);
        }
        drop(request_tx);
        server.join().unwrap();
        times.sort_unstable();
        times
    })
}

#[test]
#[ignore = "measurement; run with --release --ignored --nocapture"]
fn bench_spin_polls() {
    println!("\nspin_polls: ping-pong round trip, µs ({PING_PONGS} round trips, unbounded treiber, run with the median p50 of {ROUNDS})");
    println!("{:>10} {:>9} {:>9} {:>9}", "spin_polls", "p50", "p99", "max");
    for spin_polls in SPIN_POLLS {
        let best = median_run((0..ROUNDS).map(|_| ping_pong(spin_polls)).collect());
        println!(
            "{spin_polls:>10} {:>9.1} {:>9.1} {:>9.1}",
            percentile(&best, 0.5) as f64 / 1e3,
            percentile(&best, 0.99) as f64 / 1e3,
            *best.last().unwrap() as f64 / 1e3
        );
    }
}
