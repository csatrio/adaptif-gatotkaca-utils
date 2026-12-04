# adaptif-gatotkaca-utils: guide for coding agents

For agents **using** this crate in another project (the last section is for agents changing the crate itself). The doc
comments are the source of truth; this file is the map, the recipes, and the safety rules. Every Rust example here is
compiled and run by `cargo test` (as doctests), so it matches the current API.

Most types here move **raw pointers** between threads. The compiler cannot check that use: follow the per-type
contracts in [Safety rules](#safety-rules) exactly, and test your integration under Miri (and loom for custom
protocols) as shown in [Testing your integration](#testing-your-integration).

**No trait objects.** Code in this crate, and the examples here, never use `dyn` (`Box<dyn ..>`, `&dyn ..`,
`Arc<dyn ..>`): where values of several types share a queue, field or return type, declare them with the crate's
`gk_dispatch!` macro (see [Mixed jobs](#mixed-jobs-without-trait-objects-gk_dispatch)); where one call site has one
type, take a generic or `impl Trait`. Follow the same rule when you put this crate's types to work, above all on the
paths that run per job.

## Pick the right type

| You need | Use | Producer cost | Notes |
|---|---|---|---|
| Many threads hand *values* to one thread | `GkTreiberChannel<T>` | one `Release` CAS into a per-thread outbox, no allocation when warm | owns the values; blocking, timeout, `try_recv`, or async receive |
| Many threads hand *intrusive nodes* to one consumer, no wake-up needed | `AtomicPtr<N>` + `GkTreiberPtr` | 1 CAS | the plainest building block |
| Same, but the consumer **sleeps** (event loop, eventfd, condvar) | `GkParkingStack<N>` | 1 CAS; a wake-up only once per sleep | `push` says when to wake; see the consumer loop recipe |
| Same, bounded, pushes may be **refused** (HTTP 503) | `GkParkingQueue<N>` | 1 load + 1 `fetch_add` + 1 CAS | exact count: the consumer calls `release(n)` |
| Bounded stack, approximate count, no sleep tracking | `TreiberQueue<N>` | 1 load + 1 `fetch_add` + 1 CAS | `reap_all` resets the count (slightly low under races) |
| A few runtime threads feed a pool of workers | `GkTreiberMpmc<N>` | 1 `SeqCst` CAS per push into its lane | the pool parks workers itself; see `has_work`, `shared_chains` |
| `Arc` without the separate control block | `GkRefCounted<T>` | atomic inc/dec on a counter inside `T` | override `release` for arenas/slabs |
| `HashMap<u64, V>` keyed by ids that are already well spread | `FastU64Map<V>` | no hashing | not for attacker-chosen keys (no hash flooding protection) |
| Jobs without an allocation per job | `GkTreiberPool<N>` + `GkPoolBox<N>` | `alloc`: no atomic operation when warm; giving back: 1 CAS from any thread, none on the owner's | `drop_node` is `drop(GkPoolBox::from_raw(..))`; `shrink` after a burst |
| To wait for the result of a job you sent | `GkOneshotNode` (`gk_oneshot_with`, `GkTreiberPool::oneshot`) | the transport's push, plus 1 CAS to complete | the node is the job (`into_raw`) or the value (`GkOneshotSender`); blocking, timeout, `try_recv` or `.await` |
| To wait from a green thread or your own runtime | implement `GkWaiter` + `GkWakeHandle` | - | the waiting context keeps the waiter and gives away an owned handle |
| Jobs (or values) of several types in one queue or field | `gk_dispatch!` | none: a `match` and a direct call | the enum lives inline; replaces `Box<dyn FnOnce()>` and every other trait object |

Rules of thumb:
- Need to own and move plain values? Use `GkTreiberChannel`. Already have a struct you want queued without allocating?
  Use the intrusive stacks.
- Never pop nodes one at a time from a shared stack: every type here takes the **whole** chain at once. That is
  what makes them ABA-free without hazard pointers, epochs or tagged pointers.
- Walk a reaped chain with `TreiberStackIterator`, or run `TreiberNode::reverse_in_place` over it first (the recipes
  below do). A link is good for its address only: the head a push copied into it may have been freed, and another
  node pushed at the same address, before the push's compare-and-swap. Those two make each pointer again from its
  address; after `reverse_in_place` every link is an ordinary pointer, and any walk is fine. Don't write a loop that
  loads `next` itself straight after a reap (newest first): in that race it is undefined behaviour by the language's
  rules. (It passes Miri, because the pushes also make their links from addresses, and Miri decides what such a
  pointer may reach at each use. That is a second line of defence, not a licence.)

## Intrusive nodes: `TreiberNode`

Every stack/queue type except the channel works on your own node type with an embedded link:

```rust
use adaptif_gatotkaca_utils::TreiberNode;
use std::sync::atomic::AtomicPtr;

struct Job {
    next: AtomicPtr<Job>, // owned by the queue while the node is queued: never touch it yourself
    id: u64,
}

impl TreiberNode for Job {
    type Value = u64;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u64 {
        &self.id
    }
    // Default `drop_node` frees with `Box::from_raw`. Override it if nodes come from an arena, a slab, a pool,
    // or are reference-counted objects (e.g. Python objects): it is called for nodes a queue or iterator still
    // holds when it is dropped.
}
```

- Allocate nodes with `Box::into_raw` / `Box::leak`, or override `drop_node` (for nodes from a `GkTreiberPool` it is
  `drop(GkPoolBox::from_raw(..))`: see "Pooled jobs").
- A node may be in **one** stack/queue at a time. Pushing it again before it is taken back corrupts both chains.
- Write the payload **before** pushing, with plain stores. The push publishes it (`Release`); the reap makes it
  visible (`Acquire`). Do not write to a node after pushing it.
- After a reap the chain is yours alone: walk it with no further synchronisation, through `TreiberStackIterator` or
  after `reverse_in_place` (see the rules of thumb above).

## Recipes

### Batch hand-off with a plain `AtomicPtr`

```rust
use adaptif_gatotkaca_utils::{GkTreiberPtr, GkTreiberStackIterator, TreiberNode};
use std::sync::atomic::AtomicPtr;
# struct Job { next: AtomicPtr<Job>, id: u64 }
# impl TreiberNode for Job {
#     type Value = u64;
#     fn next(&self) -> &AtomicPtr<Self> { &self.next }
#     fn value(&self) -> &u64 { &self.id }
# }

let stack: AtomicPtr<Job> = GkTreiberPtr::new();
for id in 0..3 {
    stack.push_to_stack(Box::into_raw(Box::new(Job { next: AtomicPtr::default(), id })));
}
// Consumer: one swap takes everything; `iterator()` yields oldest first, `reversed_iterator()` newest first.
let ids: Vec<u64> = stack.reap_all().iterator().map(|j| unsafe { Box::from_raw(j) }.id).collect();
assert_eq!(ids, [0, 1, 2]);
```

### A sleeping consumer: `GkParkingStack` (event loops, eventfd)

The head is `PARKED` (consumer asleep), null (awake, nothing queued) or the newest node. `push` returns `true`
exactly once per sleep: that caller wakes the consumer. While the consumer is draining, pushes never wake it.

The consumer loop below is the canonical shape, with a per-turn budget. `Signal` stands for your wake-up primitive
(an eventfd, a semaphore, a condvar counter).

```rust
use adaptif_gatotkaca_utils::{GkParkingStack, TreiberNode, TreiberStackIterator};
use std::ptr::NonNull;
use std::sync::atomic::AtomicPtr;
# struct Job { next: AtomicPtr<Job>, id: u64 }
# impl TreiberNode for Job {
#     type Value = u64;
#     fn next(&self) -> &AtomicPtr<Self> { &self.next }
#     fn value(&self) -> &u64 { &self.id }
# }

/// Level-triggered wake-up: `notify` adds, `clear` resets, readiness stays while non-zero.
trait Signal {
    fn notify(&self);
    fn clear(&self);
}

/// Producer side: any thread.
fn submit(stack: &GkParkingStack<Job>, signal: &impl Signal, id: u64) {
    let job = NonNull::from(Box::leak(Box::new(Job { next: AtomicPtr::default(), id })));
    // Safety: a fresh node, in no other stack; we never touch it again.
    if unsafe { stack.push(job) } {
        signal.notify(); // the consumer was asleep
    }
}

/// Consumer side: one thread, called whenever the signal is ready. `cursor` keeps the unprocessed rest between
/// turns. Returns how many jobs ran.
fn turn(
    stack: &GkParkingStack<Job>,
    signal: &impl Signal,
    cursor: &mut *mut Job,
    budget: usize,
    run: &mut impl FnMut(u64),
) -> usize {
    let mut done = 0;
    loop {
        if cursor.is_null() {
            match stack.reap() {
                // Reverse once so jobs run in push order.
                Some(head) => *cursor = Job::reverse_in_place(head.as_ptr()).0,
                None => {
                    signal.clear(); // BEFORE try_park, never after
                    if stack.try_park() {
                        return done; // asleep: the next push notifies
                    }
                    continue; // a job raced in: take it
                }
            }
        }
        // Safety: the chain at `cursor` was reaped by us.
        let mut it = unsafe { TreiberStackIterator::from_head(*cursor) };
        for job in it.by_ref().take(budget - done) {
            let job = unsafe { Box::from_raw(job) }; // popped before running: re-entrant code sees consistent state
            run(job.id);
            done += 1;
        }
        *cursor = it.into_remaining(); // keep the rest, nothing freed
        if done == budget {
            // Budget spent with work left: do NOT clear the signal. A level-triggered poller calls us again.
            return done;
        }
    }
}

# struct Bell(std::cell::Cell<u64>);
# impl Signal for Bell { fn notify(&self) { self.0.set(self.0.get() + 1) } fn clear(&self) { self.0.set(0) } }
let (stack, bell) = (GkParkingStack::<Job>::new(), Bell(std::cell::Cell::new(0)));
for id in 0..5 {
    submit(&stack, &bell, id);
}
assert_eq!(bell.0.get(), 1, "one wake-up for five pushes");
let (mut cursor, mut seen) = (std::ptr::null_mut(), Vec::new());
assert_eq!(turn(&stack, &bell, &mut cursor, 3, &mut |id| seen.push(id)), 3);
assert_eq!(turn(&stack, &bell, &mut cursor, 3, &mut |id| seen.push(id)), 2);
assert_eq!(seen, [0, 1, 2, 3, 4]);
assert!(stack.is_parked() && bell.0.get() == 0);
```

Protocol rules (each one is a lost wake-up or a hang if broken):
1. **Clear the signal before `try_park`.** Clearing after a successful park can eat the wake-up of a push that landed
   in between (the loom model `clearing_after_park_loses_a_wakeup` demonstrates the deadlock).
2. After any `reap` the consumer counts as **awake**: it must reach `try_park() == true` before it sleeps, or no push
   will wake it.
3. When `try_park` fails, reap again: nodes are waiting and their producers did not (and will not) notify.
4. Budget exhausted: leave the signal set (level-triggered pollers re-run you), or, if your signal is consumed on wait
   (edge-triggered, a thread that blocks in `read`), schedule another turn yourself.
5. One consumer only. `reap`, `try_park` and the cursor are single-consumer.
6. The stack starts parked: the very first push notifies.

### Bounded intake that may refuse: `GkParkingQueue`

```rust
use adaptif_gatotkaca_utils::{GkParkingQueue, GkQueueFull, TreiberNode, TreiberStackIterator};
use std::ptr::NonNull;
use std::sync::atomic::AtomicPtr;
# struct Job { next: AtomicPtr<Job>, id: u64 }
# impl TreiberNode for Job {
#     type Value = u64;
#     fn next(&self) -> &AtomicPtr<Self> { &self.next }
#     fn value(&self) -> &u64 { &self.id }
# }

let queue = GkParkingQueue::<Job>::new(2);
let mut refused = 0;
for id in 0..3 {
    let job = NonNull::from(Box::leak(Box::new(Job { next: AtomicPtr::default(), id })));
    // Safety: fresh node in no other queue. On Err we still own it.
    match unsafe { queue.try_push(job) } {
        Ok(_wake) => {} // `true`: notify the consumer, exactly as with GkParkingStack
        Err(GkQueueFull) => {
            refused += 1; // e.g. answer 503
            drop(unsafe { Box::from_raw(job.as_ptr()) });
        }
    }
}
assert_eq!(refused, 1);
// Consumer: reaping does NOT free capacity; release once done with the nodes.
let head = queue.reap().unwrap();
let (oldest, _, count) = Job::reverse_in_place(head.as_ptr());
for job in unsafe { TreiberStackIterator::from_head(oldest) } {
    drop(unsafe { Box::from_raw(job) });
}
queue.release(count);
assert!(queue.is_empty() && queue.try_park());
```

The limit is approximate under a race: the count can briefly reach `limit` plus the number of threads pushing at that
moment, but a push is never admitted unless the count was below `limit`. Release exactly what was admitted: releasing
more is a bug (debug builds assert).

### Values between threads: `GkTreiberChannel`

```rust
use adaptif_gatotkaca_utils::GkTreiberChannel;
use std::thread;

let channel = GkTreiberChannel::<String>::new(); // `new_bounded()` / `with_config(..)` for limits and tuning
let mut rx = channel.receiver().unwrap(); // exactly one receiver
let mut tx = channel.sender().unwrap(); // one sender per producing thread (movable, not shared)
let t = thread::spawn(move || tx.send("hi".to_string()).unwrap());
assert_eq!(rx.recv().unwrap(), "hi");
t.join().unwrap();
```

- `send` returns the value back (`Err(value)`) if the receiver is gone. `recv` fails with `DISCONNECTED` once every
  sender is gone and nothing is left.
- `Ok` from a send means received **or dropped**, not received. If the receiver is dropped, every value whose send
  returned `Ok` is dropped by the time that send and the receiver's drop have both returned, even while its sender
  lives (so a reply handle inside it is released). Values that are refused come back untouched. Don't let a value's
  `Drop` panic: the rest of its chain (values taken together from one sender) is then leaked, never dropped.
- For async receivers use `GkTreiberChannel<T, GkTaskWaker>` and `rx.recv_async().await` (or `poll_recv`).
- The send that wakes the receiver runs `GkWaker::unpark` (for `GkTaskWaker`, the executor's `wake()`) on the sender's
  thread. It may take long or panic: `poll_recv` never waits for it, and the channel works afterwards. A panic leaves
  the send (its value **was** sent: don't send it again) or the sender's drop.
- Writing a `GkWaker`: `prepare`, `register` and `park` never overlap each other, and `prepare` and `register` never
  overlap an `unpark`. A `GkAsyncWaker::unpark` must do nothing but wake the registered task: while one `unpark` runs,
  the channel wakes the task of a newer poll directly, without `register` or `unpark`.
- `GkRegionMemory` lets a channel allocate from memory you mapped yourself (huge pages, shared mappings). It takes a
  small spin lock, but only on slow paths: creating and freeing a sender's memory, and overflow nodes. A receive
  that frees a dropped sender's memory, `poll_recv` included, takes that lock too.

### Worker pools: `GkTreiberMpmc`

Producers take a lane (`queue.lane()`, one per producing thread, at most `max_lanes`), push intrusive jobs (from
`Box`, or from a `GkTreiberPool` so producers don't allocate either) with `unsafe lane.push(NonNull<N>)`; workers
call `queue.try_reap()` and iterate the returned chain. The queue never parks: your pool does. Handshake: a producer
runs `fence(SeqCst)` after its push, then a relaxed load of the pool's sleeper count; a worker records itself there,
runs `fence(SeqCst)`, then re-checks `has_work()` before parking. While `shared_chains() > 0`, park with a timeout of
about `rescue_after` so stalled chains get rescued. At shutdown, `drain` takes every unrun job. Read the module docs
of `treiber_channel::mpmc` before writing the pool's park/wake handshake.

### Pooled jobs: `GkTreiberPool`

One thread owns the pool (`alloc` and `free` take `&mut`; the pool is `Send`, not `Sync`). Any thread gives a node
back by dropping its `GkPoolBox`. Jobs pushed into a queue travel as `GkPoolBox::into_raw` and come back with
`from_raw`, so the node type's `drop_node` is `drop(GkPoolBox::from_raw(..))`.

```rust
use adaptif_gatotkaca_utils::{GkPoolBox, GkTreiberPool, GkTreiberPoolConfig};
use adaptif_gatotkaca_utils::{GkTreiberPtr, GkTreiberStackIterator, TreiberNode};
use std::{ptr::NonNull, sync::atomic::AtomicPtr, thread};

struct Job {
    next: AtomicPtr<Job>,
    id: u64,
}

impl TreiberNode for Job {
    type Value = u64;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u64 {
        &self.id
    }
    // A node still queued when its stack, queue or iterator is dropped goes back to its pool.
    unsafe fn drop_node(ptr: *mut Self) {
        if let Some(job) = NonNull::new(ptr) {
            // Safety: every node pushed was `GkPoolBox::into_raw`, and the stack hands it back once.
            drop(unsafe { GkPoolBox::from_raw(job) });
        }
    }
}

let config = GkTreiberPoolConfig::DEFAULT.with_slab_nodes(64).with_grow_nodes(64);
let mut pool = GkTreiberPool::<Job>::with_config(config).unwrap();
let stack: AtomicPtr<Job> = GkTreiberPtr::new();
for id in 0..200 {
    // `Err(value)` only when bounded and every node is out, or when the memory refuses another block.
    let Ok(job) = pool.alloc(Job { next: AtomicPtr::default(), id }) else { panic!("no node") };
    stack.push_to_stack(GkPoolBox::into_raw(job).as_ptr());
}
assert_eq!(pool.allocated(), 256); // the slab of 64, grown three times by 64
let sum = thread::scope(|s| {
    // A consumer on another thread: each job it drops goes home with one compare-and-swap.
    s.spawn(|| {
        let mut sum = 0;
        for job in stack.reap_all().iterator() {
            // Safety: pushed as `GkPoolBox::into_raw`, reaped once.
            let job = unsafe { GkPoolBox::from_raw(NonNull::new(job).unwrap()) };
            sum += job.id;
        }
        sum
    })
    .join()
    .unwrap()
});
assert_eq!(sum, (0..200).sum::<u64>());
assert_eq!(pool.shrink(), 192); // after the burst: the grown blocks are all at home
let job = pool.alloc(Job { next: AtomicPtr::default(), id: 0 }).ok().unwrap();
pool.free(job); // on the owner's thread: no atomic operation
```

- `bounded` (`with_bounded(true)`): never grows; `alloc` hands the value back while all `slab_nodes` are out.
- Boxes may outlive the pool; whoever gives the last one back frees the memory. `GkPoolBox::new(value)` makes a box
  without a pool (its own heap block); it goes everywhere a pooled box goes.
- `from_raw` needs the pointer `into_raw` gave (or the copy a stack or queue hands back), never one made from a
  reference: the pool's header lies before the value.

### A call and its reply: the oneshot

`gk_oneshot()`, `gk_oneshot_with(payload)` and `GkTreiberPool::oneshot(payload)` (on a `GkOneshotPool`) make one
`GkOneshotNode` and return its ends. The `GkOneshotSender` carries the payload to whoever answers and sends the one
value; the `GkOneshotReceiver` stays with the caller. Through `GkTreiberChannel` the sender is the value sent; through
`GkTreiberMpmc` (or a parking stack) the node is the job: push `sender.into_raw()`, and the worker calls `from_raw`.

```rust
use adaptif_gatotkaca_utils::{GkOneshotNode, GkOneshotPool, GkOneshotSender, GkThreadWaiter, GkThreadWakeHandle};
use adaptif_gatotkaca_utils::{GkTreiberChannel, GkTreiberChannelError, GkTreiberMpmc, gk_oneshot};
use std::thread;

// Reply `u64`, woken through `GkThreadWakeHandle`, payload (the request) `u64`.
type Call = GkOneshotSender<u64, GkThreadWakeHandle, u64>;
let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new(); // a pooled call allocates nothing

// 1. Through the channel: the sender is the value.
let channel = GkTreiberChannel::<Call>::new();
let mut requests = channel.receiver().unwrap();
let mut tx = channel.sender().unwrap(); // before the server starts: with no sender, `recv` is DISCONNECTED
let server = thread::spawn(move || {
    while let Ok(call) = requests.recv() {
        let request = *call.payload();
        let _ = call.send(request + 1); // `Err(reply)`: the caller gave up
    }
});
let Ok((call, reply)) = pool.oneshot(41) else { panic!("no node") };
assert!(tx.send(call).is_ok());
assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(42));
drop(tx);
server.join().unwrap();

// 2. Through the job queue: the node is the job.
let queue = GkTreiberMpmc::<GkOneshotNode<u64, GkThreadWakeHandle, u64>>::new();
let mut lane = queue.lane().unwrap();
let Ok((call, reply)) = pool.oneshot(20) else { panic!("no node") };
// SAFETY: a node fresh from the pool, in no other queue; if never run, the queue's drop closes the call.
unsafe { lane.push(call.into_raw()) };
let worker = thread::spawn(move || loop {
    let Some(jobs) = queue.try_reap() else {
        thread::yield_now(); // a real pool parks: see "Worker pools"
        continue;
    };
    for job in jobs {
        // SAFETY: pushed as `into_raw` above, handed out once by the queue.
        let call = unsafe { GkOneshotSender::from_raw(job) };
        let request = *call.payload();
        let _ = call.send(request * 2);
    }
    return;
});
assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(40));
worker.join().unwrap();

// Every way a call can end without a reply is DISCONNECTED for the caller; a reply to a caller that left comes back.
let (tx, rx) = gk_oneshot::<u64, GkThreadWakeHandle>();
drop(tx);
assert_eq!(rx.recv(&mut GkThreadWaiter), Err(GkTreiberChannelError::DISCONNECTED));
let (tx, rx) = gk_oneshot::<u64, GkThreadWakeHandle>();
drop(rx);
assert!(tx.is_closed());
assert_eq!(tx.send(1), Err(1));
```

- Endings: `send` then receive: `Ok(())` / `Ok(value)`. Sender dropped, job never run (its queue dropped), sender
  never received (the channel's receiver dropped): the caller gets `DISCONNECTED`. Receiver dropped first: `send`
  returns `Err(value)`. Receiver dropped after the reply arrived: its drop drops the reply. `recv_timeout` gives
  `TIMEOUT` and may wait again.
- The receiver: `recv(&mut waiter)` (consumes it), `recv_timeout`, `try_recv` (never waits), and `.await` when
  `K = Waker` (`GkTaskThreadWaiter` lets an OS thread wait on the same type). After a value or `DISCONNECTED` it is
  spent and the node went home.
- The node goes home (pool or heap) when both ends are done, whichever end is last. Nodes outlive their pool.

### A waiter for your runtime

`GkWaiter` is how one context waits; `GkWakeHandle` is the owned value that wakes it. The context keeps the waiter
and gives away a handle per wait. The waiter below runs other jobs on its own thread while it waits, and one of them
answers; `std::thread::park` there would never return.

```rust
use adaptif_gatotkaca_utils::{GkOneshotSender, GkWaiter, GkWakeHandle, gk_dispatch, gk_oneshot};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

struct Woken(Arc<AtomicBool>);

impl GkWakeHandle for Woken {
    // Any thread, at most once; waking a context that no longer waits must be harmless.
    fn wake(self) {
        self.0.store(true, Ordering::Release);
    }
}

// The jobs of the loop: one variant per kind, stored inline, run by a `match` (no trait object).
gk_dispatch! {
    enum Job {
        fn run(self);
        Other => {},
        Reply { tx: GkOneshotSender<u64, Woken> } => tx.send(7).unwrap(),
    }
}

struct RunLoop {
    jobs: VecDeque<Job>,
    woken: Arc<AtomicBool>,
}

impl GkWaiter for RunLoop {
    type Handle = Woken;

    // Green threads: return what makes the current green thread runnable again (its id, the run queue).
    fn handle(&mut self) -> Woken {
        self.woken.store(false, Ordering::Relaxed);
        Woken(self.woken.clone())
    }

    // Green threads: switch to the scheduler until that handle was woken.
    // Rule: return at once after an earlier wake-up, or by itself in bounded time. Returning early is fine.
    fn wait(&mut self, _timeout: Option<Duration>) {
        while !self.woken.load(Ordering::Acquire) {
            let Some(job) = self.jobs.pop_front() else { return }; // nothing to run: the oneshot looks again
            job.run();
        }
    }
}

let (tx, rx) = gk_oneshot::<u64, Woken>();
let mut run_loop = RunLoop { jobs: VecDeque::new(), woken: Arc::default() };
run_loop.jobs.push_back(Job::Other); // other work
run_loop.jobs.push_back(Job::Reply { tx });
assert_eq!(rx.recv(&mut run_loop), Ok(7));
```

### Mixed jobs without trait objects: `gk_dispatch!`

`gk_dispatch!` turns cases into an enum (each case a variant whose named fields are what it captures) and writes one
method that matches on the variant and runs that case's body. Use it wherever a `Box<dyn Fn..>`, `&dyn Trait` or
`Arc<dyn Trait>` would hold values of several types: a run loop's queue, a value's drop action, a factory that
returns one of several allocators.

```rust
use adaptif_gatotkaca_utils::{GkPoolBox, GkTreiberPool, GkTreiberPtr, GkTreiberStackIterator, TreiberNode, gk_dispatch};
use std::{ptr::NonNull, sync::atomic::AtomicPtr};
# struct Job { next: AtomicPtr<Job>, id: u64 }
# impl TreiberNode for Job {
#     type Value = u64;
#     fn next(&self) -> &AtomicPtr<Self> { &self.next }
#     fn value(&self) -> &u64 { &self.id }
#     unsafe fn drop_node(ptr: *mut Self) {
#         if let Some(job) = NonNull::new(ptr) { drop(unsafe { GkPoolBox::from_raw(job) }) }
#     }
# }

gk_dispatch! {
    /// Where a producer takes its nodes from. `&mut self`: called once per job.
    enum Source {
        fn node(&mut self, id: u64) -> GkPoolBox<Job>;
        /// The producer's own pool: no allocation once warm.
        Pool { pool: GkTreiberPool<Job> } => match pool.alloc(Job { next: AtomicPtr::default(), id }) {
            Ok(job) => job,
            // All nodes out: one from the heap, which goes everywhere a pooled one goes.
            Err(job) => GkPoolBox::new(job),
        },
        /// The heap, for a producer that sends rarely.
        Heap => GkPoolBox::new(Job { next: AtomicPtr::default(), id }),
    }
}

let stack: AtomicPtr<Job> = GkTreiberPtr::new();
let mut sources = [Source::Pool { pool: GkTreiberPool::new() }, Source::Heap];
for id in 0..4 {
    let job = sources[id as usize % 2].node(id);
    stack.push_to_stack(GkPoolBox::into_raw(job).as_ptr());
}
// Safety: every node was pushed as `GkPoolBox::into_raw`, and the reap hands each out once.
let back = |j: *mut Job| unsafe { GkPoolBox::from_raw(NonNull::new(j).unwrap()) };
let ids: Vec<u64> = stack.reap_all().iterator().map(|j| back(j).id).collect();
assert_eq!(ids, [0, 1, 2, 3]);
```

- Receiver `self` (a job that runs once; fields are moved out), `&self` or `&mut self` (fields borrowed); then any
  `name: Type` arguments, and an optional `-> Ret`. The method has the enum's visibility.
- Attributes and doc comments are forwarded to the enum, the method and each variant. Parameters go in `<..>`, their
  bounds in `where` (one trait path per predicate: `where T: Copy, T: Send`).
- A comma after every case, also after a `{ .. }` body. At least one case; named fields only (no tuple variants).
- A `?` or `return` in a body returns from the method. The enum is `Send`/`Sync` exactly when its fields are.
- One type per call site needs no macro: take a generic or `impl Trait` instead.

### A oneshot slot in a node of your own: `GkOneshotSlot`

`GkOneshotSlot<T, K>` is the state machine inside `GkOneshotNode`, for a node whose memory you manage. It owns no
memory and frees none: each side learns from its last call whether the memory is now its own. Every function takes
`*const Self` (the other side may free the slot as soon as a step is visible), so pass `&raw const (*node).slot`,
never a reference.

```rust
use adaptif_gatotkaca_utils::{GkOneshotSlot, GkThreadWaiter, GkThreadWakeHandle};
use std::thread;

struct Request {
    question: u64,
    answer: GkOneshotSlot<u64, GkThreadWakeHandle>,
}

/// The request's address, to cross threads; the slot says who may use it when.
struct Raw(*mut Request);
// SAFETY: the node is only used as the slot's roles allow (`u64` and the handle are `Send`).
unsafe impl Send for Raw {}
impl Raw {
    fn get(self) -> *mut Request {
        self.0
    }
}

fn answer(raw: Raw) {
    let request = raw.get();
    // SAFETY: valid until this side completes; the completing side reads the question before that.
    let question = unsafe { (*request).question };
    // SAFETY: the one completing side, once.
    match unsafe { GkOneshotSlot::complete(&raw const (*request).answer, question + 1) } {
        // Delivered: the waiting side frees the request; don't touch it again.
        Ok(()) => {}
        // SAFETY: abandoned first, so the memory is this side's, and nothing else uses it.
        Err(_) => drop(unsafe { Box::from_raw(request) }),
    }
}

// A call answered on another thread: the waiting side frees after `Ok` (or DISCONNECTED).
let request = Box::into_raw(Box::new(Request { question: 41, answer: GkOneshotSlot::new() }));
let server = thread::spawn({
    let raw = Raw(request);
    move || answer(raw)
});
// SAFETY: the one waiting side; it takes once.
let got = unsafe { GkOneshotSlot::wait(&raw const (*request).answer, &mut GkThreadWaiter, None) };
assert_eq!(got, Ok(42));
// SAFETY: after `Ok` the memory is the waiting side's, and the completing side is done with it.
drop(unsafe { Box::from_raw(request) });
server.join().unwrap();

// The waiting side gives up first: `abandon` says the completing side frees.
let request = Box::into_raw(Box::new(Request { question: 1, answer: GkOneshotSlot::new() }));
// SAFETY: the one waiting side, once, and nothing after it.
let left = unsafe { GkOneshotSlot::abandon(&raw const (*request).answer) };
assert!(left.completer_owns && left.value.is_none());
answer(Raw(request)); // `complete` returns `Err`: `answer` frees the request
```

Who frees the memory, after each answer:

| Call | Returns | The memory is then |
|---|---|---|
| `complete(value)` | `Ok(())` | the waiting side's (it may already be freed: don't touch the slot) |
| `complete(value)` | `Err(value)` | the completing side's (the waiting side abandoned) |
| `close()` | `true` / `false` | the waiting side's / the completing side's |
| `try_take`, `wait`, `poll_take` | a value or `DISCONNECTED` | the waiting side's |
| `try_take`, `wait`, `poll_take` | `Ok(None)`, `TIMEOUT`, `Pending` | nobody's yet: the call is still open |
| `abandon()` | `completer_owns: true` | the completing side's, when its `complete` / `close` returns `Err` / `false` |
| `abandon()` | `completer_owns: false` | the waiting side's (the answer had come; `value` holds a reply not taken) |

### `GkRefCounted` and `FastU64Map`

- `unsafe GkRefCounted::new(ptr)` takes ownership and **sets** the count to 1. Pass a pointer no other handle manages,
  from `Box::into_raw` unless `release` is overridden. `into_raw`/`from_raw` round-trip one handle without touching
  the count. There is no `DerefMut`: use `get_mut` (only handle) or put atomics/locks inside `T`; `as_mut` is
  `unsafe` (you guarantee no other access).
- `FastU64Map` uses the key as its own hash: perfect for sequential or random ids, wrong for keys an attacker chooses.

## Safety rules

| Rule | If broken |
|---|---|
| A node is in at most one stack/queue at a time | chain corruption, nodes lost or run twice |
| Don't touch a node after pushing it, until a consumer gives it back | data race / use-after-free (the consumer may free or reuse it at once) |
| Payload written before the push | consumer reads stale or torn data |
| Single consumer for `reap`/`try_park`/`release` and for a `GkTreiberChannel` receiver | lost nodes, broken park state |
| Allocation matches `drop_node` / `release` (Box by default) | wrong deallocator, UB |
| Nodes still queued when a stack/iterator/queue is dropped are freed with `drop_node`: make it correct for your nodes (refcounted objects must decrement, not `Box::from_raw`), or drain first | double free or leak |
| `TreiberStackIterator::from_head` only on a chain you own (reaped, or from `into_remaining`) | data race |
| Follow a freshly reaped chain with `TreiberStackIterator` or after `reverse_in_place`, not with your own `next` loop | a link may be a copy of a pointer to a freed node (use after free by the language's rules) |
| Clear a level-triggered signal *before* `try_park` | lost wake-up, consumer sleeps forever |
| `GkPoolBox::from_raw` only on a pointer from `GkPoolBox::into_raw` (or its copy handed back by a stack or queue), once; never one made from a reference | the pool's header is out of the pointer's reach: undefined behaviour |
| One completing side and one waiting side per `GkOneshotSlot` | a value written or taken twice |
| After `complete` returned `Ok`, `close` returned `true` or `abandon` returned `completer_owns`, don't touch the slot | use after free |
| A `GkWaiter::wait` returns at once after an earlier wake-up, or by itself in bounded time | the wait never ends |
| Never rely on `is_empty`, `is_parked`, `len` for correctness | they are `Relaxed` hints: use `reap` to see data |
| `unsafe` calls need a `// SAFETY:` comment stating which of the above holds | review cannot check your reasoning |

## Progress guarantees

| Operation | Guarantee |
|---|---|
| push / `push_chain` / `try_push` (all stacks and queues) | lock-free (CAS retry loop under contention) |
| `reap`, `reap_all`, `try_park`, `release` | wait-free |
| `GkTreiberChannel::send` (unbounded) | lock-free; a bounded channel waits only when all of the sender's nodes are in flight |
| `GkTreiberChannel::recv`, `recv_timeout` | block (by design) through their `GkWaker`; while a sender is still inside `unpark`, they spin and yield instead, and still see jobs, the disconnect and the deadline. `try_recv` never blocks |
| `GkTreiberChannel::poll_recv`, `recv_async` | never wait for a sender's wake-up, also while it is inside `unpark` or after it panicked there; no allocation besides the clone of the task's `Waker`. With `GkRegionMemory`, freeing a dropped sender's memory takes the region's spin lock, which a sender holds briefly while it is created, grows or is dropped |
| dropping the receiver | takes each list with one swap and never waits for a sender's send or wake-up; runs the `Drop` of the values it did not hand out. It frees memory too, so with `GkRegionMemory` it takes the same spin lock |
| `GkTreiberMpmc` push / `try_reap` | never wait, never allocate |
| `GkRegionMemory` allocation | spin lock, slow paths only |
| `GkTreiberPool::alloc` / `free` | never wait; `alloc` allocates only to grow (and takes the inbox with one swap when its private list is empty) |
| giving a `GkPoolBox` back from another thread (its drop) | lock-free (CAS retry loop) |
| `GkOneshotSender::send` | never waits for the receiver; runs the handle's `wake` (user code) on the sender's thread |
| `GkOneshotReceiver::recv`, `recv_timeout` | block through their `GkWaiter`, after a few spin steps; besides that, spin only while the sender is between taking the handle and publishing the value (a few instructions, no user code) |
| `GkOneshotReceiver::try_recv`, `poll` (`.await`) | never wait |

## Testing your integration

- **Miri** (UB, data races, leaks) on small workloads: `cargo +nightly miri test`. Shrink thread and item counts under
  `cfg(miri)`, as this crate's own tests do. Use `MIRIFLAGS="-Zmiri-many-seeds=0..8"` to try more schedules.
  Don't set `-Zmiri-strict-provenance` for code that runs the stacks, the parking types, `GkTreiberMpmc` or
  `GkTreiberChannel`: they make the pointers of their links again from exposed addresses, which that flag refuses.
  `-Zmiri-permissive-provenance` silences Miri's warning about it.
- **loom** for your own consumer protocol: build with `RUSTFLAGS="--cfg gk_loom"`. That switches this crate's parking
  types to loom atomics (and pulls in `loom`), so loom explores their interleavings together with yours. Use
  `loom::sync`/`loom::thread`/`loom::cell::UnsafeCell` in the model and put payloads in a loom `UnsafeCell` so missing
  synchronisation is reported. A lost wake-up shows up as a loom deadlock. See `tests/loom_parking.rs` in the
  repository for a complete model, including a deliberately wrong one.
- `--cfg gk_loom` switches `GkTreiberPool` and the oneshot (`GkOneshotSlot`, its node and ends) to loom atomics too.
  A waiter in a model is `GkThreadWaiter` (it parks through loom's threads there) or one built on loom's `Mutex`
  and `Condvar`; see `tests/loom_oneshot.rs` and `tests/loom_pool.rs`.
- A loom deadlock aborts the process while unwinding, so `#[should_panic]` cannot test a "must fail" model; run it in a
  child process (see `clearing_after_park_loses_a_wakeup`).

## Working on this crate

- MSRV 1.85 (`rust-version`), edition 2024. Formatting: `rustfmt.toml` (edition 2024, 140 columns,
  `use_small_heuristics = "Max"`, the same file as gatotkaca-python), `.editorconfig` for other files, LF enforced by
  `.gitattributes`. rustfmt does not wrap comments or strings: keep them within 140 columns by hand (Markdown within 120).
- Tasks live in the `Justfile` (install `just`; run `just --list`). Run `just` recipes, not the raw cargo commands:
  - `just fmt` formats; `just check` is the fast gate (fmt check, clippy with and without `gk_loom`).
  - `just test`, `just loom`, `just doc`, `just msrv` (needs the 1.85 toolchain), `just publish-dry`, `just bench-rust`.
  - `just miri` (nightly) is kept out of `verify` because it is slow; run it when you touch the atomic protocols.
  - `just verify` is the single gate before declaring work done: `check test loom doc msrv publish-dry`. Run `just miri`
    as well for changes to the stack, parking, publish, iterator, MPMC or channel code. Its suites take your
    `MIRIFLAGS`, for example `-Zmiri-many-seeds=0..4` (not `-Zmiri-strict-provenance`: see above); its last line, the
    forced interleavings, sets its own and fails if no test ran.
  - Recipes set `RUSTC_WRAPPER=sccache` and `mold` only when installed; loom and miri use their own `CARGO_TARGET_DIR`.

- New atomic protocol code: put a loom model in `tests/` and, if it needs loom atomics inside the crate, import them
  through the `cfg(gk_loom)` switch (as `src/treiber_parking.rs` and `src/treiber_channel` do), never `cfg(loom)`
  (dependencies react to it). Then the models run the code that ships (`tests/loom_channel.rs`); a copy of the
  protocol is only for variants that must fail (`tests/loom_channel_park.rs`).
- `GkTreiberChannel`'s wakers are shared as `src/treiber_channel/wake_slot.rs` describes. Read its ownership table
  before you change anything there. User code (`unpark`, `register`, `wake`, a value's `Drop`) may take any time, panic
  or come back into the channel: never call it half-way through a state change, and never wait for it in `poll_recv`.
- Use `SeqCst` fences, not `SeqCst` accesses, for a store-then-load handshake: loom treats the accesses as `AcqRel`.
- A push that writes the loaded head into a link and then swaps the head with a compare-and-swap leaves a link that
  is good for its address only, whenever a second thread can also push there and nodes are freed: expose the node
  that becomes the head (`treiber_stack::expose`) and make the link again where it is followed
  (`treiber_stack::remade`). After a compare-and-swap that claims a pointer, use the pointer it returns, not the one
  loaded before. Loom can't see either fault; add a forced interleaving to `src/reused_address_tests.rs` (a pause
  between the load and the swap, the address freed and reused meanwhile), which `just miri` runs (the module is
  compiled under Miri only). Give its nodes the alignment the others there have, so Miri hands the freed address out
  again, and show that it fails without the fix. Call `treiber_stack::reverse_chain`, not the trait's
  `reverse_in_place`, which a node type can override.
- The auto traits of the public types are pinned in `tests/auto_traits.rs`. A private field can change them.
- A function after whose last step the other side may free the object takes `*const Self`, never `&self`
  (`GkOneshotSlot`, the pool's give-back): a reference argument must stay valid until the function returns.
- `just loom` and `just miri` list their test files by name: a new test file is added to the recipe.
- Every public item has a doc comment; every `unsafe fn` has `# Safety`; every `unsafe` block says why it holds.
- **No `dyn`, anywhere**: not in `src/`, tests, benches, nor the Rust examples of README.md and AGENTS.md. Several
  types in one place: `gk_dispatch!` (`src/dispatch.rs`; a `macro_rules!` macro of this crate, so it ships with it and
  needs no macro crate of its own). One type per call site: a generic or `impl Trait`. The one exception is a value
  whose type std's own signature imposes, the payload of `catch_unwind`: name it through `std::thread::Result`
  (`GkFirstPanic` does), never by spelling the trait object. `just check` fails on the word `dyn` in Rust files and in
  the fenced code of the two Markdown files; prose may name it. Extend `gk_dispatch!` (with a test in
  `tests/dispatch.rs`) rather than write a trait object when it lacks a shape you need.
- Record changes in `CHANGELOG.md` under the next version; bump `version` in `Cargo.toml` and the README's install
  line together.
