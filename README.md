# adaptif-gatotkaca-utils

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-utils.svg)](https://crates.io/crates/adaptif-gatotkaca-utils)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-utils/badge.svg)](https://docs.rs/adaptif-gatotkaca-utils)

Low-level building blocks used by the adaptif-gatotkaca transport system,
developed by [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).

| Module | What it provides |
| --- | --- |
| `fast_hashmap` | `FastU64Map<V>`: a `HashMap<u64, V>` that uses the key as its own hash (no SipHash). |
| `refcounted` | `GkRefCounted<T>`: an `Arc`-like pointer whose reference count lives inside `T` (`GkIntrinsicRefCounted`). |
| `treiber_stack` | Lock-free Treiber stack helpers on `AtomicPtr`, FIFO/LIFO iterators, and a bounded `TreiberQueue`. |
| `treiber_parking` | `GkParkingStack` / bounded `GkParkingQueue`: Treiber stacks that tell producers when the single consumer is asleep, so it is woken once per sleep. |
| `treiber_channel` | `GkTreiberChannel`: a many-producer, one-consumer channel. `GkTreiberMpmc`: a many-producer, many-consumer job queue for thread pools. `GkTreiberPool`: a pool of nodes for intrusive jobs. `gk_oneshot` / `GkOneshotNode`: a oneshot whose node is the job, so the sender waits on what it sent. |
| `dispatch` | `gk_dispatch!`: jobs of several kinds in one queue or field, as an enum whose method runs each case directly. The crate uses it instead of trait objects. |

## Installation

```toml
[dependencies]
adaptif-gatotkaca-utils = "0.18"
```

The crate re-exports its dependencies, `crossbeam_utils` and `nohash_hasher`,
so you can use them without adding them to your own `Cargo.toml`. This also
guarantees you get the same versions the public types use:

```rust
use adaptif_gatotkaca_utils::crossbeam_utils::CachePadded;
use adaptif_gatotkaca_utils::nohash_hasher::IsEnabled;

let padded = CachePadded::new(1u64);
assert_eq!(*padded, 1);
fn takes_key<K: IsEnabled>(_: K) {}
takes_key(5u64);
```

## FastU64Map

A `HashMap<u64, V>` that uses each key as its own hash, so there is no SipHash
cost on every lookup. It derefs to the inner `HashMap`, so all the usual
methods work.

Use it when keys are already spread out (IDs, counters, row IDs). Don't use it
with keys an attacker can choose, because it gives no HashDoS protection.

```rust
use adaptif_gatotkaca_utils::FastU64Map;

let mut sessions = FastU64Map::with_capacity(1024);
sessions.insert(1001, "alice");
sessions.insert(1002, "bob");

assert_eq!(sessions.get(&1001), Some(&"alice"));
sessions.remove(&1002);

for (id, name) in &sessions {
    println!("{id} -> {name}");
}

// Get the plain HashMap back if you need it.
let inner = sessions.into_inner();
assert_eq!(inner.len(), 1);
```

## GkRefCounted

An `Arc`-like pointer whose reference count is a field inside your own type.
A handle is a single pointer, and you can turn it into a raw pointer and back
(for example to pass it through a C API or an atomic) without extra allocation.

Steps:

1. Add a counter field (usually `AtomicU32`) to your type.
2. Implement `GkIntrinsicRefCounted` for it.
3. Allocate the object with `Box::into_raw` and wrap it with
   `unsafe { GkRefCounted::new(ptr) }`. The count starts at 1.
4. `clone()` adds a reference, and dropping a handle removes one. The last
   handle calls `release`, which by default drops the object and frees it with
   `Box`.

`GkRefCounted<T>` is `Send` and `Sync` only when `T` is both, like `Arc`. It
has no `DerefMut`, so safe code can never get two `&mut` to the same object.

```rust
use std::sync::atomic::{AtomicU32, Ordering};
use adaptif_gatotkaca_utils::{GkIntrinsicRefCounted, GkRefCounted};

struct Connection {
    ref_count: AtomicU32,
    id: u64,
}

impl GkIntrinsicRefCounted for Connection {
    fn set_ref_count(&self, val: u32, ordering: Ordering) {
        self.ref_count.store(val, ordering)
    }
    fn inc_ref_count(&self, ordering: Ordering) -> u32 {
        self.ref_count.fetch_add(1, ordering)
    }
    fn dec_ref_count(&self, ordering: Ordering) -> u32 {
        self.ref_count.fetch_sub(1, ordering)
    }
    fn get_ref_count(&self, ordering: Ordering) -> u32 {
        self.ref_count.load(ordering)
    }
}

// The pointer must come from Box::into_raw, because the last handle frees it with Box.
let raw = Box::into_raw(Box::new(Connection { ref_count: AtomicU32::new(0), id: 7 }));
// Safety: `raw` is a fresh Box pointer that no other GkRefCounted manages.
let mut conn = unsafe { GkRefCounted::new(raw) };

// You hold the only handle, so safe mutable access is allowed.
GkRefCounted::get_mut(&mut conn).unwrap().id = 7;

// Share it with another thread.
let for_thread = conn.clone();
assert_eq!(conn.get_ref_count(Ordering::Relaxed), 2);
std::thread::spawn(move || {
    assert_eq!(for_thread.id, 7);
})
.join()
.unwrap();
assert_eq!(conn.get_ref_count(Ordering::Relaxed), 1);

// Round-trip through a raw pointer without changing the count.
let ptr = conn.into_raw();
// Safety: `ptr` came from `into_raw`, so the count already includes this handle.
let conn = unsafe { GkRefCounted::from_raw(ptr) };
assert_eq!(conn.id, 7);
// `conn` is the last handle, so dropping it frees the Connection.
```

### Mutable access

- `GkRefCounted::get_mut(&mut handle)` returns `Some(&mut T)` only when this is
  the only handle, like `Arc::get_mut`. It is safe.
- For state that many handles change, put atomics or a lock inside `T`.
- `unsafe { handle.as_mut() }` skips the check. Use it only when you can
  guarantee nothing else touches the object while the reference is alive.

### Custom release (arenas, slabs)

By default the last handle frees the object with `Box`. If your objects live in
an arena or slab, override `release` so the memory goes back where it came from:

```rust
use std::sync::atomic::{AtomicU32, Ordering};
use adaptif_gatotkaca_utils::{GkIntrinsicRefCounted, GkRefCounted};

struct Header {
    ref_count: AtomicU32,
}

impl GkIntrinsicRefCounted for Header {
    fn set_ref_count(&self, val: u32, ordering: Ordering) {
        self.ref_count.store(val, ordering)
    }
    fn inc_ref_count(&self, ordering: Ordering) -> u32 {
        self.ref_count.fetch_add(1, ordering)
    }
    fn dec_ref_count(&self, ordering: Ordering) -> u32 {
        self.ref_count.fetch_sub(1, ordering)
    }
    fn get_ref_count(&self, ordering: Ordering) -> u32 {
        self.ref_count.load(ordering)
    }

    // Called once, by the last handle. Do not use `ptr` afterwards.
    unsafe fn release(ptr: *mut Self) {
        // Run the destructor, then give the slot back to your arena here,
        // for example `arena.free(ptr)`. This sketch only runs the destructor.
        unsafe { std::ptr::drop_in_place(ptr) };
    }
}

// The slot lives outside Box (here: leaked, standing in for arena memory).
let slot: &'static mut Header = Box::leak(Box::new(Header { ref_count: AtomicU32::new(0) }));
// Safety: the slot is valid, and `release` does not free it with Box.
let handle = unsafe { GkRefCounted::new(slot) };
drop(handle); // calls Header::release
```

## Treiber stack and TreiberQueue

A lock-free stack where each node holds its own `next` pointer. Many threads
can push at once. A consumer takes the whole stack with one atomic swap
(`reap_all`) and then walks the nodes with no further atomic operations.
Nodes are never popped one at a time, so a head that goes away and comes back
at the same address still leaves a correct chain (no ABA problem), without
hazard pointers, epochs or tags. Walk a reaped chain with the iterators or
reverse it with `TreiberNode::reverse_in_place` first, not with your own loop
over `next`: a link is good for its address only (the node it was copied from
may have been freed and another one pushed at that address), and those two
make the pointer again from it. That uses
exposed provenance, so Miri's `-Zmiri-strict-provenance` can't be used on code
that runs the stacks, the parking types, `GkTreiberMpmc` or the channel.

Steps:

1. Add a `next: AtomicPtr<Self>` field to your node type.
2. Implement `TreiberNode` for it.
3. Push nodes allocated with `Box::into_raw`.
4. Reap, then iterate. Each yielded pointer is yours: turn it back into a
   `Box` with `Box::from_raw`. Nodes left over when the iterator is dropped are
   freed for you with `TreiberNode::drop_node`.

### When it breaks

`push_to_stack`, `push_chain` and `TreiberQueue::push` are not marked `unsafe`, but they
dereference the pointer you give them. They cause undefined behaviour if:

- the pointer is null, dangling or misaligned,
- the node is already in a stack or queue (its `next` is overwritten, which
  corrupts the chain),
- any node of a `push_chain` chain has one of these problems,
- you free or change the node while it is still in the stack or queue.

When `push` returns `false` the node was not added, so you still own it and
must free it yourself.

### Bounded queue with many producers

`TreiberQueue` adds an approximate size limit. `push` returns `false` when the
queue is full; the node was not pushed and you still own it.

The limit is approximate: while several threads push at once, the count can
briefly reach `limit` plus the number of pushing threads before the rejected
pushes subtract again. A node is never pushed unless the count was below the
limit when it was checked.

```rust
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::AtomicPtr;
use adaptif_gatotkaca_utils::{GkTreiberStackIterator, TreiberNode, TreiberQueue};

struct Job {
    next: AtomicPtr<Job>,
    value: u64,
}

impl TreiberNode for Job {
    type Value = u64;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u64 {
        &self.value
    }
}

fn new_job(value: u64) -> *mut Job {
    Box::into_raw(Box::new(Job { next: AtomicPtr::new(ptr::null_mut()), value }))
}

let queue = Arc::new(TreiberQueue::<Job>::new(1024));

// Four producer threads push 100 jobs each.
let producers: Vec<_> = (0..4)
    .map(|t| {
        let queue = Arc::clone(&queue);
        std::thread::spawn(move || {
            for i in 0..100 {
                let job = new_job(t * 100 + i);
                if !queue.push(job) {
                    // Full: the job was not pushed, so free it ourselves.
                    drop(unsafe { Box::from_raw(job) });
                }
            }
        })
    })
    .collect();
for p in producers {
    p.join().unwrap();
}
assert_eq!(queue.len(), 400);

// Consumer: take everything in one swap. The count resets to 0.
let chain = queue.reap_all();
let mut total = 0;
for job in chain.iterator() {
    // `iterator()` gives oldest first; `reversed_iterator()` gives newest first.
    let job = unsafe { Box::from_raw(job) };
    total += *job.value();
}
assert_eq!(total, (0..400).sum::<u64>());
assert!(queue.is_empty());
```

### Pushing a batch with one CAS

`push_chain` publishes several nodes at once: other threads see all of them or
none, and they stay contiguous and in order. `TreiberNode::link_chain` builds
the chain from nodes given oldest first.

```rust
use std::ptr;
use std::sync::atomic::AtomicPtr;
use adaptif_gatotkaca_utils::{GkTreiberPtr, GkTreiberStackIterator, TreiberNode};

struct Msg {
    next: AtomicPtr<Msg>,
    id: u32,
}

impl TreiberNode for Msg {
    type Value = u32;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u32 {
        &self.id
    }
}

let stack: AtomicPtr<Msg> = AtomicPtr::new(ptr::null_mut());
let batch = (1..=3).map(|id| {
    Box::into_raw(Box::new(Msg { next: AtomicPtr::new(ptr::null_mut()), id }))
});

// Oldest first in, one CAS out.
let (first, last) = Msg::link_chain(batch).unwrap();
stack.push_chain(first, last);

let ids: Vec<u32> = stack
    .reap_all()
    .iterator() // oldest first
    .map(|p| unsafe { Box::from_raw(p) }.id)
    .collect();
assert_eq!(ids, [1, 2, 3]);
```

`push_chain` has the same rules as `push_to_stack` for every node in the chain.

### Contention

Pushes back off with a short spin after a failed compare-and-swap (they never
yield to the OS). `reap_all` on an empty stack or queue only does a load, so a
consumer that polls often does not slow the producers down. In `TreiberQueue`,
the head and the counter sit on separate cache lines.

If several consumers share the queue, or you need an exact count, use
`reap_all_raw()` instead. It leaves the count alone; subtract from
`grab_counter()` as you consume items.

### Plain stack on an `AtomicPtr`

Without a limit, use the `GkTreiberPtr` methods directly on an `AtomicPtr`:

```rust
use std::ptr;
use std::sync::atomic::AtomicPtr;
use adaptif_gatotkaca_utils::{GkTreiberPtr, GkTreiberStackIterator, TreiberNode};

// Same Job type as above.
struct Job {
    next: AtomicPtr<Job>,
    value: u64,
}

impl TreiberNode for Job {
    type Value = u64;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u64 {
        &self.value
    }
}

fn new_job(value: u64) -> *mut Job {
    Box::into_raw(Box::new(Job { next: AtomicPtr::new(ptr::null_mut()), value }))
}

let stack: AtomicPtr<Job> = AtomicPtr::new(ptr::null_mut());
stack.push_to_stack(new_job(1));
stack.push_to_stack(new_job(2));
stack.push_to_stack(new_job(3));

let newest_first: Vec<u64> = stack
    .reap_all()
    .reversed_iterator()
    .map(|job| unsafe { Box::from_raw(job) }.value)
    .collect();
assert_eq!(newest_first, [3, 2, 1]);
assert!(stack.is_empty());
```

## GkParkingStack and GkParkingQueue

A Treiber stack whose head also records whether the single consumer is asleep, so producers wake it **once per
sleep** instead of once per push. Built for event-loop consumers woken through an eventfd or a semaphore: while the
consumer is busy draining, pushes cost one compare-and-swap and no system call.

The head is `PARKED` (consumer asleep), null (consumer awake, nothing queued) or the newest node.

- `push` (one compare-and-swap) returns `true` when it replaced `PARKED`: the caller must wake the consumer.
- `reap` takes every queued node with one swap, newest first. Afterwards the consumer counts as awake.
- `try_park` (null to `PARKED`) puts the consumer to sleep, or fails if nodes arrived since the last reap.

The stack starts parked. A consumer with a level-triggered signal (eventfd, semaphore count) must **clear the signal
before `try_park`**, never after: clearing after a successful park can swallow a wake-up.

```rust
use adaptif_gatotkaca_utils::{GkParkingStack, TreiberNode, TreiberStackIterator};
use std::ptr::{self, NonNull};
use std::sync::atomic::AtomicPtr;

struct Job {
    next: AtomicPtr<Job>,
    id: u32,
}

impl TreiberNode for Job {
    type Value = u32;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u32 {
        &self.id
    }
}

let stack = GkParkingStack::<Job>::new();
let job = |id| NonNull::from(Box::leak(Box::new(Job { next: AtomicPtr::new(ptr::null_mut()), id })));

// Producers. Safety: each job is ours and in no stack.
assert!(unsafe { stack.push(job(1)) }, "the consumer starts parked: wake it");
assert!(!unsafe { stack.push(job(2)) }, "a wake-up is already on its way");

// Consumer: drain in push order.
let head = stack.reap().unwrap();
let (oldest, _, _) = Job::reverse_in_place(head.as_ptr());
let ids: Vec<u32> = unsafe { TreiberStackIterator::from_head(oldest) }
    .map(|j| unsafe { Box::from_raw(j) }.id)
    .collect();
assert_eq!(ids, [1, 2]);

// Nothing left: clear the wake-up signal, then park.
assert!(stack.reap().is_none());
assert!(stack.try_park());
assert!(unsafe { stack.push(job(3)) }, "parked again: the next push wakes it");
# drop(stack); // frees job 3 with `TreiberNode::drop_node`
```

`GkParkingQueue` adds a limit for work that may be refused (an HTTP server answering 503), with the
`TreiberQueue` admission counter. `try_push` returns `Err(GkQueueFull)` and leaves the node with the caller when full.
The count is of nodes admitted and not yet released: the consumer calls `release(n)` when it is done with them, so
the limit stays exact across reaps.

```rust
use adaptif_gatotkaca_utils::{GkParkingQueue, GkQueueFull, TreiberNode};
use std::ptr::{self, NonNull};
use std::sync::atomic::AtomicPtr;

struct Req {
    next: AtomicPtr<Req>,
}

impl TreiberNode for Req {
    type Value = ();
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &() {
        &()
    }
}

let q = GkParkingQueue::<Req>::new(1);
let req = || NonNull::from(Box::leak(Box::new(Req { next: AtomicPtr::new(ptr::null_mut()) })));

assert_eq!(unsafe { q.try_push(req()) }, Ok(true));
let refused = req();
assert_eq!(unsafe { q.try_push(refused) }, Err(GkQueueFull)); // still ours
drop(unsafe { Box::from_raw(refused.as_ptr()) });

let head = q.reap().unwrap();
drop(unsafe { Box::from_raw(head.as_ptr()) });
q.release(1);
assert!(q.is_empty());
```

`TreiberStackIterator::into_remaining` lets a consumer with a budget stop after `n` nodes and keep the rest of the
chain for its next turn (resume with `TreiberStackIterator::from_head`).

The protocol is checked by loom models (`tests/loom_parking.rs`), including a deliberately wrong consumer that clears
its signal after parking, which loom must report as a deadlock:

```sh
RUSTFLAGS="--cfg gk_loom" cargo test --release --test loom_parking
cargo +nightly miri test --test treiber_parking
```

## GkTreiberChannel

A many-producer, one-consumer channel built from one Treiber stack set per producing thread. Each producer owns a
`GkSender` with its own pre-allocated pool of job nodes, so a warm sender never allocates and producers never touch each
other's cache lines. The receiver works in laps over the producers: it takes one producer's outbox with a single swap
(an empty outbox costs only a load), hands its jobs out in order (FIFO per producer, unspecified between producers) and
moves on to the next; chains are never joined or walked to find a tail. `recv` moves the value out to the receiver, which
owns and drops it; the emptied nodes go back to their sender in batches, ready for the next job. A node is just a link
and the payload (16 bytes for a `u64`): the receiver knows whose chain it is draining, so the return batch is a slice of
the chain itself and costs nothing per node.

```rust
use adaptif_gatotkaca_utils::GkTreiberChannel;
use std::thread;

let channel = GkTreiberChannel::<u64>::new();
let mut receiver = channel.receiver().unwrap();

let producers: Vec<_> = (0..4u64)
    .map(|id| {
        let mut sender = channel.sender().unwrap(); // one per producing thread
        thread::spawn(move || {
            for i in 0..100 {
                sender.send(id * 1000 + i).unwrap();
            }
        })
    })
    .collect();

let mut received = 0;
while let Ok(value) = receiver.recv() {
    let _value: u64 = value; // the receiver owns the value; its node is already on its way home
    received += 1;
}
for producer in producers {
    producer.join().unwrap();
}
assert_eq!(received, 400);
```

`GkTreiberChannel::new_bounded()` caps each sender at `GK_SLAB_NODES` (4096) jobs not yet received: `send` then waits for
the receiver, and `try_send` returns `GkTrySendError::Full`. An unbounded sender that runs out of nodes grows by a whole
chunk of `GK_GROW_NODES` (4096) nodes in one allocation and keeps it until it is dropped; `GkSender::shrink()` frees the
chunks whose nodes are all back home. `GkTreiberChannel::with_config(GkTreiberChannelConfig)` sets the slab size, chunk
size, receiver spin, return batch, bound, `single_producer` (a 1:1 channel) and `lifo`; every field defaults to its
`GK_*` constant. The receiver spins briefly, then sleeps; the first producer to find it asleep wakes it. Whether it
sleeps is kept in the outbox heads (a parked marker, as in `GkParkingStack`), so a send is one `Release`
compare-and-swap and, besides the head, reads only a flag that changes once (the receiver is gone); only the send that
replaces a marker looks for the sleeping receiver. When the receiver looks for jobs it reads one cache line per
sender: the outbox head and the link to the next sender sit side by side. `recv_timeout(Duration::MAX)`, or any
timeout too long to add to the clock, waits without a limit, as `recv` does.

Dropping the receiver closes the channel: it drops the values it has not handed out and puts a closed marker in every
outbox. A send that overlaps the drop is either before the marker (`Ok`, and the drop frees its value) or after it
(`Closed`, with the value handed back). So once a send that returned `Ok` and the receiver's drop have both returned,
the value was received or dropped, even while its sender lives. `Ok` does not mean that the value was received.

Memory: about 65 KiB per sender while idle (4096 16-byte nodes), 15.7 bytes per queued `u64` against crossbeam's 16.3.

`lifo` is for work that needs no ordering: the receiver skips the reverse that makes each producer's chain oldest-first
and hands it out newest-first. That is the fastest mode with any number of producers (see the benchmark). A `lifo`
receiver that catches up with its producers paces its next take with a bounded `Backoff::spin` (under a microsecond),
so batches build up instead of a cache-line tug of war; idle receivers never wait, so latency is unchanged.

Need more throughput? Raise `slab_nodes` (`GkTreiberChannelConfig::DEFAULT.with_slab_nodes(65_536)`): each sender then
has more jobs in flight before it waits or grows, at the cost of memory per sender.

Two hooks, both type parameters with defaults (`GkTreiberChannel<T, W = GkThreadWaker, M = GkHeapMemory>`):

- `GkWaker` (`prepare`, `park`, `unpark`): how the receiver sleeps and is woken. The default uses `std::thread::park`;
  a thread pool or runtime supplies its own through `receiver_with_waker`. With `GkTaskWaker`, `recv_async().await`
  and `poll_recv` receive from async code on tokio or any other executor. `poll_recv` never waits for a sender's
  wake-up, even if one is still inside `unpark` (an executor's `wake()`) for an earlier poll: the channel then keeps
  the new task's waker itself and wakes it directly, without `unpark`. A wake-up that panics leaves the channel
  working. (With `GkRegionMemory`, a poll that frees a dropped sender's memory takes the region's spin lock, which a
  sender holds briefly while it is created, grows or is dropped.)
  The blocking receives can't sleep while an `unpark` is still running; they look for jobs, the disconnect and their
  deadline in a loop until it returns.
- `GkChannelMemory` (`allocate`, `deallocate`): where the channel allocates. `GkTreiberChannel::with_memory(config,
  memory)` with `GkRegionMemory::new(base, len)` puts many channels in a region you map yourself.

### Benchmark

Throughput in millions of `u64` messages per second, with the default configuration (4096-node slab, 4096-node growth
chunks), 500,000 messages per producer, one receiver draining until every sender is gone; each cell is the median of 4
runs that each take the median of 5. Measured on
an Apple M3 (4 performance + 4 efficiency cores), so from 4 producers up some threads run on efficiency cores.

| Producers | treiber | treiber 1:1 | treiber bounded | treiber lifo | crossbeam unbounded | crossbeam bounded(4096) | std mpsc |
|---|---|---|---|---|---|---|---|
| 1 | 276 | 280 | 126 | 332 | 99 | 110 | 107 |
| 2 | 284 | – | 206 | 450 | 119 | 130 | 46 |
| 3 | 276 | – | 212 | 434 | 126 | 77 | 49 |
| 4 | 271 | – | 213 | 417 | 127 | 54 | 13 |
| 5 | 267 | – | 215 | 409 | 123 | 40 | 18 |
| 6 | 267 | – | 216 | 409 | 111 | 23 | 16 |

- `treiber`: `GkTreiberChannel::new()` (unbounded). `treiber 1:1`: `single_producer`, measured with one producer only.
  `treiber bounded`: `new_bounded()`, 4096 jobs per sender; crossbeam's bound of 4096 is for the whole channel.
  `treiber lifo`: `with_lifo(true)`, unbounded.
- Parked markers (0.17) mostly help one producer, whose sends used to pay a `SeqCst` compare-and-swap and a `SeqCst`
  load of the waiter. Against 0.16 in alternating runs on the same machine: treiber 261 to 276, 1:1 264 to 280,
  bounded 80 to 126, lifo 102 to 332. With 2 to 6 producers FIFO and bounded are unchanged (within 2%) and lifo is
  1 to 2.5% lower. The 1-producer rows are also steadier: 274 to 282 across runs, where 0.16 measured 107 to 264.
- Ping-pong round trip (send one value, wait for the echo), in microseconds: treiber p50 0.3 / p99 0.4 (1:1 0.4 / 0.4,
  lifo 0.2 / 0.4, unchanged by parked markers), crossbeam unbounded 0.2 / 0.8, crossbeam bounded 0.2 / 0.2, std mpsc
  1.9 / 3.9.
- A bigger slab is faster: with `slab_nodes(65_536)`, bounded treiber measured 232 to 274 across 1 to 6 producers.

The tests in `tests/treiber_channel*.rs` cover ordering, wakeups, bounds, drops and leaks. The measurements
`tests/bench_treiber_channel.rs` and `tests/bench_treiber_channel_memory.rs` compare it with `crossbeam_channel` and
`std::sync::mpsc`; run them with `cargo test --release --test bench_treiber_channel -- --ignored --nocapture`.

## GkTreiberMpmc

A many-producer, many-consumer job queue for a thread pool fed by a few long-lived runtime threads. Each producer
takes a lane (`queue.lane()`) and pushes into it; a worker reaps a whole lane at once with `queue.try_reap()`, with no
registration and no state of its own, and runs the chain it gets.

- **Intrusive jobs.** The job type implements `TreiberNode` and links through its own `next` field, so the queue never
  allocates per job. The jobs themselves come from `Box` (what the default `drop_node` frees) or from a
  `GkTreiberPool` (below), which spares the producer an allocation per job too. Jobs still queued when the last
  handle drops are freed with `TreiberNode::drop_node`.
- **One swap per reap.** A lane is one cache line: a Treiber stack and two counters. A reap takes the stack with one
  swap (an empty lane costs a load) and reverses it, so a chain runs oldest first.
- **A blocked worker holds nothing.** The reaping worker keeps the first job and publishes the rest in a chain slot
  (`max_chains`, 64 by default), then takes its jobs from there one at a time: a compare-and-swap and a store on a
  cache line nobody else touches while it works. If its first job stays the same for `rescue_after` (50 µs by
  default), the worker is stuck (in `fsync`, a DNS lookup) and an idle worker takes the chain over; the old owner stops
  at its next take. The owner pays nothing for this check, and idle workers look at the slots at most every
  `rescue_after / 2`. Each `GkMpmcChain` yields the jobs of one reap, oldest first; dropping it never loses a job.
- **Unbounded.** `push` never fails, waits or allocates.
- **No parking inside.** The pool decides who sleeps. `push` publishes the job with a `SeqCst` compare-and-swap before
  it returns; follow it with `fence(SeqCst)` and a relaxed load of the pool's state word, and have a worker record
  itself in that word and run `fence(SeqCst)` before its last `has_work()` re-check (one load per lane), and no
  wake-up is lost. A `SeqCst` read-modify-write on the word on both sides works too, but measured 15 to 25% slower
  with 2 or 4 producers (see the parking pool benchmark below). Shared chains have owners, so they do not
  count as work; but nothing signals when an owner blocks, so while `shared_chains() > 0` a worker should park with a
  timeout of about `rescue_after`.
- **Ranking and fairness.** Each push stores the lane's push count (one relaxed store) and each reap adds the chain
  length to its taken count; `try_reap` reaps the lane with the largest backlog first. Every 16th call per thread it
  looks for stalled chains before the lanes, so jobs behind a blocked worker are not starved by fresh ones.
- **Lanes are never freed** while the queue lives (`max_lanes`, 32 by default), so workers scan them while runtimes
  come and go. A dropped lane is reused by the next `lane()` call. `lane.drain(f)` takes back what workers have not
  reaped (for a producer that sees the pool shut down); `queue.drain(f)` takes every lane and chain slot.

```rust
use adaptif_gatotkaca_utils::{GkTreiberMpmc, TreiberNode};
use std::{ptr::NonNull, sync::atomic::AtomicPtr, thread};

struct Task {
    next: AtomicPtr<Task>,
    id: u64,
}

impl TreiberNode for Task {
    type Value = u64;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u64 {
        &self.id
    }
}

let queue = GkTreiberMpmc::<Task>::new();
let mut lane = queue.lane().unwrap(); // one per runtime thread
for id in 0..100 {
    let task = Box::into_raw(Box::new(Task { next: AtomicPtr::default(), id }));
    // Safety: a fresh task in no other queue; freed with `Box` if never run.
    unsafe { lane.push(NonNull::new(task).unwrap()) };
}
let workers: Vec<_> = (0..4)
    .map(|_| {
        let queue = queue.clone();
        thread::spawn(move || {
            let mut done = 0;
            while let Some(chain) = queue.try_reap() {
                for task in chain {
                    // Safety: the task is ours now.
                    drop(unsafe { Box::from_raw(task.as_ptr()) });
                    done += 1;
                }
            }
            done
        })
    })
    .collect();
let done: u64 = workers.into_iter().map(|w| w.join().unwrap()).sum();
assert_eq!(done, 100);
```

Measured on an 8-core Apple Silicon machine (P producers, C workers). `reap-only` is `max_chains(0)`: each worker
keeps its whole reap. Treiber and the crossbeam-deque workers spin on their queue; crossbeam channel workers use
`recv`; `cb deque` is tokio's model (the injector plus a FIFO deque per worker, filled with `steal_batch_and_pop`).

Blocking jobs, 20,000 per producer, one in 500 sleeping 1 ms (an `fsync` stand-in), wall time in ms:

| P × C | treiber | reap-only | cb channel | cb injector | cb deque | ideal |
| --- | --- | --- | --- | --- | --- | --- |
| 1 × 4 | 15.9 | 21.6 | 14.6 | 14.2 | 14.1 | 10.0 |
| 2 × 8 | 16.5 | 50.6 | 14.1 | 14.2 | 14.0 | 10.0 |
| 4 × 8 | 30.5 | 57.0 | 28.2 | 27.6 | 27.4 | 20.0 |

Empty jobs, millions per second:

| P × C | 1 × 2 | 1 × 4 | 1 × 8 | 2 × 2 | 2 × 4 | 2 × 8 | 4 × 2 | 4 × 4 | 4 × 8 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| treiber | 16.8 | 17.7 | 6.9 | 14.4 | 9.3 | 6.2 | 12.7 | 11.5 | 8.9 |
| reap-only | 21.0 | 21.3 | 11.0 | 11.6 | 15.8 | 10.4 | 19.4 | 17.6 | 6.3 |
| cb channel | 7.6 | 5.7 | 2.4 | 6.8 | 5.7 | 2.2 | 6.7 | 5.8 | 2.3 |
| cb injector | 7.6 | 5.7 | 2.2 | 7.0 | 5.6 | 2.3 | 6.3 | 5.6 | 2.3 |
| cb deque | 11.1 | 6.4 | 2.5 | 9.2 | 6.3 | 2.4 | 9.1 | 6.4 | 2.4 |

The rescue delay costs the jobs behind a blocked worker about `rescue_after` (treiber against crossbeam in the first
table); sharing chains costs some throughput against `reap-only` on empty jobs, mostly from rescues of owners the OS
descheduled (these spinning benchmark workers are never parked). Treiber's empty-job numbers vary about ±20% between
runs. At 8 workers the machine is oversubscribed (8 workers plus the producers on 8 cores).

A pool that parks its workers, as the "No parking inside" item describes (`bench_mpmc_parking`): workers spin briefly,
then announce themselves on the pool's state word, re-check `has_work()` and park; a producer checks the state word
after each push and unparks one sleeper. `rmw` checks with a `SeqCst` `fetch_add(0)`; `fence` with
`fence(SeqCst)` and a relaxed load (the worker runs a `SeqCst` fence after announcing). `cb channel` workers block in
`recv`. Empty jobs, millions per second, median of 3 runs that each take the median of 5:

| P × C | rmw | fence | cb channel |
| --- | --- | --- | --- |
| 1 × 2 | 6.9 | 6.8 | 7.3 |
| 1 × 4 | 5.2 | 5.1 | 5.3 |
| 2 × 4 | 14.3 | 16.9 | 5.3 |
| 4 × 4 | 17.3 | 21.7 | 5.6 |

Bursts of 16 jobs, 50 µs apart, push-to-run latency p50 / p99 in µs, for `rmw`, `fence` and `cb channel`: 1 × 2 about
5.1 / 6.5 for all three; 2 × 4 4.4 / 6.4, 4.5 / 6.4, 4.0 / 6.1; 4 × 4 6.2 / 10.1, 6.1 / 10.4, 7.7 / 71. Latency is
the wake-up itself (`unpark` to running, 4 to 6 µs); the handshake changes only throughput. A temporary variant with
no fence at all (relaxed load, workers parking with a 1 ms timeout to survive lost wake-ups) measured within run
noise of `fence`, so a lane-level parked marker, as in `GkParkingStack`, would save little more.

The tests are in `tests/treiber_mpmc.rs` (they also run under Miri); the measurements are
`cargo test --release --test bench_treiber_mpmc -- --ignored --nocapture --test-threads 1`.

## GkTreiberPool

A pool of nodes for intrusive jobs, so a job costs no allocation. One thread owns the pool and allocates from it
with no atomic operation; any thread gives a node back with one compare-and-swap, which dropping the node does. Nodes
may outlive the pool: its memory is freed when the owner and every node are gone.

`alloc` hands out a `GkPoolBox<N>`, an owning pointer like `Box`. For a queue, `GkPoolBox::into_raw` turns it into the
node pointer that `GkTreiberMpmc`, the parking stacks and the plain stacks take, and `GkPoolBox::from_raw` turns the
pointer they hand back into a box again. So the job type's `drop_node` is `drop(GkPoolBox::from_raw(..))`:

```rust
use adaptif_gatotkaca_utils::{GkPoolBox, GkTreiberMpmc, GkTreiberPool, TreiberNode};
use std::{ptr::NonNull, sync::atomic::AtomicPtr, thread};

struct Task {
    next: AtomicPtr<Task>,
    id: u64,
}

impl TreiberNode for Task {
    type Value = u64;
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &u64 {
        &self.id
    }
    // A task still queued when its queue is dropped goes back to its pool, not to `Box`.
    unsafe fn drop_node(ptr: *mut Self) {
        if let Some(task) = NonNull::new(ptr) {
            // Safety: every task in the queue was pushed as `GkPoolBox::into_raw`, and the queue hands it back once.
            drop(unsafe { GkPoolBox::from_raw(task) });
        }
    }
}

// The producer: one pool and one lane, both its own.
let queue = GkTreiberMpmc::<Task>::new();
let mut pool = GkTreiberPool::<Task>::new();
let mut lane = queue.lane().unwrap();
for id in 0..100 {
    let Ok(task) = pool.alloc(Task { next: AtomicPtr::default(), id }) else { panic!("no memory for another block") };
    // Safety: a fresh node in no other queue; `drop_node` sends it home if it is never run.
    unsafe { lane.push(GkPoolBox::into_raw(task)) };
}
// A worker runs each task and drops it: the node goes home from the worker's thread.
let worker = thread::spawn(move || {
    let mut sum = 0;
    while let Some(chain) = queue.try_reap() {
        for task in chain {
            // Safety: pushed as `GkPoolBox::into_raw` above, handed out once by the queue.
            let task = unsafe { GkPoolBox::from_raw(task) };
            sum += task.id;
        }
    }
    sum
});
assert_eq!(worker.join().unwrap(), (0..100).sum::<u64>());
assert_eq!(pool.shrink(), 0); // nothing grown: the first block (1024 nodes by default) held every task
```

- **Bounded or growing.** `GkTreiberPool::with_config(GkTreiberPoolConfig)`: the pool starts with one block of
  `slab_nodes` (`GK_POOL_SLAB_NODES`, 1024) and grows by blocks of `grow_nodes` (`GK_POOL_GROW_NODES`, 1024). With
  `bounded`, it never grows: `alloc` hands the value back (`Err(value)`) while every node is out.
- **`shrink`** frees the grown blocks whose nodes are all at home, and returns how many nodes that freed. It walks
  the nodes at home: call it at the end of a burst, not on a hot path. The first block stays.
- **`free` on the owner's thread** takes a node back with no atomic operation; a box of another pool or of the heap
  goes to its own home, as if it were dropped. `GkPoolBox::into_inner` moves the value out and sends the node home.
- **`GkPoolBox::new(value)`** makes a box without a pool, from the heap. It works everywhere a pooled box does.
- **`GkPoolBox::from_raw` takes a pointer from `into_raw`**, or the copy of one that this crate's stacks and queues
  hand back, once. Not a pointer made from a reference (`NonNull::from(&*node)`): the pool's header lies before the
  value, out of that pointer's reach.
- `GkTreiberPool::with_memory(config, memory)` allocates the blocks from a `GkChannelMemory`, as the channel does.

## Oneshot: waiting for the reply to a job

A call sends a request and waits for its one reply. Here the node that carries the request out is also where the
reply comes back: `gk_oneshot()`, `gk_oneshot_with(payload)` and `GkTreiberPool::oneshot(payload)` make one
`GkOneshotNode` and hand out its two ends. The `GkOneshotSender` goes to whoever answers, with the payload (the
request) in it; it sends the one value. The `GkOneshotReceiver` stays with the caller, which waits on the node it sent.
From a pool (`GkOneshotPool`) a call allocates nothing, and the node goes home once both ends are done with it.

A call through `GkTreiberChannel`: the sender is the value sent. A server answers each request with the request plus
one.

```rust
use adaptif_gatotkaca_utils::{GkOneshotPool, GkOneshotSender, GkThreadWaiter, GkThreadWakeHandle, GkTreiberChannel};
use std::thread;

// The reply type, the handle that wakes the caller, the request type.
type Call = GkOneshotSender<u64, GkThreadWakeHandle, u64>;

let channel = GkTreiberChannel::<Call>::new();
let mut requests = channel.receiver().unwrap();
let mut sender = channel.sender().unwrap(); // before the server starts: with no sender, `recv` is `DISCONNECTED`
let server = thread::spawn(move || {
    // Ends when every sender of the channel is gone.
    while let Ok(call) = requests.recv() {
        let request = *call.payload();
        let _ = call.send(request + 1); // `Err(reply)`: the caller gave up
    }
});
let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
for request in 0..3 {
    let Ok((call, reply)) = pool.oneshot(request) else { panic!("no memory for another block") };
    assert!(sender.send(call).is_ok());
    assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(request + 1)); // this thread sleeps until the reply
}
drop(sender);
server.join().unwrap();
```

A call through `GkTreiberMpmc`: the node is the job. `GkOneshotNode` is a `TreiberNode`, so `into_raw` gives the
pointer to push, and a worker turns it back into the sender with `from_raw`.

```rust
use adaptif_gatotkaca_utils::{GkOneshotNode, GkOneshotPool, GkOneshotSender, GkThreadWaiter, GkThreadWakeHandle};
use adaptif_gatotkaca_utils::GkTreiberMpmc;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::thread;

type Job = GkOneshotNode<u64, GkThreadWakeHandle, u64>;

let queue = GkTreiberMpmc::<Job>::new();
let mut lane = queue.lane().unwrap();
let mut pool = GkOneshotPool::<u64, GkThreadWakeHandle, u64>::new();
let answered = Arc::new(AtomicUsize::new(0));
let workers: Vec<_> = (0..2)
    .map(|_| {
        let (queue, answered) = (queue.clone(), answered.clone());
        thread::spawn(move || {
            while answered.load(Ordering::Relaxed) < 8 {
                let Some(jobs) = queue.try_reap() else {
                    thread::yield_now(); // a real pool parks its workers (see `GkTreiberMpmc`)
                    continue;
                };
                for job in jobs {
                    // Safety: pushed as `GkOneshotSender::into_raw` below, handed out once by the queue.
                    let call = unsafe { GkOneshotSender::from_raw(job) };
                    let request = *call.payload();
                    let _ = call.send(request * 2);
                    answered.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
    })
    .collect();
let mut replies = Vec::new();
for request in 0..8 {
    let Ok((call, reply)) = pool.oneshot(request) else { panic!("no memory for another block") };
    // Safety: a node fresh from the pool, in no other queue; if it is never run, its queue's drop closes the call.
    unsafe { lane.push(call.into_raw()) };
    replies.push(reply);
}
for (request, reply) in (0..8).zip(replies) {
    assert_eq!(reply.recv(&mut GkThreadWaiter), Ok(request * 2));
}
for worker in workers {
    worker.join().unwrap();
}
```

How a call ends, and what each side sees:

| How it ends | The sender | The receiver |
|---|---|---|
| `send(value)`, then the receiver receives | `Ok(())` | `Ok(value)` |
| the sender is dropped without sending | - | `Err(DISCONNECTED)` |
| the receiver is dropped first | `send` returns `Err(value)`, the value handed back; `is_closed()` is true | - |
| the receiver is dropped after the reply arrived | `Ok(())` | - (its drop drops the reply) |
| the job is never run: its queue is dropped with it | closed by `TreiberNode::drop_node` | `Err(DISCONNECTED)` |
| the sender is never received: the channel's receiver is dropped with it | dropped with the channel's values | `Err(DISCONNECTED)` |
| `recv_timeout` runs out | - | `Err(TIMEOUT)`; it may wait again |

The receiver has `recv(&mut waiter)` (blocks; consumes the receiver), `recv_timeout(&mut waiter, timeout)`,
`try_recv()` (never waits: `Ok(None)` if not yet), and, when its handle is a `Waker`, `.await`. After it returned a
value or `DISCONNECTED` it is spent, and the node went home.

### Waiting on something other than a thread

What wakes the caller is a type parameter of the oneshot, `K: GkWakeHandle`; how it waits is the `GkWaiter` passed
to `recv`. The waiting context keeps its waiter and gives away an owned handle, so nothing is shared while a wake-up
runs.

`GkWaiter`, how one context waits:

- An OS thread, a green thread, or a loop that runs other work meanwhile. The context never shares its waiter.
- `handle()` makes a handle for the wait that follows; the oneshot hands it to the other side.
- `wait(timeout)` suspends the context until that handle was woken, or the timeout passed.
- A wake-up that came before `wait` must end it at once (as `std::thread::park` does), or `wait` must return by
  itself within a bounded time. It may return early: the oneshot looks again.
- `GkThreadWaiter` parks the OS thread; its handle is `GkThreadWakeHandle`.

`GkWakeHandle`, what wakes it:

- An owned value, `Send + 'static`, made for one wait.
- `wake(self)` ends the wait of the context it was made for, now or the next time it waits.
- It is woken at most once, on any thread, or never: then it is dropped, on any thread.
- Waking a context that no longer waits must be harmless.
- `std::task::Waker` is one: with `K = Waker` the receiver is a `Future`.

With `K = Waker` an async task receives with `.await`, and `GkTaskThreadWaiter` lets an OS thread wait on the same
type, so one oneshot type serves threads and tasks:

```rust
use adaptif_gatotkaca_utils::{GkTaskThreadWaiter, gk_oneshot};
use std::{task::Waker, thread};

let runtime = tokio::runtime::Runtime::new().unwrap();
let (tx, rx) = gk_oneshot::<u64, Waker>();
let sender = thread::spawn(move || tx.send(7));
assert_eq!(runtime.block_on(async { rx.await }), Ok(7)); // an async task
sender.join().unwrap().unwrap();

let (tx, rx) = gk_oneshot::<u64, Waker>();
let sender = thread::spawn(move || tx.send(8));
assert_eq!(rx.recv(&mut GkTaskThreadWaiter::new()), Ok(8)); // an OS thread
sender.join().unwrap().unwrap();
```

A green-thread runtime implements the two traits: `handle` returns what makes the current green thread runnable
again (its id and a reference to the run queue), and `wait` switches to the scheduler until that happened. A run
loop on one OS thread works the same way: here waiting means running other jobs until the handle sets a flag, and
one of those jobs is the one that answers. A `thread::park` here would sleep forever. The jobs are a `gk_dispatch!`
enum (see [gk_dispatch](#gk_dispatch-jobs-of-several-kinds-without-trait-objects)): stored inline in the queue, run
with a `match`.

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
    fn wake(self) {
        self.0.store(true, Ordering::Release);
    }
}

gk_dispatch! {
    /// A job of the run loop: other work, or the reply that ends the wait.
    enum Job {
        fn run(self);
        Print { text: &'static str } => println!("{text}"),
        Reply { tx: GkOneshotSender<String, Woken> } => tx.send("reply".to_string()).unwrap(),
    }
}

/// Waiting means running other jobs until the handle was woken.
struct RunLoop {
    jobs: VecDeque<Job>,
    woken: Arc<AtomicBool>,
}

impl GkWaiter for RunLoop {
    type Handle = Woken;

    fn handle(&mut self) -> Woken {
        self.woken.store(false, Ordering::Relaxed);
        Woken(self.woken.clone())
    }

    fn wait(&mut self, _timeout: Option<Duration>) {
        while !self.woken.load(Ordering::Acquire) {
            let Some(job) = self.jobs.pop_front() else { return }; // nothing to run: the oneshot looks again
            job.run();
        }
    }
}

let (tx, rx) = gk_oneshot::<String, Woken>();
let mut run_loop = RunLoop { jobs: VecDeque::new(), woken: Arc::default() };
run_loop.jobs.push_back(Job::Print { text: "other work" });
run_loop.jobs.push_back(Job::Reply { tx });
assert_eq!(rx.recv(&mut run_loop).unwrap(), "reply");
```

`GkOneshotSlot<T, K>`, the state machine inside the node, is public too, for a node of your own; see `AGENTS.md` and
the API docs.

### Benchmark

Measured on an AMD Ryzen 5 4600G (6 cores, 12 threads), Linux, release build, with
`cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1`. Each number is the
median of 5 rounds in one run; a latency is the round with the median p50.

Calls (a `u64` request, the reply is the request plus one; 100,000 calls per client), thousand calls per second, and
the round trip of one client in µs:

| contender | 1 client | 2 clients | 4 clients | 1 client p50 / p99 / max |
|---|---|---|---|---|
| treiber + pooled | 1533.8 | 4769.2 | 8625.0 | 0.6 / 1.1 / 21.2 |
| treiber + heap | 1691.1 | 3767.4 | 7195.9 | 0.6 / 1.1 / 35.8 |
| cb + bounded(1) | 703.0 | 1185.0 | 1779.7 | 0.9 / 8.4 / 318.3 |
| std + sync(1) | 125.0 | 280.0 | 449.4 | 7.8 / 10.4 / 39.8 |
| mpmc + pooled | 1740.4 | 3682.4 | 5894.2 | 0.5 / 1.0 / 18.6 |
| cb workers | 799.0 | 1593.2 | 3049.8 | 0.8 / 4.4 / 35.5 |

- `treiber + pooled`: a `GkTreiberChannel` of `GkOneshotSender`s to one server thread, the reply on a node of the
  client's `GkOneshotPool`, waited for with `GkThreadWaiter`. `treiber + heap`: the same with `gk_oneshot_with` (a
  node from the heap per call).
- `cb + bounded(1)`: a `crossbeam_channel::unbounded` of `(u64, Sender<u64>)` with a new `bounded(1)` per call.
  `std + sync(1)`: `std::sync::mpsc::channel` with a new `sync_channel(1)` per call.
- `mpmc + pooled`: the pooled node pushed as a job of `GkTreiberMpmc` (a lane per client), 4 workers spinning on
  `try_reap`. `cb workers`: one `crossbeam_channel::unbounded` shared by 4 workers, a new `bounded(1)` per call.
- A pooled call is 2.2x to 4.8x crossbeam with a reply channel per call, and 12x to 19x `std`. Against a oneshot from
  the heap it is 1.2x to 1.3x with 2 and 4 clients, and 0.9x with one client (not diagnosed).

Pool nodes, 64-byte nodes, `GkTreiberPool` against `Box`:

| case | pool | Box | pool / Box |
|---|---|---|---|
| same thread: alloc + free, ns per pair | 3.37 | 9.98 | 0.34x |
| another thread frees (bounded pool of 4096, through `GkTreiberChannel`), M nodes/s | 24.89 | 6.37 | 3.90x |
| jobs: 2 producers (bounded pool of 4096 each), 4 workers on `GkTreiberMpmc`, M jobs/s | 39.44 | 12.45 | 3.17x |

`spin_polls` (`GkTreiberChannelConfig`), ping-pong round trip through an unbounded `GkTreiberChannel`, µs:

| spin_polls | p50 | p99 | max |
|---|---|---|---|
| 0 | 7.5 | 10.4 | 220.9 |
| 1 | 7.5 | 10.4 | 306.9 |
| 4 | 7.5 | 10.9 | 35.7 |
| 16 (`GK_SPIN_POLLS`, the default) | 0.7 | 1.2 | 30.3 |
| 64 | 0.7 | 1.1 | 35.9 |

With 0 to 4 polls the receiver parks before the reply comes and each round trip pays two wake-ups; from 16 it does
not. The tests are in `tests/treiber_pool.rs`, `tests/treiber_oneshot.rs` and `tests/treiber_oneshot_slot.rs` (they
also run under Miri), and the loom models in `tests/loom_pool.rs` and `tests/loom_oneshot.rs`.

## gk_dispatch: jobs of several kinds without trait objects

When values of different types must share one queue, field or return type (a run loop's jobs, what a value does
when it is dropped, one of several allocators), `gk_dispatch!` declares them as the cases of an enum and writes the
method that runs them: one `match`, a direct call per case, the job stored inline with no allocation and no vtable.
Each case lists what it captures as named fields; its body sees them, and the method's arguments, as variables.

```rust
use adaptif_gatotkaca_utils::gk_dispatch;
use std::{collections::VecDeque, sync::mpsc};

gk_dispatch! {
    /// What a worker can be asked to do.
    pub enum Task {
        fn run(self, total: &mut u64);
        Add { amount: u64 } => *total += amount,
        Report { to: mpsc::Sender<u64> } => to.send(*total).unwrap(),
        Reset => *total = 0,
    }
}

let (tx, rx) = mpsc::channel();
let mut queue = VecDeque::from([Task::Add { amount: 40 }, Task::Add { amount: 2 }]);
queue.extend([Task::Report { to: tx }, Task::Reset]);
let mut total = 0;
while let Some(task) = queue.pop_front() {
    task.run(&mut total);
}
assert_eq!((rx.recv().unwrap(), total), (42, 0));
```

- The method takes `self` (each case runs once and moves its fields out), `&self` or `&mut self` (called again and
  again: the fields are borrowed), then any arguments, and may return a value. Its visibility is the enum's.
- Attributes and doc comments are forwarded to the enum, the method and each variant. The enum may have parameters
  (`enum Cursor<'a, T> where T: Copy { .. }`), and gets `Send` and `Sync` from its fields.
- Put a comma after every case, also after a `{ .. }` body. At least one case; name the fields (no tuple variants).
- Where each call site has one concrete type, a generic parameter or `impl Trait` is simpler: the macro is for
  several types meeting in one place.

## Safety

`GkRefCounted`, the Treiber stack, `GkPoolBox`'s raw form and `GkOneshotSlot` work with raw pointers, and the
compiler can't check how you use them. You must:

- allocate objects with `Box::into_raw`, or override
  `GkIntrinsicRefCounted::release` if you allocate another way,
- allocate Treiber nodes with `Box::into_raw`, or override
  `TreiberNode::drop_node`,
- call `GkRefCounted::new` and `from_raw` (both `unsafe`) only with pointers that
  meet their `# Safety` docs,
- never push a node that is already in a stack,
- never use a pointer after the last handle or the consumer has freed it,
- call `GkPoolBox::from_raw` only on a pointer from `GkPoolBox::into_raw` (or its copy handed back by a stack or
  queue), once, never on one made from a reference: the pool's header is out of that pointer's reach,
- have one completing side and one waiting side per `GkOneshotSlot`,
- not touch a `GkOneshotSlot` after `complete` returned `Ok`, `close` returned `true` or `abandon` returned
  `completer_owns`: the other side may have freed it,
- make a `GkWaiter::wait` return at once after an earlier wake-up, or by itself in bounded time, or the wait never
  ends.

See the [API docs](https://docs.rs/adaptif-gatotkaca-utils) for details.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Copyright (c) 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
