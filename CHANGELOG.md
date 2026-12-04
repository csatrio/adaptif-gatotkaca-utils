# Changelog

## 0.18.1

- Added `gk_dispatch!`, a `macro_rules!` macro of this crate (no separate macro crate): it declares the cases of one
  operation as an enum, each case a variant whose named fields are what it captures, and writes the method that runs
  them, with one `match` and a direct call per case. Values of several types share a queue, a field or a return type
  without a trait object, a box or a vtable, and the enum lives inline. The method takes `self`, `&self` or
  `&mut self`, arguments, and a result; the enum may have parameters and `where` bounds; attributes and docs are
  forwarded. A wrong invocation is a `compile_error!` that says what was expected.
- No `dyn` in the crate: the run-loop examples of README.md and AGENTS.md, the tests and the benchmark use
  `gk_dispatch!`, and `GkTreiberChannel`'s drop keeps the first panic of a value's `Drop` as a `std::thread::Result`
  (unchanged behaviour). AGENTS.md states the rule, and `just check` runs a new `just no-dyn` that fails on `dyn` in
  Rust files and in the Markdown examples.

## 0.18.0

- Added the oneshot: `gk_oneshot()`, `gk_oneshot_with(payload)` and `GkTreiberPool::oneshot(payload)` make a
  `GkOneshotSender` and a `GkOneshotReceiver` on one `GkOneshotNode`, which carries the payload to whoever answers
  and has room for the answer. The node is a `TreiberNode`: push `sender.into_raw()` as a job of `GkTreiberMpmc`
  (or a parking stack), or send the `GkOneshotSender` as a value through `GkTreiberChannel`, and wait on the
  receiver: `recv(&mut waiter)` with any `GkWaiter`, `recv_timeout`, `try_recv`, or `.await` with `K = Waker`.
  A job never run, a value never received and a dropped sender all end the wait with `DISCONNECTED`; a send
  to a receiver that is gone hands the value back. From a pool a call allocates nothing, and the node goes home
  when both ends are done. A call (a `u64` sent through `GkTreiberChannel` to one server thread and answered on a
  pooled oneshot) takes 0.6 µs at the median and 1.1 µs at p99 on a Ryzen 5 4600G, and runs 1.5 M calls/s with
  one client and 8.6 M with four: 2.2x to 4.8x crossbeam with a `bounded(1)` reply channel per call (p99 8.4 µs),
  12x to 19x `std::sync::mpsc` with a `sync_channel(1)` per call. Against a oneshot from the heap, a pooled call
  runs 1.2x to 1.3x as many calls with two and four clients, and 0.9x with one.
- Added `GkWaiter` and `GkWakeHandle`: how the context that sent a job waits for its reply, and what wakes it. The
  waiting context gives away an owned handle and keeps the waiter, so nothing is shared while a wake-up runs.
  Shipped: `GkThreadWaiter` (an OS thread), `std::task::Waker` as a handle (async tasks), `GkTaskThreadWaiter` (a
  thread that waits with a `Waker`). A green-thread runtime implements the two traits.
- Added `GkOneshotSlot<T, K>`: the raw state machine of a oneshot, for a node of your own: one side completes it
  with a value (or closes it), the other takes the value, waits for it through a `GkWaiter`, polls for it, or
  abandons it. Each side learns from its last call whether the slot's memory is now its own.
- Added `GkTreiberPool<N, M>` and `GkPoolBox<N>`: a pool of nodes for intrusive jobs. One thread owns the pool and
  allocates from a private list with no atomic operation; any thread gives a node back with one compare-and-swap
  (dropping the box does it); `free` on the owner's thread needs none. It starts with one block of `slab_nodes`,
  grows by blocks of `grow_nodes` (or refuses, when `bounded`), and `shrink` frees the blocks whose nodes are all
  at home. Nodes may outlive the pool. `GkPoolBox::into_raw` / `from_raw` carry a node through `GkTreiberMpmc`,
  the parking stacks or a plain stack; `TreiberNode::drop_node` for such a node is `drop(GkPoolBox::from_raw(..))`.
  For a 64-byte node on a Ryzen 5 4600G: alloc and free on one thread take 3.4 ns against 10.0 ns for `Box`; a
  node freed on another thread (a bounded pool of 4096, through `GkTreiberChannel`) moves 25 M nodes/s against
  6.4 M for `Box` (3.9x); 2 producers and 4 workers on `GkTreiberMpmc` run 39 M jobs/s against 12 M (3.2x).
- The receiver reads one cache line per sender when it looks for jobs, not two: the link of its list of senders
  now sits beside the outbox head. Measured against 0.17.1 on a Ryzen 5 4600G
  (`oneshot-run/bench/02-channel-nodes.md`): no gain beyond the noise of the runs and no cost found. The one cell
  the measurement flagged, `treiber 1:1` with one producer (-13.8%), follows where the scheduler puts the two
  threads, as 0.17.1's own runs do. An idle sender still takes 64.8 KiB.
- `GkReceiver::recv_timeout` no longer panics for a timeout too long to add to the clock (`Duration::MAX`): it
  waits without a limit, as `std::sync::mpsc` does. Before, it panicked even when a value was ready.
- A channel or job queue with more than `isize::MAX` handles aborts the process, as `Arc` does. Before, the
  count could wrap on a 32-bit target (`mem::forget(channel.clone())` in a loop) and free the shared state under
  the other handles.
- Costs: code that does not use the new types runs 0.17.1's paths, apart from the receiver's walk of its senders
  (above) and one comparison per `clone` of a channel or job queue (the handle count). Against 0.17.1 on the Ryzen 5
  4600G, no cell of `bench_treiber_channel` is slower. In `bench_treiber_mpmc`, throughput with 2 producers and 4
  workers measured 13.6 and 13.6 M jobs/s against 16.0 and 14.0 in the two pairs, with its timed code unchanged;
  four more interleaved rounds overlap (0.17.1 14.0 to 16.3, 0.18.0 13.4 to 16.2), and in those rounds the cells
  of that table move by -13.5% to +15.4% between the two builds (`oneshot-run/bench/06-oneshot.md`). A pool node
  carries a header of at least 16 bytes before its value on 64-bit targets (its link and its pool), so `from_raw`
  needs the pointer `into_raw` gave.
- `just loom` runs the shipped pool and oneshot under loom: `tests/loom_pool.rs` (a return against the owner's
  take, two returns, returns against the pool's drop) and `tests/loom_oneshot.rs` (the slot's completion and close
  against a wait, a poll, a second poll and an abandon; the ends' send against the receive, the receiver's drop and
  the future, the sender's drop against the receive, both ends dropped, a node coming home while its pool is
  dropped). `just miri` runs `tests/treiber_pool.rs`, `tests/treiber_oneshot_slot.rs`, `tests/treiber_oneshot.rs`
  and `tests/treiber_channel_nodes.rs`, and a forced interleaving of a pool return over a block at a reused address
  (`src/reused_address_tests.rs`). Each part of the new protocols was removed or weakened in turn, and each change
  made a named test, model or Miri run fail. (Two orderings of the pool, made `Relaxed`, pass loom, which cannot
  tell them apart; Miri reports a data race.)

## 0.17.1

- `GkReceiver::poll_recv` (and `recv_async`) no longer waits for a sender's wake-up. (With `GkRegionMemory`, a poll
  that frees a dropped sender's memory still takes the region's spin lock, which a sender holds briefly while it is
  created, grows or is dropped.) A sender that wakes the receiver holds
  its one waker while it runs `GkWaker::unpark` (an executor's `wake()`). Until then, the next poll of an empty channel
  waited for the sender to give the waker back: for as long as `unpark` took, or, if `unpark` panicked, until another
  job arrived. Now the poll publishes a clone of the task's own `Waker`, in a task cell, and the sender that claims it
  wakes that task directly. A sender swaps the cell it claims for its own in one compare-and-swap, so the receiver
  always has a cell for its next sleep. While an `unpark` is still running, a custom `GkAsyncWaker` is therefore
  bypassed: neither its `register` nor its `unpark` is called for that sleep.
- An `unpark` that panics gives the waker back, so later polls, blocking receives and sends work. The panic still goes
  to the send (whose value was sent) or the sender's drop. `prepare`, `park` and `register` may panic too.
- `recv_timeout` keeps its deadline, and `recv` and `recv_timeout` see the disconnect, while a sender is still inside
  `unpark`; before, they only looked for jobs. Until it returns they can't sleep, as before.
- No value is stranded when the receiver is dropped. A send that overlapped the drop could return `Ok` with its value
  left in the outbox until its `GkSender` was dropped. Now the drop puts a closed marker in the registry and in every
  outbox, with the swap that takes what they hold, so a send or a new sender is either before it and handled by the
  drop, or refused (`Closed` with the value, or `CLOSED`). A send that returned `Ok` has its value received or dropped
  once it and the receiver's drop have both returned, even while its sender lives.
- A sender that is dropped while the receiver is being dropped no longer takes its own outbox. Nothing ordered its look
  at the outbox after the receiver's last change to it. The memory model allowed it to see an old job there, take the
  parked marker instead, and use that as a node (undefined behaviour). Loom found this; it has not been seen on real
  hardware. Now only the receiver's side takes jobs.
- A sender that woke a task through its task cell used the pointer it had loaded before it claimed the cell. In between,
  that cell could be freed with another sender and a new one allocated at the same address. The claim, which compares
  addresses, then succeeded, and the sender used a pointer to freed memory (undefined behaviour). It now uses the
  pointer the claim returns. Miri reproduces it when it is told to reuse freed addresses; it has not been seen on real
  hardware. `just miri` runs that interleaving.
- A new sender could leave a pointer to freed memory in the receiver's list of senders. It links itself to the newest
  registered sender before the compare-and-swap that registers it. In between, that sender could be retired and freed,
  and another one allocated at the same address and registered. The compare-and-swap then succeeded, and the receiver
  followed the old pointer (undefined behaviour). The receiver now makes each of these links again from its address
  (exposed provenance), so Miri's `-Zmiri-strict-provenance` can no longer be used on the channel. 0.17.0 has the same
  push. Miri reproduces it when it is told to reuse freed addresses; it has not been seen on real hardware.
- If there is no room for the receiver and the drop of the waker passed to `receiver_with_waker` panics, nothing is
  left behind any more: the receiver can be taken again, and no memory stays allocated.
- A push onto a Treiber stack could leave a link that pointed into freed memory: `push_to_stack` and `push_chain` on
  an `AtomicPtr`, `TreiberQueue::push`, `GkParkingStack::push` and `push_chain`, `GkParkingQueue::try_push`, and in
  `GkTreiberMpmc` a lane's `push` and the hand-back of a chain that was dropped with no slot free. A push writes the
  head it loaded into its node's link and then swaps the head with a compare-and-swap, which compares addresses. In
  between, that head could be reaped and freed, and a new node allocated at the same address and pushed. The swap then
  succeeded and the chain was right, but the link was a copy of the pointer to the freed node, and following it is
  undefined behaviour. 0.17.0 and earlier releases have the same pushes. Now a link is good for its address only:
  every push exposes the node that becomes the head, and whatever follows a link (`TreiberNode::reverse_in_place`,
  `TreiberStackIterator` and its drop, `GkParkingStack`'s drop, a lane's reap) makes the pointer again from the
  address (exposed provenance): by then the node at that address was pushed, hence exposed, which is what the
  language's rules ask of such a cast. So walk a reaped chain with the iterator, or after `reverse_in_place` (which
  leaves an ordinary pointer in every link), not with a loop of your own over `next`: straight after a reap, such a
  loop is still undefined behaviour in that race. As a second line of defence the stack and parking pushes also make
  their link from the address of the head they loaded, which lets such a loop pass Miri (Miri decides what such a
  pointer may reach at each use), but that cast runs before the new node exists and the language does not allow for
  it. None of this is machine code: the pushes, the iterator, its drop, the reversal and `GkParkingStack`'s drop
  compile to the same instructions as before (x86-64, release build). Miri reproduces the fault when it is told to reuse
  freed addresses; it has not been seen on real hardware. Consequences: as for the channel,
  Miri's `-Zmiri-strict-provenance` can no longer be used on code that runs the stacks, the parking types or
  `GkTreiberMpmc`, and Miri no longer reports a stale pointer of this kind in code that uses them. The crate's own
  types (`iterator()`, `GkTreiberMpmc`, the channel) now reverse chains with their own function, not through
  `TreiberNode::reverse_in_place`, so an override of that method is no longer called by them.
- `GkTreiberMpmc`: a worker that took a job from a chain slot used the pointer it had loaded before its
  compare-and-swap claimed the slot. In between, the chain's owner could take that job, run and free it, and a later
  reap share a new job at the same address in the same slot. The claim then succeeded, and the worker used (and handed
  out) a pointer to the freed job (undefined behaviour, through the safe `try_reap`). It now uses the pointer the claim
  returns, also when it finds a later chain there and puts the job back. 0.17.0 has the same code. Found and reproduced
  like the fault above.
- A zero-sized waker (`struct Spin; impl GkWaker for Spin`) made `receiver()` and `receiver_with_waker` ask the
  channel's memory for zero bytes, against the promise in `GkChannelMemory`'s contract: a panic in a debug build, and
  with `GkHeapMemory` in a release build a zero-sized allocation (undefined behaviour). 0.17.0 has the same call. Such
  a waker now takes no memory.
- `GkSender` and `GkReceiver` are `UnwindSafe` again, as in 0.17.0 (the task cell they now point to had taken that
  away, so `catch_unwind(move || sender.send(..))` no longer compiled). `tests/auto_traits.rs` pins `Send`, `Sync`,
  `Unpin`, `UnwindSafe` and `RefUnwindSafe` of every public type at compile time.
- `just miri` runs the forced interleavings for all of these (`src/reused_address_tests.rs`, compiled under Miri
  only: each checks that the address was reused and that the stopped compare-and-swap succeeded at once), the
  `GkTreiberMpmc` suite, and the waker layouts also in a release build. Each part of the fixes was removed in turn,
  and each removal made at least one of these tests fail. The line fails if fewer than ten tests ran. The loom models
  fail if they explore a single schedule.
- If a value's `Drop` panics while the receiver is being dropped, the rest of its chain is still leaked, as before.
  The receiver now still closes and empties the other senders' outboxes, since it alone does that now, and then lets
  the first panic go on. (Before, each other sender emptied its own outbox when it was dropped.) Values are dropped on
  the thread that drops the receiver.
- Costs: a send that wakes nobody has the same atomic operations as before and tests the outbox head it has already
  loaded for both markers at once. The `SeqCst` accesses to the waiter and the sender count are gone, and so are the
  `SeqCst` fences for closing: the sleep handshake has one fence on each side, and closing needs none. A sender's drop
  now runs one `SeqCst` fence (it ran one, a `SeqCst` `fetch_sub` and a `SeqCst` load). Each sender and the receiver
  allocate one task cell (16 bytes on 64-bit targets) when they are created. Sleeping and waking still allocate nothing.
  When the receiver takes newly registered senders, it now walks them once to make their links again.
- The channel uses loom's atomics under `cfg(gk_loom)`, and `tests/loom_channel.rs` (part of `just loom`) runs the real
  code: wake-ups against polls by other tasks, held and panicking `unpark`s, the disconnect, and sends, new senders and
  dropped senders against the receiver's drop. `tests/treiber_channel_progress.rs` reaches the same interleavings with
  held and panicking wakers, allocations and drops. `just miri` now runs the channel's suites too.

## 0.17.0

- `GkTreiberChannel` keeps the receiver's sleep in the outbox heads, as `GkParkingStack` does: before it sleeps, the
  receiver marks every empty outbox parked (a sentinel address, never a node), and a send is one `Release`
  compare-and-swap that reads no other shared state. Only the send that replaces a marker runs a `SeqCst` fence and
  looks for the sleeping receiver. Before, every send used a `SeqCst` compare-and-swap followed by a `SeqCst` load of
  the waiter. Markers stay from one sleep to the next, so idle senders cost nothing per sleep; a new sender's outbox
  starts parked, so its first send wakes a receiver that has not seen it yet. One producer, M msgs/s against 0.16 on
  an Apple M3: unbounded 261 to 276, 1:1 264 to 280, bounded 80 to 126, lifo 102 to 332. With 2 to 6 producers FIFO
  and bounded are unchanged (within 2%) and lifo is 1 to 2.5% lower; ping-pong latency is unchanged.
- The waker hand-off reads the waiter before claiming it with a compare-and-swap, so producers that find no sleeping
  receiver write nothing.
- Tests for parked markers: the receiver is woken whichever sender sends, a sender created while the receiver sleeps
  wakes it, and frequent parking loses no job (FIFO, lifo, no spin). A loom model of the handshake
  (`tests/loom_channel_park.rs`, part of `just loom`) covers fresh markers, markers left from an earlier sleep and a
  late sender, and checks that an `Acquire` fence in place of the `SeqCst` one loses a wake-up.
- `bench_mpmc_parking` in `tests/bench_treiber_mpmc.rs`: a pool that parks its workers around `GkTreiberMpmc`, with
  two producer-side handshakes (a `SeqCst` read-modify-write on the pool's state word, or a `SeqCst` fence and a
  relaxed load) against crossbeam channel workers. The fence handshake is 15 to 25% faster with 2 or 4 producers; a
  variant with no handshake at all measured within noise of it, so `GkTreiberMpmc` keeps its API.
- `GkTreiberMpmc`'s module docs and the README now recommend the fence handshake for waking parked workers (producer:
  push, `fence(SeqCst)`, relaxed load of the pool's state word; worker: record itself, `fence(SeqCst)`, `has_work`),
  with the `SeqCst` read-modify-write as the slower alternative. The pool handshake stress test runs both.
- `returns_are_flushed_when_the_receiver_runs_dry` runs 40 rounds under Miri (1 000 overran its time bound there).

## 0.16.0

- `AGENTS.md`, shipped in the package: a guide for coding agents using the crate (which type to pick, recipes,
  the parking-consumer loop, safety rules, progress guarantees, how to test an integration with Miri and loom). Its
  examples run as doctests.
- Added `GkParkingStack`, a many-producer single-consumer Treiber stack whose head also records whether the consumer
  is asleep (`PARKED`, null, or the newest node). `push`/`push_chain` (one compare-and-swap, `AcqRel`) return `true`
  only when they replaced `PARKED`, so producers wake the consumer once per sleep instead of once per push, and not at
  all while it is draining. `reap` takes everything with one `Acquire` swap; `try_park` (null to `PARKED`, `Release`)
  puts the consumer to sleep or fails if nodes arrived. The stack starts parked and frees leftover nodes with
  `TreiberNode::drop_node` on drop. `PARKED` is the address of a private static, never a tag on node pointers.
- Added `GkParkingQueue`, the same stack with a limit: `try_push` returns `Err(GkQueueFull)` and leaves the node with
  the caller when full. The count is of nodes admitted and not yet released (`release(n)`), so the limit is exact
  across reaps.
- `TreiberStackIterator::peek` and `TreiberStackIterator::into_remaining`: stop part-way through a chain and keep the
  rest (nothing is freed), for consumers that process a budget of nodes per turn.
- `TreiberQueue::push` checks the count with one load before its `fetch_add`: a full queue now refuses without two
  read-modify-writes on the counter's cache line.
- Loom models of the parking protocol (`tests/loom_parking.rs`, run with `RUSTFLAGS="--cfg gk_loom"`), including a
  deliberately wrong consumer (clears its signal after parking) that loom must report as a deadlock. `loom` is a
  dependency only under `cfg(gk_loom)`, a crate-specific cfg so dependencies keep their normal builds.

## 0.15.0

- Added `GkTreiberMpmc`, a many-producer many-consumer job queue for thread pools fed by a few runtime threads. Each
  producer pushes into its own lane (`GkMpmcLane`, one `SeqCst` compare-and-swap per push); a worker reaps a whole
  lane with `try_reap`, without registering: one swap takes the lane's stack, reversed so the chain runs oldest first.
  Jobs are intrusive (`TreiberNode`), so nothing is allocated per job and nothing goes home. A lane is one cache line.
  `try_reap` tries the lane with the largest backlog first (push count minus reaped count). Lanes live in a fixed
  table (`max_lanes`, `GK_MPMC_MAX_LANES` = 32) freed only with the queue; a dropped lane is reused.
- A worker blocked in a job does not hold the rest of its reap. The reaping worker keeps the first job and publishes
  the rest in a chain slot (`max_chains`, `GK_MPMC_MAX_CHAINS` = 64), then takes its jobs from there one at a time (a
  compare-and-swap and a store on a cache line nobody else touches while it works). When a chain's first job stays the
  same for `rescue_after` (`GK_MPMC_RESCUE_AFTER` = 50 µs), an idle worker takes the chain over and the old owner stops
  at its next take. The check costs the owner nothing: idle workers remember, per thread, what they last saw in each
  slot, and look at most every `rescue_after / 2`. Every 16th `try_reap` per thread looks for stalled chains first.
  Each slot carries a generation, so a chain yields the jobs of one reap only, oldest first. `max_chains(0)` keeps
  every reap private; `rescue_after(0)` shares every chain with idle workers at once.
- `try_reap` returns a `GkMpmcChain`, an iterator of `NonNull<N>`. Dropping a chain never loses a job: the rest stays
  in its slot, or goes back on its lane when no slot is free; jobs still queued when the last handle drops are freed
  with `drop_node`.
- The queue never parks: the pool does. `has_work` (one load per lane) gives a worker its last re-check before
  parking; shared chains have owners, so they are counted apart by `shared_chains`, and a worker should park with a
  timeout of about `rescue_after` while it is above 0. `GkMpmcLane::drain` takes back a lane's unreaped jobs and
  `GkTreiberMpmc::drain` every lane's and chain slot's, for shutdown.
- `GkTreiberChannelError::TOO_MANY_LANES`.
- Measured on 8 cores: with 1 ms blocking jobs, wall time within about 2 ms of crossbeam's channel, crossbeam-deque's
  `Injector` and tokio's model (keeping each reap private took 1.4 to 3.6 times as long); with empty jobs, 6 to 18 M
  jobs/s against 2 to 11 for those three.

## 0.14.0

- Job nodes no longer record their producer: a node is a link and the payload (16 bytes for a `u64`, was 24), so an
  idle sender holds about 65 KiB instead of 97 and a queued `u64` costs 15.7 bytes. The receiver knows whose chain it
  is draining, so the return batch is a slice of that chain and `pop` writes nothing to a node: every `return_batch`
  pops, or when the chain runs out, the slice goes home with one compare-and-swap. Nodes come home in chain order
  rather than newest-first. Measured 10 to 15 percent more throughput with 2 to 6 producers (FIFO 277 to 286 M msgs/s,
  lifo 429 to 454).

## 0.13.0

- `GkTreiberChannelConfig::lifo` (`with_lifo`): the receiver hands each producer's chain out newest-first instead of
  reversing it, for work that needs no ordering. With two or more producers it measured 376 to 409 M msgs/s against
  245 to 262 for FIFO. A `lifo` receiver that catches up with its producers paces its next take with `Backoff::spin`
  (bounded, reset by a long chain or an idle lap; `GK_LIFO_SHORT_CHAIN` is the chain length that counts as caught up),
  so batches build up; latency is unchanged.
- The receiver now works in laps: one producer's outbox per take, handed out to the end before the next producer's,
  instead of taking every outbox and joining the chains. Nothing is walked to find a tail, each producer gets one turn
  per lap, and the receiver parks only after a whole lap found nothing. FIFO throughput went up across the board (1:1
  from 176 to 247 M msgs/s).
- Removed `GkReceiver::collect`: with laps, new jobs are picked up as the receiver moves on, and nothing is chained.
- The receiver's return batch reuses the chain's own links instead of rewriting each node's `next`.

## 0.12.0

- Added `GkTreiberChannel`, a many-producer single-consumer channel built from per-thread Treiber stacks
  (`GkSender`, `GkReceiver`), with an optional bounded mode. `recv` returns the value itself: the receiver owns and
  drops it, and sends the emptied nodes home in batches (one compare-and-swap per batch). The receiver spins with
  `Backoff::spin`, then parks its thread; producers wake it with `Thread::unpark`. The receiver parks with one thread
  handle allocated when it is taken, and tracks producers in an intrusive list, so it never allocates afterwards.
- `GkTreiberChannelConfig` and `GkTreiberChannel::with_config` set the slab size, growth chunk size, spin polls,
  return batch and bound; the defaults are `GK_SLAB_NODES`, `GK_GROW_NODES`, `GK_SPIN_POLLS` and `GK_RETURN_BATCH`.
  An unbounded sender grows by whole chunks (one allocation each) and keeps them until dropped or
  `GkSender::shrink()`, so bursts cause no allocate / free churn. An
  invalid configuration fails with `GkTreiberChannelError::INVALID_CONFIG` before anything is allocated.
- Waker hook: `GkWaker` (`prepare` / `park` / `unpark`), with `GkThreadWaker` (std park / unpark, the default) and
  `GkTaskWaker` for async receive (`GkReceiver::poll_recv`, `GkReceiver::recv_async`) on any executor.
  `GkTreiberChannel::receiver_with_waker` supplies a custom waker.
- Memory hook: `GkChannelMemory` (`allocate` / `deallocate`), with `GkHeapMemory` (the default) and `GkRegionMemory`,
  an allocator over a region the caller maps. `GkTreiberChannel::with_memory` allocates everything through it; a full
  memory gives `GkTreiberChannelError::OUT_OF_MEMORY` when creating and `Full` on an unbounded send.
- `GkTreiberChannelConfig::single_producer` makes a 1:1 channel (a second `sender()` fails with `SENDER_TAKEN`).
- New dev-dependency `tokio` for the async receive tests.
- A send publishes with a `SeqCst` compare-and-swap and checks the waiter with a `SeqCst` load, with no separate fence.
- New dev-dependency `crossbeam-channel` for the comparison measurements in `tests/`.

## 0.11.4

- `reap_all` takes the head with an `Acquire` swap instead of `AcqRel`. The
  swap only stores null, so it has nothing to release; the pushes' `Release`
  CAS operations form one release sequence that the swap acquires.
- `is_empty`, `TreiberQueue::len` and the count reset in `TreiberQueue::reap_all`
  use `Relaxed`. These values are hints and never made node data visible.
- The module docs describe the memory ordering of the stack.
- Added a concurrent publish test that also runs under Miri.

## 0.11.3

- Re-export the dependencies `crossbeam_utils` and `nohash_hasher` at the crate root.

## 0.11.2

- Reaper-side iterators no longer use atomic swaps. `iterator()` reverses the
  chain with plain loads and stores, and `TreiberStackIterator::next` and `Drop`
  do the same.
- `TreiberStackIterator` now holds a raw pointer instead of an `AtomicPtr`.
  - **Breaking:** it is `Send` only when the node type is `Send`, and no longer
    `Sync`. Before, it was `Send + Sync` for every node type, which let a chain
    of `!Send` values move to another thread in safe code.
  - Added `unsafe TreiberStackIterator::from_head`.

## 0.11.1

- `push_to_stack` backs off after a failed CAS and uses `Relaxed` loads and
  failure ordering.
- Added `GkTreiberPtr::push_chain` and `TreiberNode::link_chain`. Adding a
  required method to `GkTreiberPtr` breaks external implementors.
- `TreiberQueue::push` uses one `fetch_add` instead of a CAS loop; the head and
  the counter are on separate cache lines.
- `reap_all` skips the swap when the stack is empty.

## 0.11.0

- `GkRefCounted::new`, `from_raw` and `as_mut` are `unsafe`. `DerefMut` is
  removed; use the new `get_mut`.
- `GkRefCounted<T>` is `Send` and `Sync` only if `T` is.
- Added `GkIntrinsicRefCounted::release` to free objects that don't come from `Box`.
