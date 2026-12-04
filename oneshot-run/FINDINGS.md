# oneshot-run: what reading the code found

Read at commit `8783c3f` (0.17.1): `src/treiber_channel/{mod,mpmc,wake_slot,channel_waker,channel_memory}.rs` and
`src/treiber_stack.rs` in full, `src/treiber_parking.rs` and the test and benchmark files in part. Nothing here was
changed by the planning session. Symbols are the reference; line numbers are of that commit.

## 1. Defects

### F1. `GkReceiver::recv_timeout` panics on a long timeout (High)

`mod.rs`, `GkReceiver::recv_timeout` (line 1559):

```rust
self.recv_until(Some(Instant::now() + timeout))
```

`Instant + Duration` panics on overflow. `recv_timeout(Duration::MAX)`, the usual way to say "no limit", panics
before it looks at the channel, also when a value is already waiting. `std::sync::mpsc::Receiver::recv_timeout`
takes the same argument and waits without a limit.

Shown by: send one value, then `recv_timeout(Duration::MAX)`: a panic ("overflow when adding duration to instant")
instead of the value. Fix: `Instant::now().checked_add(timeout)`; no deadline when it does not fit.

### F2. The handle count can wrap on a 32-bit target (High there, unreachable on 64-bit)

`GkSharedRef::clone` (`mod.rs` line 918) and `GkMpmcRef::clone` (`mpmc.rs` line 605) count handles with
`refs.fetch_add(1, Relaxed)` and no limit. `mem::forget(channel.clone())` costs no memory, so 2^32 of them on a
32-bit target wrap the count to zero; the next handle that is dropped frees the shared state while others use it.
That is a use after free from safe code. `Arc` aborts above `isize::MAX` for this reason. On a 64-bit target the
loop does not end in a lifetime.

Fix: one helper that counts and aborts above `isize::MAX`, as `Arc` does (abort, not a panic: `new_sender` clones
the handle after it registered the thread channel, and an unwind there would leave a registered channel without a
sender). The limit is tested as a predicate and, in a child process, as an abort.

## 2. Looked at, not a defect worth a change

- **`GkMpmcShared::steal` rescues by generation, not by first job.** It decides "stalled" from a head and a
  generation it read without holding the slot, then claims with `take_from_slot(index, false, Some(generation),
  true)`, which checks the generation only. If the owner takes a job in the nanoseconds between, a chain that is no
  longer stalled is taken over. Every job still runs once; the owner goes back to `try_reap`. No test can show a
  wrong result, so it stays.
- **The rescue throttle `GkRescue::next_look` is per thread, not per queue.** A thread that serves two queues
  shares one look per `rescue_after / 2` between them, so a stalled chain waits about twice as long. Not
  starvation: whichever call comes first after the throttle ends does the look. The comment "the table serves every
  queue the thread uses" is true of `seen`, less so of `next_look`.
- **The table of seen slots collides above 64 slots** (`SEEN_ENTRIES`, direct-mapped). Two stalled chains in
  colliding slots reset each other's entry and are rescued only when two looks happen to visit them in opposite
  order. The comment says "a collision only delays a rescue", which is right; with `max_chains` above 64 (the
  doc example sets 128) the delay is several `rescue_after`.
- **`GkMpmcChain::drop` gives a stolen job back to lane 0** and subtracts from lane 0's `taken`, which may wrap
  below zero. `backlog_hint` saturates, the wrap is undone by the next reap, and the counts are documented as
  hints.
- **A bounded `send` on a full channel, and an unbounded one whose memory is exhausted, spin and yield** until a
  node comes home. By design; see "Left for later" in `DECISIONS.md`.
- **`recv` reports `DISCONNECTED` while the factory handle could still make a sender.** Inherent in a factory.

## 3. Pooling and recycling as they are

**`GkTreiberChannel`.** Each sender owns a thread channel: a slab of `slab_nodes` (4096) nodes, chunks of
`grow_nodes` it grew into, a private free chain `local`, and an `inbox` the receiver returns emptied nodes to in
batches of `return_batch` (64), one compare-and-swap per batch. The sender swaps the inbox only when `local` is
empty. Chunks are freed by `shrink()` when every node of one is at home, or with the thread channel. The thread
channel is freed by whoever settles the last of: the owner, the receiver's registration, and every node away
(`pending`, with an `orphan()` marker in the inbox).

What reading it shows:

1. `new_sender` links every slab node (`link_nodes`), and `grow` links every chunk node, before the first send. A
   sender that sends ten values still writes 4096 links: 64 KiB touched and, on a fresh allocation, 16 page
   faults. The memory benchmark on this machine shows it: 64.8 KiB per idle sender, 1031.5 KiB for 16.
2. The receiver's lap (`GkReceiver::poll`) reads two cache lines per sender: the outbox head, and `registry_next`,
   which sits after the two padded stacks. With many senders that is twice the misses the lap needs.
3. Nothing else is slack: a warm send is one load of `local`, one write of the payload and one compare-and-swap;
   a receive is two loads and, per 64, one compare-and-swap.

**`GkTreiberMpmc`.** No pool. Jobs are the caller's nodes, in every example and benchmark a `Box` allocated by the
producer and freed by a worker on another thread. There is no way for a worker to hand a node back to its
producer, and no way for a producer to learn that its job ran.

**The intrusive stacks** (`AtomicPtr` + `GkTreiberPtr`, `GkParkingStack`, `GkParkingQueue`): the same.

So the missing piece is one thing: a pool a producer owns, whose nodes any thread can send home.

## 4. Performance candidates

Kept:

| # | Change | Why it should help | Decided by |
|---|---|---|---|
| C1 | Fresh nodes are handed out by a bump pointer; no `link_nodes` pass. | A sender touches only the nodes it uses: creation is constant time after the allocation, and an idle or short-lived sender costs no pages. Warm sends take the same path as today (`local` first). | The memory benchmark (idle KiB per sender), a new sender-churn benchmark, and the existing throughput table under rule P2. |
| C2 | `registry_next` moves into `GkOutbox`. | One cache line per sender per lap instead of two. The receiver writes that link only when a sender joins or leaves. | A new benchmark with 256 senders of which one sends; the existing table under rule P2. |
| C3 | Pooled jobs and pooled replies (`GkTreiberPool`, units 3 to 5). | No allocation per job or per call; a node that comes home through its reply is recycled by its owner. | A new benchmark against `Box`, crossbeam and `std::sync::mpsc`. |

Rejected:

| Idea | Why not |
|---|---|
| Take the inbox before fresh nodes, so the working set stays small. | When the receiver has caught up, every pop ends a chain and flushes its return, so the sender would swap the inbox on every send: one more cache line passed between the two cores per message, in the regime where the ping-pong round trip is 0.2 µs. Today the sender touches the inbox once per 4096 sends. |
| Keep retired thread channels in a free list for the next `sender()`. | After C1, creating a sender is an allocation and a registration; what the free list would save is one `malloc` and one `free` of a block the allocator already recycles. It would add a second multi-thread stack and a new end to the `pending` protocol. |
| Drop the `closed` flag's load from `try_send` (the outbox marker already decides). | The flag is what makes a send refuse during the receiver's drop, also inside a value's `Drop`, as documented. It is one load of a line that is written only when a handle is made or dropped. |
| `GkSender::send_many`, lane `push_chain`. | One compare-and-swap per batch is the largest gain left in the send path, but it is new API with its own error surface (a refused batch must hand every value back). Not asked for; "Left for later". |
| A slot a worker keeps (`publish` starting at its last slot). | Saves one cache miss per reaped chain, none per job. |
| A cheaper lane ranking in `reap_lanes`. | Two loads per lane, on lines the reap reads anyway. |
| Changing `spin_polls` (16) for x86. | `Backoff::spin` is `pause`, which is much slower here than the spin hint on an M3, so 16 polls wait longer. It is a tuning default, not a defect: the relay reports the round trip on this machine and leaves the choice (decision P4). |

## 5. This machine, untouched commit, 2026-12-04

Ryzen 5 4600G, 6 cores / 12 threads, Linux 7.0, rustc 1.100.0, release profile, load average 0.4.
`just verify`: 1 minute with warm caches. `just miri`: 200 s. The three benchmark files: 16 s, 42 s and 1 s.

Channel throughput, M msgs/s (median of 5): treiber 42.7 / 159.6 / 131.4 / 133.2 / 125.3 / 120.1 for 1 to 6
producers; bounded 47.9 / 96.0 / 177.8 / 173.3 / 171.4 / 141.7; lifo 38.8 / 90.8 / 218.0 / 195.7 / 173.7 / 152.5.
Ping-pong p50 0.2 µs (treiber), 0.7 µs (bounded). One run, not a baseline: the relay's first node measures it
again, twice, and that is the number later nodes compare with. The spread between cells (42.7 with one producer,
159.6 with two) says this machine's numbers move with core placement; compare old and new in pairs, never one
run against another day's.
