# 05. The oneshot: a node the sender waits on

**Status**: specified, not built. **Scope**: `GkOneshotNode`, the node that carries a request and has room for its
reply; its two handles; how it is made (heap or pool), sent (as a value through `GkTreiberChannel`, as a job through
`GkTreiberMpmc` or any intrusive stack) and recycled. **Out of scope**: the state machine (unit 4) and the pool (unit
3), which this unit only calls; README and AGENTS recipes (unit 7). **Decisions it rests on**: U6 (the user's), S2,
S5, N1, N2 (mine). **Depends on**: units 3 and 4. **Owns**: `src/treiber_channel/oneshot.rs` (everything below the
slot), new `tests/treiber_oneshot.rs`, `tests/loom_oneshot.rs` (handle models, added to unit 4's file), `src/lib.rs`,
`tests/auto_traits.rs`, `Justfile` (`miri`), `CHANGELOG.md`. **Facts**: `GkTreiberMpmc<N>` needs `N: TreiberNode`
aligned to at least 2, calls `N::drop_node` for jobs never run, and is `Send + Sync` when `N: Send` (`mpmc.rs`).
`GkReceiver`'s drop drops every value that was sent and not received (`mod.rs`, "Closing"). A node handed out by
`GkMpmcChain::next` or `TreiberStackIterator::next` is unlinked before it is returned. Nothing unverified.

## 1. Interfaces and data

```rust
/// One call: a payload on its way to whoever will answer, and room for the answer and for the handle that wakes
/// the caller. A [`TreiberNode`], so it can be pushed as a job; made by [`gk_oneshot`], [`gk_oneshot_with`] or
/// [`GkTreiberPool::oneshot`], which hand out its two ends.
pub struct GkOneshotNode<T, K: GkWakeHandle = GkThreadWakeHandle, P = ()> {
    next: AtomicPtr<Self>,            // std; the queue's link while the node is queued
    slot: GkOneshotSlot<T, K>,
    payload: UnsafeCell<P>,           // the wrapper from wake_slot.rs (loom's cell under cfg(gk_loom))
}

impl<T, K: GkWakeHandle, P> GkOneshotNode<T, K, P> {
    /// A node that nothing was sent through yet, to put into a box of your own choosing.
    pub fn new(payload: P) -> Self;
    /// The two ends of a node. The node goes back where the box came from once both ends are done with it.
    pub fn split(node: GkPoolBox<Self>) -> (GkOneshotSender<T, K, P>, GkOneshotReceiver<T, K, P>);
}

impl<T, K: GkWakeHandle, P> TreiberNode for GkOneshotNode<T, K, P> {
    type Value = ();
    fn next(&self) -> &AtomicPtr<Self>;          // &self.next
    fn value(&self) -> &();                       // &()
    /// A node still queued when its queue is dropped: the call is closed, and its receiver gets `DISCONNECTED`.
    unsafe fn drop_node(ptr: *mut Self);          // if non-null: drop(GkOneshotSender::from_raw(..))
}

/// The completing end: it reads the payload, then sends the one value. `Send`, not `Sync`.
pub struct GkOneshotSender<T, K: GkWakeHandle = GkThreadWakeHandle, P = ()> { /* node: NonNull<GkOneshotNode<T, K, P>> */ }

impl<T, K: GkWakeHandle, P> GkOneshotSender<T, K, P> {
    /// Completes the call and wakes the receiver if it sleeps. `Ok`: the receiver takes the value or, if it is
    /// dropped first, drops it. `Err(value)`: the receiver is gone already.
    pub fn send(self, value: T) -> Result<(), T>;
    pub fn payload(&self) -> &P;
    pub fn payload_mut(&mut self) -> &mut P;
    /// True if the receiver is gone: nobody waits for the value. A hint that can turn true at any time.
    pub fn is_closed(&self) -> bool;
    /// The node as a pointer, to push it as a job. The call stays open.
    pub fn into_raw(self) -> NonNull<GkOneshotNode<T, K, P>>;
    /// # Safety
    /// `node` must come from `into_raw` (directly, or handed back by this crate's stacks and queues), once.
    pub unsafe fn from_raw(node: NonNull<GkOneshotNode<T, K, P>>) -> Self;
}
impl Drop for GkOneshotSender<..>;       // closes: the receiver gets DISCONNECTED

/// The waiting end. `Send`, not `Sync`. With `K = Waker` it is a `Future`.
pub struct GkOneshotReceiver<T, K: GkWakeHandle = GkThreadWakeHandle, P = ()> { /* node: Option<NonNull<..>> */ }

impl<T, K: GkWakeHandle, P> GkOneshotReceiver<T, K, P> {
    /// Waits for the value. `DISCONNECTED` if the sender was dropped without sending.
    pub fn recv<W: GkWaiter<Handle = K>>(self, waiter: &mut W) -> Result<T, GkTreiberChannelError>;
    /// Like `recv`, but gives up with `TIMEOUT` after `timeout`; the receiver can then be used again.
    /// A timeout too long for the clock to add waits without a limit.
    pub fn recv_timeout<W: GkWaiter<Handle = K>>(&mut self, waiter: &mut W, timeout: Duration) -> Result<T, GkTreiberChannelError>;
    /// The value if it is there: `Ok(None)` if not yet, `DISCONNECTED` if it will never come.
    pub fn try_recv(&mut self) -> Result<Option<T>, GkTreiberChannelError>;
}
impl<T, P> Future for GkOneshotReceiver<T, Waker, P> { type Output = Result<T, GkTreiberChannelError>; }
impl Drop for GkOneshotReceiver<..>;     // gives up: a later send hands its value back
impl<T, K: GkWakeHandle, P> Unpin for GkOneshotReceiver<T, K, P> {}   // it never pins the value, which lives in the node

/// A oneshot on a node of its own from the heap.
pub fn gk_oneshot<T, K: GkWakeHandle>() -> (GkOneshotSender<T, K>, GkOneshotReceiver<T, K>);
/// The same, with a payload for the completing end.
pub fn gk_oneshot_with<T, K: GkWakeHandle, P>(payload: P) -> (GkOneshotSender<T, K, P>, GkOneshotReceiver<T, K, P>);

/// A pool of oneshot nodes.
pub type GkOneshotPool<T, K = GkThreadWakeHandle, P = (), M = GkHeapMemory> = GkTreiberPool<GkOneshotNode<T, K, P>, M>;

// Also in oneshot.rs (an inherent impl may live in any module of the crate; pool.rs is not touched):
impl<T, K: GkWakeHandle, P, M: GkChannelMemory> GkTreiberPool<GkOneshotNode<T, K, P>, M> {
    /// A oneshot on a node of this pool. Hands the payload back if the pool has no node (see `alloc`).
    pub fn oneshot(&mut self, payload: P) -> Result<(GkOneshotSender<T, K, P>, GkOneshotReceiver<T, K, P>), P>;
}
```

After a receiver has returned a value or `DISCONNECTED` it is spent: `try_recv`, `recv_timeout` and `poll`
return `DISCONNECTED` (`Ready(Err(DISCONNECTED))`), and its drop does nothing.

Auto traits, all written out as `unsafe impl` / `impl` with the reason beside each:

| Type | `Send` | `Sync` | `Unpin` | `UnwindSafe` | `RefUnwindSafe` |
|---|---|---|---|---|---|
| `GkOneshotNode<T, K, P>` | `T: Send, P: Send` | `T: Send, P: Send` (a shared reference reaches only the link) | auto | auto | auto |
| `GkOneshotSender<T, K, P>` | `T: Send, P: Send` | no | yes | yes, always (as `std::sync::mpsc::Sender`) | yes, always |
| `GkOneshotReceiver<T, K, P>` | `T: Send, P: Send` | no | yes, always | yes, always | yes, always |

`P: Send` because the payload is made on the caller's thread, used on the completer's, and dropped on whichever
recycles the node.

Layout: the language's default; nothing depends on it. (A `u64` reply with a thread handle and no payload is 32
bytes plus the pool's 16.)

## 2. Behaviour

`slot_of(node)` is `&raw const (*node.as_ptr()).slot`: a raw place, never a reference to the node. No function
below makes a `&GkOneshotNode` or `&mut GkOneshotNode` after `split`, except `TreiberNode::next` (called by the
queues while neither end exists as a handle on that side) and `payload` / `payload_mut` (the payload's cell only).

**M. Making.** `split` turns the box into its raw pointer (`GkPoolBox::into_raw`) and gives the same pointer to
both ends. `gk_oneshot_with(p)` is `split(GkPoolBox::new(GkOneshotNode::new(p)))`; `gk_oneshot()` is
`gk_oneshot_with(())`. `GkTreiberPool::oneshot(p)` is `self.alloc(GkOneshotNode::new(p))`, then `split`; on
`Err(node)` it returns the node's payload (a private `into_payload(self) -> P`).

**Recycling.** "Recycle the node" below means `drop(unsafe { GkPoolBox::from_raw(node) })`: the node's value is
dropped in place (the slot's `Drop`, then the payload's) and the block goes home (unit 3, step G). Exactly one
end does it, the one the slot says owns the memory.

**S. `send(self, value)`**: forget `self`; `GkOneshotSlot::complete(slot_of(node), value)`:
- `Ok(())` => return `Ok(())`. The node is the receiver's; it is not touched again here.
- `Err(value)` => recycle the node, return `Err(value)`.
A wake-up that panics leaves `send` after the value was delivered (the slot's step C3c): the node is the
receiver's, nothing is recycled here.

**SD. Dropping a sender**: `GkOneshotSlot::close(slot_of(node))`; if it returns `false` (abandoned), recycle the
node. A panicking wake-up: as in S.

**`payload` / `payload_mut`**: a reference into the payload's cell. Sound because only the sender reads or writes
the payload while it exists, and whoever recycles the node drops it after the sender's last touch (the slot's
orderings carry that edge). **`is_closed`**: `GkOneshotSlot::is_abandoned`.

**`into_raw` / `from_raw`**: forget the handle and return the pointer; wrap the pointer. **`drop_node(ptr)`**: a
null pointer is ignored; otherwise `drop(GkOneshotSender::from_raw(ptr))`, which is SD.

**RV. Receiving.** One private function does all three blocking forms:

```
receive(&mut self, waiter, timeout: Option<Duration>):
    node = self.node, or return Err(DISCONNECTED) if spent
    result = GkOneshotSlot::wait(slot_of(node), waiter, timeout)       // may unwind: self keeps the node, and its drop abandons
    if result is not Err(TIMEOUT): self.node = None; recycle the node  // the value was taken or will never come: the memory is ours
    result
```

`recv(mut self, w)` is `self.receive(w, None)`; `recv_timeout(&mut self, w, t)` is `self.receive(w, Some(t))`;
`try_recv` is the same shape around `GkOneshotSlot::try_take`, spent on `Ok(Some(_))` and on `Err(_)`.
`Future::poll` is the same shape around `GkOneshotSlot::poll_take`, spent on `Ready(_)`.

If recycling panics (the payload's `Drop`), the value just received is dropped by the unwind and the panic leaves
the call; the block is home already (unit 3's guard).

**RD. Dropping a receiver** that is not spent:

```
    left = GkOneshotSlot::abandon(slot_of(node))            // no user code
    recycle = if left.completer_owns { None } else { Some(GkPoolBox::from_raw(node)) }
    drop(left.value); drop(left.handle)                     // user code; `recycle` is dropped after them, also by an unwind
```

**Through `GkTreiberChannel`.** The value sent is the sender end: `GkTreiberChannel<GkOneshotSender<Reply, K,
Request>>`. Nothing in the channel changes. A value still in the channel when its receiver is dropped is dropped
there, which is SD: the caller gets `DISCONNECTED`.

**Through `GkTreiberMpmc`** (or a parking stack, or a plain stack): the job type is `GkOneshotNode<Reply, K,
Request>`; the producer pushes `sender.into_raw()`, a worker rebuilds the sender with `from_raw`. A job never run
is closed by `drop_node`.

**Cost of a call**, pooled: the caller's `alloc` (no atomic operation while its private list has nodes), the
transport's own push, the completer's one compare-and-swap (C2) or one compare-and-swap and one store (C3), the
caller's one compare-and-swap if it had to register (W4), and one compare-and-swap to send the node home. No
allocation.

## 3. Invariants and failure analysis

1. A node has at most one sender end and one receiver end, and each acts as its role in unit 4 allows: `send`
   and the sender's drop are the one completion; the receiver's functions take `&mut self` or `self`.
2. The node is recycled exactly once, by the end the slot named: the receiver after a value or `DISCONNECTED`
   (RV), or after an abandon that found the completion done (RD); the sender after an abandon that came first
   (S, SD). Unit 4's invariant 3 makes the two answers exclusive.
3. The value is dropped exactly once or returned: taken by the receiver (RV); returned by `send`'s `Err`; or
   dropped by the receiver's drop (`left.value`). A node is never recycled while its slot is `READY`: such a node
   is the receiver's, and RV or RD empties the slot before it recycles.
4. The payload is dropped exactly once, with the node, by whoever recycles it.
5. An end never touches the node after the call that gave it away: `send` after `Ok`, the sender's drop after
   `true`, the receiver's drop after `completer_owns`.

The comment on `unsafe impl Send for GkOneshotSender`:

> Safety: the sender moves the value to the receiver's thread and uses the payload on its own (`T: Send`,
> `P: Send`); the handle it wakes is `Send` by `GkWakeHandle`. Everything it shares with the receiver goes through
> the slot's protocol.

Race matrix (each row is unit 4's row plus who recycles):

| Pair | Outcome |
|---|---|
| `send` / `recv` | The value arrives; the receiver recycles. |
| `send` / receiver's drop | Either `Err(value)` and the sender recycles, or `Ok(())` and the receiver's drop drops the value and recycles. Never both, never neither. |
| sender's drop / `recv` | `DISCONNECTED`; the receiver recycles. |
| sender's drop / receiver's drop | One of them recycles (`close`'s answer against `completer_owns`). |
| `send` / `recv_timeout` that times out | `TIMEOUT` and the value is there for the next call; or the value. |
| `send` / `poll` | `Ready` now, or `Pending` and a wake-up of the task that polled last (or a self wake-up, P2). |
| recycle / the pool's drop | Unit 3's return against the owner's drop. |
| any end / the queue or channel still holding the node | Cannot be: a queued node has no sender handle (it is the raw pointer), and the receiver touches only the slot. |

## 4. Integration

- `src/lib.rs`: extend the `oneshot` re-export to
  `{GkOneshotAbandoned, GkOneshotNode, GkOneshotPool, GkOneshotReceiver, GkOneshotSender, GkOneshotSlot, gk_oneshot,
  gk_oneshot_with}`; the crate-docs line becomes "- [`treiber_channel::oneshot`]: [`gk_oneshot`] and
  [`GkOneshotNode`], a oneshot whose node is the job itself: the sender of a job waits on the node it sent, on a
  thread, a green thread or an async task."
- `oneshot.rs` module docs: what a call looks like through the channel and through the job queue (two doctests,
  the ones section 5 names as examples), the table of who recycles, and the pointer to `GkWaiter`.
- `tests/auto_traits.rs`:

  ```
  GkOneshotNode<String>:         [true,  true,  true,  true,  true];
  GkOneshotSender<String>:       [true,  false, true,  true,  true];
  GkOneshotReceiver<String>:     [true,  false, true,  true,  true];
  GkOneshotSender<String, std::task::Waker, String>:   [true, false, true, true, true];
  GkOneshotReceiver<String, std::task::Waker, String>: [true, false, true, true, true];
  ```

  The node's last two columns are whatever the compiler derives: write what it reports and say so in the baton.
  Add beside `a_sender_and_a_receiver_can_cross_catch_unwind` a test
  `the_two_ends_of_a_oneshot_can_cross_catch_unwind` (`catch_unwind(move || tx.send(1))`, then the receiver).
- `Justfile`: `miri`, second line, gets `--test treiber_oneshot`.
- `CHANGELOG.md` under `## 0.18.0`:

  ```markdown
  - Added the oneshot: `gk_oneshot()`, `gk_oneshot_with(payload)` and `GkTreiberPool::oneshot(payload)` make a
    `GkOneshotSender` and a `GkOneshotReceiver` on one `GkOneshotNode`, which carries the payload to whoever answers
    and has room for the answer. The node is a `TreiberNode`: push `sender.into_raw()` as a job of `GkTreiberMpmc`
    (or a parking stack), or send the `GkOneshotSender` as a value through `GkTreiberChannel`, and wait on the
    receiver: `recv(&mut waiter)` with any `GkWaiter`, `recv_timeout`, `try_recv`, or `.await` with `K = Waker`.
    A job never run, a value never received and a dropped sender all end the wait with `DISCONNECTED`; a send
    to a receiver that is gone hands the value back. From a pool a call allocates nothing, and the node goes home
    when both ends are done.
  ```

- Nothing existing changes behaviour.

## 5. Verification

`tests/treiber_oneshot.rs` (run by `just test` and `just miri`; workloads shrink under `cfg!(miri)`). Heap nodes
unless the test says pooled, so Miri sees a touch after the node was freed.

| Test | Shows |
|---|---|
| `a_value_sent_first_is_received_without_sleeping` | S then RV; a waiter that panics if asked. |
| `a_receiver_that_sleeps_is_woken_by_the_send` | RV, S across two threads, `GkThreadWaiter`. |
| `a_dropped_sender_disconnects_the_receiver` | SD before and during the wait. |
| `a_send_to_a_dropped_receiver_hands_the_value_back` | RD then S: `Err(value)`, `is_closed()` was true. |
| `a_receive_that_times_out_can_receive_later` | `recv_timeout`, then the send, then `try_recv`. |
| `a_spent_receiver_is_disconnected` | After `try_recv` returned the value: `try_recv`, `recv_timeout` give `DISCONNECTED`; dropping it is a no-op (Miri: no double free). |
| `the_future_resolves_when_the_value_is_sent` | `K = Waker`: polled by hand with a flag waker; `Pending`, send, woken, `Ready(Ok)`. |
| `the_future_works_on_a_runtime` | The same through `tokio` (already a dev-dependency): a task awaits the receiver while a thread sends. `#[cfg_attr(miri, ignore = "tokio's runtime")]`. |
| `a_future_dropped_while_pending_gives_up` | RD after a poll: the waker is dropped, a later send gets `Err(value)`. |
| `a_thread_waits_with_a_task_handle` | `GkTaskThreadWaiter` and a `Waker` oneshot. |
| `a_waiter_that_runs_other_work_receives_on_one_thread` | The single-thread waiter of unit 4's test, through the handles. |
| `every_ending_drops_the_value_and_the_payload_once` | One named case each (a macro or eight small tests): send+recv; send, receiver dropped; sender dropped, recv; both dropped, sender first; both dropped, receiver first; timeout then both dropped; `send` returning `Err`; a queued job dropped by `drop_node`. Drop counters on value and payload; pooled nodes with a counting memory that ends at zero. |
| `the_payload_reaches_the_sender_and_can_be_changed` | `payload`, `payload_mut`. |
| `pooled_calls_reuse_one_node` | A bounded pool of 1: 1 000 calls in a row (50 under Miri) each get a node; `allocated() == 1`. |
| `a_pool_without_a_node_hands_the_payload_back` | `oneshot` on an exhausted bounded pool: `Err(payload)`. |
| `a_call_through_the_channel` | The module-docs example as a test: a server thread receives `GkOneshotSender<u64, _, u64>` values and answers payload + 1; 2 client threads, each with a pool, make 20 000 calls (200 under Miri). |
| `a_call_through_the_job_queue` | The other example: `GkTreiberMpmc<GkOneshotNode<u64, _, u64>>`, 3 workers, 2 producers with a lane and a pool each, 20 000 calls each (200 under Miri); every reply is its payload + 1. |
| `calls_left_in_a_dropped_queue_are_disconnected` | `drop_node`: push 3 calls, drop the queue: 3 receivers get `DISCONNECTED`; no leak. |
| `calls_left_in_a_dropped_channel_are_disconnected` | Send 3, drop the channel's receiver: the same. |
| `a_panicking_wake_handle_still_delivers` | `send` unwinds, `try_recv` returns the value, the node is freed once. |
| `a_panicking_waiter_leaves_a_pair_that_ends_cleanly` | `recv` unwinds out of the waiter's `wait`; the send then gets `Err(value)`. |
| `a_panicking_payload_drop_still_frees_the_node` | The payload's `Drop` panics when the receiver recycles: the panic leaves `recv`, the pool's node is home. |
| `many_callers_and_workers_lose_nothing` | 4 callers, 4 workers, timeouts of 0 to 200 µs on a quarter of the calls (the caller then drops the receiver): every call ends as exactly one of replied, timed out with the value handed back to the worker, or timed out and replied late; pools end with every node home (`shrink` then `allocated() == slab`). |

`tests/loom_oneshot.rs`, handle models (pooled nodes, a counting memory, values and payloads holding a loom
`Arc`; the pool is dropped by the model's own thread after the join unless the model says otherwise):

| Model | Threads | Asserts |
|---|---|---|
| `a_send_races_the_receive` | `send` / `recv(GkThreadWaiter)` | the value arrives; the memory count is zero at the end |
| `a_send_races_the_receivers_drop` | `send` / `drop(rx)` | `Ok` or `Err(value)`; value and payload dropped once; count zero |
| `the_senders_drop_races_the_receive` | `drop(tx)` / `recv` | `DISCONNECTED`; count zero |
| `both_ends_are_dropped` | `drop(tx)` / `drop(rx)` | count zero |
| `a_send_races_the_future` | `send` / poll, wait for the task, poll | `Ready(Ok)`; count zero |
| `the_node_comes_home_while_its_pool_is_dropped` | `send` then nothing / `recv`, while the model's own thread drops the pool between spawn and join | count zero (the recycle against the owner's drop, with the two ends racing) |

Mutations the judge applies:

| Mutation | Fails |
|---|---|
| `send` recycles the node also on `Ok` | `a_send_races_the_receive` (double free) and Miri on `a_receiver_that_sleeps_is_woken_by_the_send` |
| RD recycles without looking at `completer_owns` | `a_send_races_the_receivers_drop` |
| RV does not recycle after `DISCONNECTED` | `the_senders_drop_races_the_receive` (count not zero) |
| `drop_node` does nothing | `calls_left_in_a_dropped_queue_are_disconnected` (a hang, reported by `within`) |

Cannot be tested here: a real green-thread runtime (none is a dependency); the single-thread waiter stands in.

## 6. Gates

`just verify`, `just miri`. `grep -c 'treiber_oneshot ' Justfile` or `grep -c 'treiber_oneshot$' Justfile` is at
least 1 (the file, not only `treiber_oneshot_slot`). `grep -n '&\*node\|node.as_ref()\|node.as_mut()'
src/treiber_channel/oneshot.rs` finds nothing outside `payload`, `payload_mut` and tests (no reference to a whole
node). The two doctests of the module docs run under `just test`.
