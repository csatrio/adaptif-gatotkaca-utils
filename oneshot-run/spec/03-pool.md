# 03. `GkTreiberPool`: a pool of nodes with one owner, and any thread sending them home

**Status**: specified, not built. **Scope**: a new public pool for intrusive nodes (jobs of `GkTreiberMpmc`, nodes
of the parking stacks, the oneshot nodes of unit 5) and its owning pointer. **Out of scope**: the channel's own
nodes (unit 2), returning nodes in batches, a pool shared by several allocating threads.
**Decisions it rests on**: S5, S6, N1, N2 (mine). **Depends on**: unit 1 (the changelog heading).
**Owns**: new `src/treiber_channel/pool.rs`, new `tests/treiber_pool.rs`, new `tests/loom_pool.rs`,
`src/reused_address_tests.rs` (one `Point`, one test), `src/treiber_channel/mod.rs` (`pub mod pool;`),
`src/lib.rs` (re-exports), `tests/auto_traits.rs`, `Justfile` (`loom`, `miri`), `CHANGELOG.md`.
**Facts** (commit `8783c3f`): the protocol copied here is the thread channel's: `return_chain`, `release`,
`GkSender::drop`, `GkSender::shrink` and `chunk_of` in `mod.rs`, and its model is `tests/loom_channel.rs`.
`alloc_value` and `free_value` in `mod.rs` are visible to child modules (`mpmc.rs` uses them). `expose` and
`remade` are `pub(crate)` in `src/treiber_stack.rs`. `core::mem::offset_of!` is stable since 1.77. Nothing
unverified.

## 1. Interfaces and data

```rust
/// Default for [`GkTreiberPoolConfig::slab_nodes`].
pub const GK_POOL_SLAB_NODES: usize = 1024;
/// Default for [`GkTreiberPoolConfig::grow_nodes`].
pub const GK_POOL_GROW_NODES: usize = 1024;

/// Settings of one pool, fixed when it is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GkTreiberPoolConfig {
    /// Nodes in the first block, allocated with the pool. In a bounded pool this is the most nodes out at once.
    /// Must be at least 1 when `bounded`.
    pub slab_nodes: usize,
    /// Nodes an unbounded pool adds, in one allocation, each time it runs out. Must be at least 1 when not `bounded`.
    pub grow_nodes: usize,
    /// Never allocate beyond the first block: `alloc` hands the value back when every node is out.
    pub bounded: bool,
}
// DEFAULT, with_slab_nodes, with_grow_nodes, with_bounded, validate (INVALID_CONFIG as GkTreiberChannelConfig), Default:
// the same shapes as GkTreiberChannelConfig, `const fn`.

/// The owner of a pool. `Send` (it can move to another thread), not `Sync`: one thread allocates at a time.
pub struct GkTreiberPool<N, M: GkChannelMemory = GkHeapMemory> { /* private */ }

impl<N, M: GkChannelMemory + Default> GkTreiberPool<N, M> {
    pub fn new() -> Self;                                    // DEFAULT config; panics only if the default memory is exhausted
    pub fn with_config(config: GkTreiberPoolConfig) -> Result<Self, GkTreiberChannelError>;
}
impl<N, M: GkChannelMemory + Default> Default for GkTreiberPool<N, M>;

impl<N, M: GkChannelMemory> GkTreiberPool<N, M> {
    /// INVALID_CONFIG, or OUT_OF_MEMORY with nothing left allocated.
    pub fn with_memory(config: GkTreiberPoolConfig, memory: M) -> Result<Self, GkTreiberChannelError>;
    pub fn config(&self) -> GkTreiberPoolConfig;
    pub fn memory(&self) -> &M;
    /// Moves `value` into a node. Hands it back if the pool is bounded and every node is out, or if the memory has
    /// no room for another block. No atomic operation unless the private list is empty.
    pub fn alloc(&mut self, value: N) -> Result<GkPoolBox<N>, N>;
    /// Drops the value and takes the node back, without an atomic operation if it is one of this pool's. A box of
    /// another pool, or of the heap, goes to its own home, as if it were dropped.
    pub fn free(&mut self, node: GkPoolBox<N>);
    /// Nodes this pool owns (the first block plus what it grew into), at home or out.
    pub fn allocated(&self) -> usize;
    /// Frees the blocks it grew into whose nodes are all at home; returns how many nodes that freed. The first
    /// block is never freed. Walks the nodes at home: for the end of a burst, not for a hot path.
    pub fn shrink(&mut self) -> usize;
}

/// A node of a pool, owned like a `Box`: dropping it drops the value and sends the node home, from any thread.
/// It may outlive its pool: the pool's memory is freed when the owner and every node are gone.
pub struct GkPoolBox<N> { /* node: NonNull<N>, PhantomData<N> */ }

impl<N> GkPoolBox<N> {
    /// A node of its own from the global heap, for when there is no pool. Aborts like `Box::new` if the heap is
    /// exhausted (`handle_alloc_error`).
    pub fn new(value: N) -> Self;
    /// The node as a pointer, for an intrusive queue. The value stays alive and the node stays out.
    pub fn into_raw(this: Self) -> NonNull<N>;
    /// # Safety
    /// `node` must come from `into_raw`, or be a copy of such a pointer that this crate's stacks and queues handed
    /// back, and must be turned into a box once. A pointer made from a reference to the node (`NonNull::from(&*b)`)
    /// is not enough: it may only reach the value, and the pool's header lies before it.
    pub unsafe fn from_raw(node: NonNull<N>) -> Self;
    /// Takes the value out and sends the node home.
    pub fn into_inner(this: Self) -> N;
}
impl<N> Deref for GkPoolBox<N> { type Target = N; }
impl<N> DerefMut for GkPoolBox<N>;
impl<N> Drop for GkPoolBox<N>;
impl<N: fmt::Debug> fmt::Debug for GkPoolBox<N>;       // the value's
unsafe impl<N: Send> Send for GkPoolBox<N> {}
unsafe impl<N: Sync> Sync for GkPoolBox<N> {}
unsafe impl<N: Send, M: GkChannelMemory> Send for GkTreiberPool<N, M> {}
impl<N, M: GkChannelMemory> fmt::Debug for GkTreiberPool<N, M>;   // config and allocated()
```

`GkPoolBox<N>` has no memory parameter: the home frees itself through a function pointer (below), so a box does
not need to know which memory its pool used.

Private data. Layouts marked `repr(C)` are relied on, the rest is the language's default.

```rust
/// A node's place. `repr(C)`: `value` is at a fixed offset, so a pointer to the value finds its block.
#[repr(C)]
struct GkPoolBlock<N> {
    /// Link in the owner's private list and in the inbox. Not used while the node is out. A `std` atomic, `Relaxed`.
    link: Link<GkPoolBlock<N>>,
    /// The pool this block goes home to. Null: a block of its own from the heap (`GkPoolBox::new`).
    home: *const GkPoolHome<N>,
    /// Initialised from `alloc` until the box is dropped or emptied.
    value: MaybeUninit<N>,
}

/// What a returning block needs of its pool. `repr(C)` and first in `GkPoolShared`, so one pointer serves as both.
#[repr(C)]
struct GkPoolHome<N> {
    /// Blocks coming home from other threads, newest first; `orphan()` once the owner is gone.
    inbox: CachePadded<AtomicPtr<GkPoolBlock<N>>>,        // loom's under cfg(gk_loom)
    /// Counts still owed after the owner is gone: one per block out. Whoever brings it to zero frees everything.
    pending: AtomicIsize,                                  // loom's under cfg(gk_loom)
    /// Frees the blocks and this state into the memory they came from (which only this function knows the type of).
    free_all: unsafe fn(*const GkPoolHome<N>),
}

#[repr(C)]
struct GkPoolShared<N, M: GkChannelMemory> {
    home: GkPoolHome<N>,
    slab: *mut GkPoolBlock<N>,
    slab_len: usize,
    /// Blocks grown into, newest first. Only the owner changes it, through a raw place, never through `&mut`.
    chunks: *mut GkPoolChunk,
    memory: M,
}

/// Header of a grown block; `len` `GkPoolBlock<N>` follow it in the same allocation (layout as `chunk_layout` in mod.rs).
struct GkPoolChunk { next: *mut GkPoolChunk, len: usize, /* scratch for shrink */ home: usize }

pub struct GkTreiberPool<N, M: GkChannelMemory = GkHeapMemory> {
    shared: NonNull<GkPoolShared<N, M>>,
    /// Blocks at home that were used before; only the owner touches them.
    local: *mut GkPoolBlock<N>,
    /// Blocks never used: `fresh_left` of them from `fresh` on, in the slab or the chunk grown last (as unit 2).
    fresh: *mut GkPoolBlock<N>,
    fresh_left: usize,
    allocated: usize,
    config: GkTreiberPoolConfig,
    _not_sync: PhantomData<Cell<()>>,
    _owns: PhantomData<N>,
}
```

`orphan()` is the address 1 without provenance, as in `mod.rs`; blocks are aligned to at least 8. `block_of(node:
NonNull<N>) -> *mut GkPoolBlock<N>` is `node.as_ptr().byte_sub(offset_of!(GkPoolBlock<N>, value)).cast()`.
Compile-time checks, in `with_memory`: `offset_of!(GkPoolShared<N, M>, home) == 0`.

State of the inbox head:

| Head | Means | Entered by | Left by |
|---|---|---|---|
| null | nothing came home since the owner last took it | creation; the owner's swap | a return (G3) |
| a block | blocks are waiting, newest first | a return | the owner's swap (A3), `shrink`, the owner's drop |
| `orphan()` | the owner is gone; never changes again | the owner's drop (D2) | - |

## 2. Behaviour

**A. `alloc`** (owner):

```
A1  block = self.local; if non-null: self.local = remade(block.link); goto A5
A2  if self.fresh_left != 0: block = self.fresh; write block.link = null and block.home = home (raw places);
        self.fresh += 1; self.fresh_left -= 1; goto A5
A3  if inbox.load(Relaxed) is non-null: taken = inbox.swap(null, Acquire); self.local = remade(taken.link);
        block = taken; goto A5
A4  if config.bounded: return Err(value)
    grow (one allocation of config.grow_nodes blocks; the chunk goes to the head of shared.chunks; allocated += len;
        fresh = its first block; fresh_left = len); if the memory has no room: return Err(value); goto A2
A5  write value into block.value (raw place); return the box (pointer to block.value)
```

`remade` wherever a link is followed (A1, A3, the walks of S and D): a link in a chain that came through the inbox
is good for its address only (see section 3, invariant 5). A3's `Acquire` pairs with G3's `Release`.
A1 and A2 are `#[inline]`; A3 and A4 are one `#[inline(never)]` function, as `take_node_slow` in `mod.rs`.

**F. `free(&mut self, box)`** (owner): if `block.home` is not this pool's home, `drop(box)` and return. Otherwise
drop the value in place and put the block at the head of `local` (`block.link = self.local; self.local = block`),
in that order of effect even if the value's `Drop` panics: do the push in a drop guard. No atomic operation.

**G. Giving a block back** (any thread; `GkPoolBox::drop`, and `into_inner` after it read the value out):

```
G0  (drop only) drop the value in place, with a guard that runs G1.. also if that drop panics
G1  home = block.home; if null: std::alloc::dealloc(block, Layout::new::<GkPoolBlock<N>>()); return
G2  expose(block); head = home.inbox.load(Relaxed)
    loop:
G2a   if head == orphan(): if home.pending.fetch_sub(1, AcqRel) == 1 { (home.free_all)(home) }; return
G2b   block.link.store(head, Relaxed)
      [test, Miri only] pause(Point::PoolGiveBack)
G3    home.inbox.compare_exchange_weak(head, block, Release, Relaxed): Ok => return;
          Err(current) => { head = current; backoff.spin() }
```

After G3 succeeds, and after G2a's `fetch_sub`, the function touches neither the block nor the home: the owner may
reuse the block, and another thread may free the home, at once. G takes the block as a raw pointer.

**S. `shrink`** (owner): `GkSender::shrink` of `mod.rs` on blocks, with unit 2's rule for fresh blocks: swap the
inbox (`Acquire`) into `local`; zero every chunk's `home`; add `fresh_left` to the chunk that holds `fresh` (if it
is a chunk); count the blocks of `local` per chunk; keep in `local` only blocks of chunks that stay; unlink and
free every chunk with `home == len`; if the fresh chunk was freed, `fresh_left = 0`; `allocated -= freed`.
Every link followed goes through `remade`. No chunk is freed while one of its blocks is out.

**D. Dropping the pool** (owner):

```
D1  at_home = fresh_left + count(local)
D2  taken = inbox.swap(orphan(), AcqRel); at_home += count(taken)
D3  owed = allocated - at_home;  now = pending.fetch_add(owed, AcqRel) + owed
D4  if now == 0: free_all(home)
```

`free_all` frees every chunk, the slab and the shared state with `shared.memory` (clone it first: it lives in what
is freed), as `free_channel` does. It drops no value: a block at home holds none.

**Progress and cost.** `alloc` from `local` or fresh: no atomic operation, never waits. `alloc` after the private
list ran out: one load, and one swap if blocks came home. A return: lock-free (a compare-and-swap loop against
other returns and the owner's swap). `free`: no atomic operation. Nothing allocates except creation and growth.

**Orderings.** `Release` at G3 publishes the block's link (and that its value is gone) to the owner's `Acquire`
swap; every return is a read-modify-write of the head, so one swap sees all of them. `AcqRel` on `pending` and on
D2: the thread that frees must see every other thread's last use of the home, and the owner's last write to
`chunks`. `Relaxed` loads of the head decide nothing by themselves: a null is only "do not swap", `orphan()` is
final, and a block's address is only compared.

## 3. Invariants and failure analysis

1. `allocated == blocks in local + fresh_left + blocks in the inbox + blocks out`. D3 depends on it being exact.
2. A block is in exactly one of: `local`, the fresh range, the inbox, or out (owned by one `GkPoolBox` or one raw
   pointer from `into_raw`).
3. The shared state lives until the owner is gone and every block that was out came back: each such block holds
   one count of `pending` (D3), released at G2a.
4. A value is dropped exactly once: by the box (`drop`), by `free`, or moved out (`into_inner`); never by the
   pool.
5. A link that a return wrote may hold the right address with the pointer of a freed chunk. Returns come from many
   threads, and `shrink` frees chunks, so between G2's load and G3 the old head can be taken, its chunk freed, a
   new chunk allocated at the same address and a block of it given back. G3 then succeeds. Therefore: G2 exposes
   the block that becomes the head, and A1, A3, S and D make every link again before following it. Neither is
   machine code.

Safety comment for G (the one that will sit on it):

> Safety: the caller owns the block and nothing else reaches it. `home` is alive: the block is out, so either the
> owner lives or the block holds a count of `pending`. Up to the compare-and-swap the block is ours; after it, or
> after the `fetch_sub`, neither the block nor the home is touched again, because the owner may reuse the one and
> any thread may free the other.

Safety comment for `block_of` in `from_raw`'s callers:

> Safety: the pointer came from `alloc` or `GkPoolBox::new` (the caller's promise), which made it from the block's
> own pointer, so stepping back to the header stays inside the block's allocation.

Race matrix:

| Pair | Interleavings and outcome |
|---|---|
| return (G) / return (G) | Both loop on the same head; one compare-and-swap wins, the other retries on the new head. Both blocks are in the chain. |
| return / owner's swap (A3, S) | G3 before the swap: the block is in the taken chain. Swap first: G3 fails (the head is null, not what G2 loaded) and retries on null. The loaded head can come back as the same address only through invariant 5's path, which leaves a correct chain. |
| return / owner's drop (D) | G3 before D2: counted at home in D2. D2 first: G3 fails, G2a sees `orphan()` and releases a count. The count can go below zero between D2 and D3 (a return saw `orphan()` before D3 added `owed`); D3 then lands on the true remainder, and D4 frees if that is zero. |
| last return / last return (owner gone) | `fetch_sub` returns 1 to exactly one of them; that one frees. |
| return / `free_all` on another thread | Cannot overlap: `free_all` runs when `pending` reaches zero, and a return still before G2a or G3 holds a count (its block is out). |
| `alloc`, `free`, `shrink` / each other | Cannot overlap: they take `&mut self`. |
| value's `Drop` panics | G0's guard and F's guard put the block home first; the panic goes on to the caller. |

Unwinding: no user code runs between two steps that are only sound together. `N`'s `Drop` runs at G0 and F,
before the block is published, with a guard.

## 4. Integration

- `src/treiber_channel/mod.rs`: `pub mod pool;` after `pub mod mpmc;`.
- `src/lib.rs`: `pub use treiber_channel::pool::{GK_POOL_GROW_NODES, GK_POOL_SLAB_NODES, GkPoolBox, GkTreiberPool,
  GkTreiberPoolConfig};` and a line in the crate docs' list:
  "- [`treiber_channel::pool`]: [`GkTreiberPool`], a pool of nodes one thread allocates from and any thread gives
  back to, and [`GkPoolBox`], the node it hands out."
- `src/reused_address_tests.rs`: `Point::PoolGiveBack`; the test of section 5.
- `tests/auto_traits.rs`, new rows (a `Job` there is `Send + Sync`):

  ```
  GkTreiberPoolConfig:           [true,  true,  true,  true,  true];
  GkTreiberPool<Job>:            [true,  false, true,  true,  false];
  GkTreiberPool<Job, GkRegionMemory>: [true, false, true, true, false];
  GkPoolBox<Job>:                [true,  true,  true,  true,  true];
  ```

  If the compiler disagrees with a value in the last two columns, find out which field decides it and report it;
  do not change a row to make it compile without saying so. `Send` and `Sync` are as written here.
- `Justfile`: `loom` gets `--test loom_pool`; `miri`, first line, gets `--test treiber_pool`.
- `CHANGELOG.md` under `## 0.18.0`:

  ```markdown
  - Added `GkTreiberPool<N, M>` and `GkPoolBox<N>`: a pool of nodes for intrusive jobs. One thread owns the pool and
    allocates from a private list with no atomic operation; any thread gives a node back with one compare-and-swap
    (dropping the box does it); `free` on the owner's thread needs none. It starts with one block of `slab_nodes`,
    grows by blocks of `grow_nodes` (or refuses, when `bounded`), and `shrink` frees the blocks whose nodes are all
    at home. Nodes may outlive the pool. `GkPoolBox::into_raw` / `from_raw` carry a node through `GkTreiberMpmc`,
    the parking stacks or a plain stack; `TreiberNode::drop_node` for such a node is `drop(GkPoolBox::from_raw(..))`.
  ```

- Nothing existing changes behaviour.

## 5. Verification

`tests/treiber_pool.rs` (run by `just test` and `just miri`; counts shrink under `cfg!(miri)`):

| Test | Shows |
|---|---|
| `a_freed_node_is_the_next_one_allocated` | F and A1: `free`, then `alloc` returns the same address. |
| `a_box_dropped_on_another_thread_comes_home` | G and A3: bounded pool of 1; the box is dropped on a second thread; `alloc` succeeds again. |
| `a_bounded_pool_hands_the_value_back_when_every_node_is_out` | A4: `Err(value)` with the value intact; after one comes home, `Ok`. |
| `an_unbounded_pool_grows_by_whole_blocks` | A4: `allocated()` goes `slab`, `slab + grow`, .. |
| `shrink_frees_only_blocks_whose_nodes_are_all_at_home` | S: with one node of a grown block still out `shrink() == 0`; after it came home, `grow_nodes`. |
| `shrink_frees_a_block_that_was_never_used_up` | S with fresh blocks, and an `alloc` afterwards (Miri: no stale `fresh`). |
| `a_value_is_dropped_exactly_once` | Invariant 4, one case per ending: box dropped, `free`, `into_inner` (not dropped by the pool), box dropped after the pool. A drop counter. |
| `boxes_outlive_their_pool` | D and G2a: a counting memory (as `Strict` in `tests/treiber_channel_layout.rs`); the pool is dropped with 3 boxes out, each dropped on its own thread; the count of blocks returns to zero only after the last. |
| `the_pool_is_dropped_while_its_boxes_come_home` | D against G, 200 rounds (10 under Miri) with 4 threads dropping boxes while the owner drops the pool; the memory count is zero after each round. |
| `many_threads_give_back_to_one_pool` | G against G and A3: 4 threads return, the owner allocates 100 000 times (300 under Miri) from a bounded pool of 64; every value seen once. |
| `a_heap_box_needs_no_pool` | G1: `GkPoolBox::new`, `Deref`, `into_inner`, drop. Miri: no leak. |
| `free_sends_a_foreign_box_to_its_own_pool` | F's first branch: pool A frees a box of bounded pool B (size 1); B can allocate again, A's `allocated()` is unchanged. |
| `exhausted_memory_is_an_error_not_a_panic` | `with_memory` gives `OUT_OF_MEMORY` and leaves nothing allocated; `alloc` hands the value back when growth fails. |
| `region_memory_is_given_back` | A `GkRegionMemory`: `in_use() == 0` after pool and boxes are gone, in both orders. |
| `a_panicking_drop_still_sends_the_node_home` | G0 and F guards: a value whose `Drop` panics, dropped as a box and through `free` (`catch_unwind`); a bounded pool of 1 allocates again afterwards. |
| `over_aligned_and_zero_sized_values` | `#[repr(align(64))]` and `()` values: addresses aligned, `into_raw` / `from_raw` round trip, no leak. |
| `invalid_config` | `validate`: bounded with no slab, unbounded with no growth. |
| `pooled_jobs_run_through_the_job_queue` | The use it is for: a job type whose `drop_node` is `drop(GkPoolBox::from_raw(..))`; 2 producers, each with a bounded pool of 256 and a lane, push 50 000 jobs each (500 under Miri) to 3 workers that run them and drop the boxes; a producer whose pool is empty spins until a node is home. Every job runs once; `allocated()` stays 256. Then: jobs pushed and never run are freed when the queue is dropped (drop counter). |

`src/reused_address_tests.rs`, run by the last line of `just miri`:

`a_pool_return_over_a_block_at_a_reused_address_leaves_a_usable_link`. Nodes `#[repr(align(32))]` as the others
there; pool with `slab_nodes: 0`, `grow_nodes: 1`, so every chunk holds one block.
1. `a = alloc(0)`, `b = alloc(1)`; remember `a`'s address; `drop(a)` (not `free`: the head becomes block A).
2. A `Stopped` thread at `Point::PoolGiveBack` drops `b`: it loaded A, wrote its link, and waits.
3. Owner: `shrink()` returns 1 (the inbox is taken, A's chunk is freed).
4. Owner: `c = alloc(2)` grows into a new chunk; assert its address is A's, else the run shows nothing (allocate
   further candidates and keep them until the end if the first is elsewhere, as `at_address` does). `drop(c)`.
5. Resume the thread; its first compare-and-swap must be the one that succeeds (`Stopped::resume` asserts it).
6. Owner: two `alloc`s. They take `b`'s block and then follow its link to the block at A's address, and write
   through it. Assert the two addresses.
Without `remade` in A1, and without `expose` in G2, Miri must report undefined behaviour: the builder shows both,
and the judge repeats one.

`tests/loom_pool.rs` (`#![cfg(gk_loom)]`, the `check` helper of `tests/loom_channel.rs`, a counting memory with a
`std` atomic as `Blocks` there, values that hold a loom `Arc`):

| Model | Threads | Asserts |
|---|---|---|
| `a_return_races_the_owners_take` | one drops a box; one (the owner, moved in) allocates from a bounded pool of 2 with the other node out | the `alloc` either succeeds with that node or hands the value back; a second `alloc` after the join succeeds; no node is handed out twice |
| `two_returns_race` | two drop a box each | after the join the owner allocates both nodes again, and a third `alloc` is refused |
| `a_return_races_the_pools_drop` | one drops a box, one drops the pool | the memory count is zero after the join, in every schedule |
| `two_returns_race_the_pools_drop` | two drop a box each, the model's own thread drops the pool between spawn and join (the pool is not `Sync`, so it cannot be shared; if loom explores one schedule only, move the drop into a third thread and say so) | the memory count is zero after the join |

Mutations the judge applies (each must fail the named test or model):

| Mutation | Fails |
|---|---|
| D3 computes `owed` without `fresh_left` | `boxes_outlive_their_pool` or Miri's leak check on `shrink_frees_a_block_that_was_never_used_up` |
| G2a frees when `fetch_sub` returns 0 instead of 1 | `a_return_races_the_pools_drop` (double free or leak in some schedule) |
| D2 with `Relaxed` in place of `AcqRel`, G3 with `Relaxed` in place of `Release` | a loom model reports an unsynchronised access, or none does: then say that loom cannot show this ordering here (its limit) and keep the written reason |
| A1 without `remade` | the reused-address test |

What cannot be tested here: the cost claims (unit 6 measures them), and a 32-bit target.

## 6. Gates

`just verify`, `just miri`. `grep -c 'loom_pool' Justfile` and `grep -c 'treiber_pool' Justfile` are each at
least 1. `grep -n 'GkTreiberPool' src/lib.rs tests/auto_traits.rs` finds both. The last line of `just miri`
reports at least 19 tests passed (18 before this unit).
