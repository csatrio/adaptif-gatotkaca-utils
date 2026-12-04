# 02. The channel's own nodes: first touch on first use, and one line per sender

**Status**: specified, not built. **Scope**: how a `GkSender` hands out nodes it has never used, and where the
registry link of a thread channel lives. **Out of scope**: the order in which a sender looks for a node once the
fresh ones are gone, the inbox, `pending`, the return batches, every public signature.
**Decisions it rests on**: S6, P2 (mine); candidates C1 and C2 of `FINDINGS.md`. **Depends on**: unit 1.
**Owns**: `src/treiber_channel/mod.rs` (`GkSender`, `GkOutbox`, `GkThreadChannel`, `new_sender`, `grow`,
`shrink`, the sender's `Drop`, `link_nodes` removed), new `tests/treiber_channel_nodes.rs`, new
`tests/bench_treiber_channel_nodes.rs`, `Justfile` (`miri` recipe), `CHANGELOG.md`.
**Facts** (commit `8783c3f`): `new_sender` calls `link_nodes((*channel).slab, nodes, null)` and `grow` calls
`link_nodes(chunk_nodes(chunk), len, null)`; no other caller. `GkThreadChannel` holds `inbox: CachePadded<..>`,
`outbox: CachePadded<GkOutbox>` and then `registry_next`, so the link is on a third line. `GkOutbox` is
`{ head: AtomicPtr, gone: AtomicBool }`. Nothing unverified.

## 1. Interfaces and data

No public signature changes.

`GkSender` gains two private fields, after `local`:

```rust
/// Nodes this sender never used: `fresh_left` of them, from `fresh` on, in the slab or in the chunk grown last.
/// Their memory is untouched until they are handed out, one at a time, before the inbox is looked at.
fresh: *mut GkJobNode<T, M>,
fresh_left: usize,
```

Invariant: when `fresh_left > 0`, `fresh .. fresh + fresh_left` lies inside one block of this thread channel
(the slab, or the chunk at the head of `chunks`), no node in it was ever in `local`, the outbox or the inbox, and
none of its bytes was written by the channel. When `fresh_left == 0`, `fresh` is not read.

`GkOutbox` gains the link:

```rust
/// The outbox head, the owner-gone flag and the registry link share a cache line: the receiver reads all three
/// when it visits a sender, and writes the link only when a sender joins or leaves its list.
struct GkOutbox<T, M: GkChannelMemory> {
    head: AtomicPtr<GkJobNode<T, M>>,
    gone: AtomicBool,
    /// Link in the registry stack, then in the receiver's private list.
    registry_next: Link<GkThreadChannel<T, M>>,
}
```

`GkThreadChannel::registry_next` is removed. Layout: `GkOutbox` must fit in 64 bytes, which is what the claim
"one line" depends on; assert it at compile time in `alloc_channel`:
`const { assert!(size_of::<GkOutbox<T, M>>() <= 64) };`.

## 2. Behaviour

**N1. A new sender** (`new_sender`): no `link_nodes`. `local: ptr::null_mut()`, `fresh: (*channel).slab`,
`fresh_left: nodes`. With `nodes == 0` the slab pointer is dangling and is never read (`fresh_left == 0`).

**N2. Taking a node** (`try_send`). The order is `local`, then fresh, then the slow path:

```rust
let node = self.local;
// BRANCH: a node that came home is the common case; then one never used; else the inbox, or grow
let node = if !node.is_null() {
    // Safety: local nodes are valid and owned by this sender.
    self.local = unsafe { (*node).next.load(Ordering::Relaxed) };
    node
} else if let Some(node) = self.take_fresh() {
    node
} else {
    match self.take_node_slow() { .. as today .. }
};
```

```rust
/// A node this sender never used, if one is left. Its link is written here; its payload stays uninitialised.
#[inline(always)]
fn take_fresh(&mut self) -> Option<*mut GkJobNode<T, M>> {
    // BRANCH: the slab and the last chunk are used up
    if self.fresh_left == 0 {
        return None;
    }
    let node = self.fresh;
    // Safety: `fresh_left` nodes from `fresh` on lie in one block of this thread channel and were never handed
    // out, so the node is ours and `add(1)` stays in the block or one past its end.
    unsafe {
        (&raw mut (*node).next).write(Link::new(ptr::null_mut()));
        self.fresh = node.add(1);
    }
    self.fresh_left -= 1;
    Some(node)
}
```

The link is written through a raw place, so no reference to an uninitialised node is made.

**N3. The slow path** (`take_node_slow`): unchanged up to the growth; then

```rust
// BRANCH: the memory is exhausted; like a full bounded channel, wait for a node to come home
self.grow()?;
self.take_fresh()
```

**N4. Growing** (`grow`): allocates the chunk, writes its header, puts it at the head of `chunks`, adds `len` to
`allocated`, as today; then `self.fresh = chunk_nodes::<T, M>(chunk); self.fresh_left = len;` and returns
`Some(())`. It is called only with `fresh_left == 0` and `local` and the inbox empty, so no fresh node is lost.
`link_nodes` has no caller left: remove it.

**N5. `shrink`**. After the inbox was moved into `local` and every chunk's `home` was set to 0, and before the
nodes of `local` are counted:

```rust
// The nodes never used are at home too. They are in one block: a chunk, or the slab (which is never freed).
let fresh_chunk = if self.fresh_left == 0 { ptr::null_mut() } else { Self::chunk_of(first, ptr::null_mut(), self.fresh) };
// BRANCH: the fresh nodes are in a chunk
if !fresh_chunk.is_null() {
    (*fresh_chunk).home += self.fresh_left;
}
```

After the count, and before the loop that frees: `let fresh_freed = !fresh_chunk.is_null() && (*fresh_chunk).home
== (*fresh_chunk).len;`. After the loop: `if fresh_freed { self.fresh_left = 0; }`. Nothing else in `shrink`
changes; `chunk_of` is called with `self.fresh` only while `fresh_left > 0`, because a `fresh` one past the end of
a block can equal the first address of another block.

**N6. Dropping the sender**: `let mut home = unsafe { count_chain(self.local) } + self.fresh_left;`. The rest is
unchanged.

**N7. The registry link**: every `(*channel).registry_next` becomes `(*channel).outbox.registry_next`, and
`alloc_channel` builds the outbox with `registry_next: Link::new(ptr::null_mut())`. `TreiberNode::next` for
`GkThreadChannel` returns `&self.outbox.registry_next`. No ordering changes: the link stays a `std` atomic used
`Relaxed`, written by `register` before the channel is published and afterwards by the receiver only.

Cost: a send that finds `local` non-null runs the instructions it runs today. A send that takes a fresh node runs
one compare, one store and two adds more than a send from `local`; that is the first `slab_nodes` sends of a
sender and the first `grow_nodes` after each growth.

## 3. Invariants and failure analysis

1. `allocated == nodes in local + fresh_left + nodes in the inbox + nodes away`. The sender's drop computes
   "away" from it, and `pending` depends on that number being exact: too high and the thread channel is never
   freed, too low and it is freed while a node is away (use after free). N6 is the line that keeps it.
2. A node is linked into a chain only after its `next` was written (N2), so `count_chain`, `drop_jobs`,
   `reverse_chain` and `shrink` never read an unwritten link.
3. `shrink` frees a chunk only when `home == len`, and fresh nodes count as home (N5), so a chunk with fresh nodes
   and none away is freed, and `fresh` is then dead (`fresh_left = 0`).
4. The receiver never sees a fresh node: fresh nodes are reachable only through `GkSender::fresh`.

Safety comment for N2 as written above. No new shared access, so no race matrix: `fresh` and `fresh_left` are the
owner's alone, and the link's moves between two fields of the same allocation.

What a wrong build looks like: N6 forgotten leaks every thread channel whose sender had fresh nodes (the leak test
below, and Miri's leak check); N5 forgotten keeps a chunk for ever or, worse, frees one and leaves `fresh` inside
it (Miri: use after free in the test that sends after `shrink`).

## 4. Integration

- Module docs of `treiber_channel`, first section: after "so a warm sender never allocates" add "A node is first
  written when it is first used, so a sender that sends little touches little of its slab." In "Waking the
  receiver" nothing changes.
- `Justfile`, `miri` recipe, second line: add `--test treiber_channel_nodes`.
- `CHANGELOG.md` under `## 0.18.0`:

  ```markdown
  - A `GkSender` no longer writes every node of its slab when it is created, nor every node of a chunk when it
    grows: a node is first touched when it is first used. A sender that sends little touches little (an idle
    sender no longer costs 64 KiB of resident memory), and creating one costs the same for any `slab_nodes`.
    Sends from nodes that came home are unchanged.
  - The receiver reads one cache line per sender when it looks for jobs, not two: the link of its list of senders
    now sits beside the outbox head.
  ```

  The judge replaces the two lines with the measured numbers once the benchmark ran (section 5).
- Nothing breaks for users; no migration.

## 5. Verification

New file `tests/treiber_channel_nodes.rs` (run by `just test` and `just miri`):

| Test | Guards against |
|---|---|
| `a_new_sender_leaves_its_slab_untouched` | N1 undone. A `GkChannelMemory` that fills every block it hands out with `0xA5` and remembers the block whose size is `64 * 16` (the slab of 64 `u64` nodes). After `sender()`, every byte of that block is still `0xA5`. Fails on 0.17.1. |
| `a_send_touches_only_the_node_it_uses` | Same memory; after 3 sends (not received), the bytes from `3 * 16` on are still `0xA5`. |
| `a_grown_chunk_is_touched_node_by_node` | Slab 2, grow 8: after 3 sends the chunk block (the only block of its size) has its header and first node written and the rest `0xA5`. |
| `shrink_frees_a_chunk_whose_other_nodes_were_never_used` | N5: slab 2, grow 4; send 3, receive 3, `shrink() == 4`, `allocated() == 2`; then 3 more sends succeed and `allocated() == 6`. |
| `shrink_keeps_a_chunk_with_a_node_away` | N5: slab 1, grow 4; send 2, receive none: `shrink() == 0`; receive both: `shrink() == 4`. |
| `a_send_after_shrink_does_not_use_the_freed_chunk` | N5's `fresh_left = 0`: slab 1, grow 4; send 2, receive 2, `shrink()`, then send 5 and receive them in order. Under Miri a stale `fresh` is a use after free. |
| `a_sender_with_fresh_nodes_gives_its_memory_back` | N6: a `GkRegionMemory`; for each of: never sent; 1 of 4 slab nodes used; slab used and 2 of 4 chunk nodes used; the same with 3 values still in the channel when the sender is dropped and received afterwards. Drop everything: `region.in_use() == 0`. |
| `a_bounded_sender_is_full_after_its_slab` | Bounded, slab 4: 4 sends succeed, the 5th is `Full`, one receive (and its return) makes room. Guards the fresh path against handing out more than the slab. |
| `fifo_across_fresh_and_returned_nodes` | 10 000 values (200 under Miri) through slab 8, grow 8, received while sending: order kept, nothing lost. |

The existing suites (`treiber_channel*`, `loom_channel*`) must pass unchanged: they are the proof that N7 moved a
field and nothing else.

New file `tests/bench_treiber_channel_nodes.rs`, measurement only (`#[ignore]`, the header comment and `within_limit`
of `tests/bench_treiber_channel.rs`; it uses only API that exists in 0.17.1, so the same file runs in the old
copy):

- `bench_sender_churn`: create a sender, send one `u64`, drop it; a receiver thread drains. 20 000 rounds, median of
  5: nanoseconds per round, for `slab_nodes` 64, 4096 and 65 536.
- `bench_idle_senders`: 256 senders exist, one sends 500 000 `u64` and a receiver drains: M msgs/s, median of 5.
  And the same with 1 sender, as the control.

Measurement (the judge of this unit runs it; the builder only checks the files run):

1. The old copy is `target/oneshot/base` (made by the `baseline` node, at `8783c3f`, with its own target folder). Copy
   `tests/bench_treiber_channel_nodes.rs` into it.
2. Twice, in this order: old `bench_treiber_channel`, new `bench_treiber_channel`, old
   `bench_treiber_channel_nodes`, new `bench_treiber_channel_nodes`, old `bench_treiber_channel_memory`, new
   `bench_treiber_channel_memory`. Command, in each copy:
   `cargo test --release --test <file> -- --ignored --nocapture --test-threads=1`. Nothing else running; note the
   load average before each pair.
3. Per cell of the `treiber`, `treiber 1:1`, `treiber b4096` and `treiber lifo` columns and the ping-pong p50:
   old min and max, new min and max. A cell is slower if the new maximum is below the old minimum (for a rate) and
   the medians differ by more than 3%.
4. Any slower cell: a third pair. Still slower: the unit goes back (rule P2), with the cell and the numbers.
5. Results go to `oneshot-run/bench/02-channel-nodes.md`: machine, commands, load, the table of old and new, the
   verdict per cell (faster, slower, no change), and the two changelog lines rewritten with the numbers that held
   (idle KiB per sender, nanoseconds per churn round, M msgs/s with 256 senders).

Loom: no new model; `just loom` must pass as it is. Miri: the new file, plus the existing suites.

Mutations the judge applies (each must fail the named test):

| Mutation | Fails |
|---|---|
| N6 without `+ self.fresh_left` | `a_sender_with_fresh_nodes_gives_its_memory_back` |
| N5 without the `fresh_left = 0` after a freed chunk | `a_send_after_shrink_does_not_use_the_freed_chunk` under Miri |
| N5 without counting fresh nodes as home | `shrink_frees_a_chunk_whose_other_nodes_were_never_used` |
| `take_fresh` without the bound check on `fresh_left` | `a_bounded_sender_is_full_after_its_slab` |

## 6. Gates

`just verify`, `just miri`. `grep -n 'link_nodes' src/` finds nothing. `grep -n 'registry_next'
src/treiber_channel/mod.rs` shows no line with `(*channel).registry_next` or `self.registry_next`. The file
`oneshot-run/bench/02-channel-nodes.md` exists and has a line `Verdict:` (written by the judge).
