# oneshot-run: result

Written 2026-12-04 by the relay's last node (`final`, claude-opus-5-5, session 1), at branch `oneshot`. Version
0.18.0 is built and **not released**: no tag, no publish, no push and no merge were made. `master` and every
remote-tracking ref and tag are as they were at the start (checked against `target/relay/refs.start`).

## What was built, unit by unit

| Unit | Page | Commits | What is in the tree |
|---|---|---|---|
| baseline | - | `402c2bb` | `bench/00-baseline.md`: 0.17.1 measured on this machine (old spread, bimodal cells named) |
| 1 fixes | `01-fixes.md` | `3b81420`, `3589936` | `recv_timeout(Duration::MAX)` waits without a limit instead of panicking; a channel or job queue with more than `isize::MAX` handles aborts (`retained`); version 0.18.0 |
| 2 channel nodes | `02-channel-nodes.md` | `a54c476`, `f48af71`, `77341b5`, `0f9959f`, `7c3ac71`, `a1d8ef1` | Only N7 is kept: the registry link sits in `GkOutbox`, on the outbox head's cache line (with a compile-time size check). The lazy slab and the lazy chunks were built, measured slower and reverted (see below). `tests/treiber_channel_nodes.rs` (7 tests), `tests/bench_treiber_channel_nodes.rs` |
| 3 pool | `03-pool.md` | `af18db1`, `6f8a481` | `GkTreiberPool`, `GkTreiberPoolConfig`, `GkPoolBox`, `GK_POOL_SLAB_NODES`, `GK_POOL_GROW_NODES`; 18 tests, 4 loom models, a forced interleaving under Miri with address reuse |
| 4 slot | `04-slot.md` | `8be095b`, `3912a0c`, `2fa42a2` | `GkWaiter`, `GkWakeHandle`, `GkThreadWaiter`, `GkThreadWakeHandle`, `GkTaskThreadWaiter`, `GkOneshotSlot`, `GkOneshotAbandoned`; 22 tests, 7 loom models |
| 5 oneshot | `05-oneshot.md` | `fd5b389`, `4a196fd` | `GkOneshotNode`, `GkOneshotSender`, `GkOneshotReceiver`, `GkOneshotPool`, `gk_oneshot`, `gk_oneshot_with`, `GkTreiberPool::oneshot`; 31 tests, 6 loom models |
| 6 benchmarks | `06-bench.md` | `373da75`, `ecfdbee` | `tests/bench_treiber_oneshot.rs`; `bench/06-oneshot.md` |
| 7 documents | `07-docs.md` | `1321432` | README sections (pool, oneshot, waiters, benchmark, safety), AGENTS rows and four doctest recipes, CHANGELOG `## 0.18.0`, crate description |
| final | - | `f16dcb7`, and the commit of this file | README wording of the oneshot benchmark (medians of 5 rounds in one run) |

## Gates, run by the final node (clean tree)

| Gate | Result | Time |
|---|---|---|
| `just verify` (check, test, loom, doc, msrv, publish-dry) at `1321432`, and again at `f16dcb7` | exit 0, exit 0 | 53 s, 52 s (warm) |
| `just miri` at `1321432` | exit 0, no FAILED, HANG or UB; the forced-interleaving line 19 passed | 287 s |
| `MIRIFLAGS="-Zmiri-many-seeds=0..4" just miri` | exit 0: 60 seed runs (4 per suite), no FAILED, panic or UB; the last line sets its own flags | 346 s (the seeds run in parallel) |

New files in the gates: `treiber_pool` 18, `treiber_oneshot_slot` 22, `treiber_oneshot` 31 (30 under Miri, the tokio
test ignored there), `treiber_channel_nodes` 7, `loom_pool` 4, `loom_oneshot` 13, `auto_traits` 2, 39 doctests
(README and AGENTS included). `just miri` took 200 s before this work and takes 287 s now; `just verify` 53 s, as
before.

## Benchmarks (AMD Ryzen 5 4600G, 6 cores / 12 threads, Linux 7.0, rustc 1.100, release)

- A call through `GkTreiberChannel` on a pooled oneshot: 0.6 µs p50, 1.1 µs p99; 1.5 M calls/s with one client,
  8.6 M with four; 2.2x to 4.8x crossbeam with a `bounded(1)` per call, 12x to 19x `std`. Pooled against heap
  oneshot: 1.2x to 1.3x with 2 and 4 clients, **0.9x with one** (not diagnosed). (`bench/06-oneshot.md`)
- Pool against `Box` for 64-byte nodes: 3.4 against 10.0 ns per alloc and free; 3.9x when another thread frees;
  3.2x for `GkTreiberMpmc` jobs.
- `spin_polls`: 0 to 4 give a 7.5 µs p50 round trip, 16 (the default) and 64 give 0.7 µs. No default was changed.
- 0.17.1 against the final code: no cell of `bench_treiber_channel` slower. `bench_treiber_mpmc` throughput `treiber`
  P 2 C 4 measured slower in both pairs of the protocol (-9.3%); its timed code is unchanged since 0.17.1, and four
  more interleaved rounds overlap (old 14.0-16.3, new 13.4-16.2). Kept, see "decided unattended".
- Unit 2: the lazy slab and lazy chunks cost up to 4% on `treiber lifo` 3 producers and `treiber b4096` 4 producers
  (the first touch of cold memory moves into the timed sends) and were reverted. What is left (N7) shows no gain
  beyond the noise and no cost found; one cell (`treiber 1:1`, one producer, -13.8%) follows thread placement.

## Decided unattended (from every baton)

- baseline: the `treiber` column of `bench_treiber_mpmc` added to the old spread; Markdown tables of the raw output.
- fixes: the handle-count test's configurations; judge: no runtime test for the wiring of `retained` at the two
  clone sites (the page's grep guards it).
- nodes, builder: test details (chunk found by its allocation, link offset found from the data, `with_return_batch(1)`
  for the bounded test, `CHURN_LAG = 64` in the churn benchmark).
- nodes, judge: session 1 reverted only the lazy chunk; session 2 reverted the lazy slab too (its cost is intrinsic,
  so no builder round could make it neutral) and renamed `link_nodes` to `write_nodes`; session 3 kept N7 although
  the protocol's three runs flag `treiber 1:1` one producer: 0.17.1 itself lands on the same values in 12 of 23
  runs, and the same source in both copies gives equal medians (60 to 150 runs per copy and placement). The N7
  changelog line has no number.
- pool: A3 takes its first block through A1's `take_local` (one `remade` for both, which makes the page's A1
  mutation catchable); `shrink` also nulls `fresh`; `GkPoolBox::new` allocates through `Box`; the job-queue test's
  end checks the shared counting memory; judge: D2's `AcqRel` kept, its comment corrected.
- slot: the cell wrapper's `new` became `const`; the loom thread switch is a separate alias (`wait_thread`) so
  `GkThreadWaker` is unchanged; shared `finish` and `register`; no `Debug` for `GkOneshotAbandoned`;
  `timeouts_race_completions` delay 0-99 µs; judge: the missing C3a/C3b test went back to the builder as a patch.
- oneshot: `into_payload` reads the cell and forgets it; `#[allow(clippy::type_complexity)]` keeps the page's
  signature of `GkTreiberPool::oneshot`; no `Debug` for the node and the ends; RD's drop order; test sizes; the
  node's derived auto traits `[true, true, true, false, false]` (the payload's `UnsafeCell`); judge: added the test
  for `try_recv` and the future recycling on `DISCONNECTED` itself.
- bench: a latency is the round with the median p50; B1 times calls with one client only; B2's `Box` control
  allocates in the loop; B4's old spread uses every recorded old run and covers the mpmc `treiber` column.
- docs: new benchmark tables only under the oneshot section (the Apple M3 tables untouched); the pool recipe in AGENTS
  uses a plain stack, README's uses `GkTreiberMpmc`; the "Costs" changelog bullet names the mpmc finding; the
  run-loop waiter returns when it has no job left.
- final: the mpmc P 2 C 4 cell does not go back to a unit. The timed path (`GkTreiberMpmc` push and `try_reap`) is
  0.17.1's code: `git diff 8783c3f HEAD -- src/treiber_channel/mpmc.rs` is a docs sentence and `retained(..)` in
  `GkMpmcRef::clone`, which runs before the clock, and that is a defect fix, exempt under D11 in any case. No unit
  changed the code it times, so there is nothing to send back or revert; it is reported in the changelog's "Costs".

## Pages that were wrong, and what was built instead

- `01-fixes.md` section 6: the greps need `-r`; with `-rn` they give what the page expects.
- `02-channel-nodes.md` N7: `(*channel).outbox.registry_next` does not compile on rustc 1.100
  (`dangerous_implicit_autorefs`); built `(*channel).outbox.deref().registry_next`. Section 2 "Cost" counts only
  instructions; the first touch of cold memory is the cost that showed. Section 4's memory number needs a probe
  (`bench_treiber_channel_memory` counts allocations). Section 5's mutations name code the revert removed (the
  nearest ones were run). The channel benchmark keeps sender creation out of the clock, so it can only charge a
  change that moves work from creation to use.
- `03-pool.md` section 5: 500 jobs under Miri overrun `within`'s limit (Miri fails weak CAS 80% of the time, and the
  backoff is costly there); built 300. The A1 mutation fails the test only with A3 through A1. Section 2: D2's
  `Release` half carries no edge; D3 does (the code is correct either way).
- `04-slot.md` section 5: mutation 1's named tests cannot fail for it; built
  `a_waiter_that_does_not_park_frees_the_slot_at_once` (fails under Miri). Mutation 4 is a leak, not a double free.
- `05-oneshot.md` section 5: 200 calls under Miri overrun the limit; built 50. Mutation "RV does not recycle" fails
  only in its "spent, not recycled" form.
- `07-docs.md`: "a sender touches a node first when it uses it" is false after the revert; the README says what N7
  does instead. The AGENTS `recv` row also names the spin before a handle is asked for. The N7 changelog line has no
  number (none held).

## Unverified

- `GkOneshotSlot` and the pool's give-back call `compare_exchange` / `store` / `fetch_sub` through a `&Atomic*` that
  the other side may free as soon as the operation lands: the `Arc::drop` pattern (rust-lang/rust#55005). Miri
  accepts it.
- Loom cannot see the pool's two `Relaxed`-able orderings (plain blocks, `std` links); Miri reports a data race for
  each when weakened.
- Why a pooled oneshot is 0.9x a heap one with one client. Whether the mpmc P 2 C 4 and channel `treiber 1:1` cells
  are anything but noise beyond the rounds run. Only this machine was measured.

## Left for the user

- **The release**: tag, publish and push were not made; the changelog's `## 0.18.0` has no date. `master` is not
  merged.
- If D11 is meant literally on the protocol's runs, N7 goes back (judge_nodes session 3 says what to remove).
- Pre-existing in 0.17.1 (outside every unit): `GkTreiberMpmc` with `with_rescue_after(Duration::MAX)` panics in
  `try_reap` (`mpmc.rs`, `now + delay / 2` in `steal`); the fix would be `checked_add`.
- `Debug` for `GkOneshotNode`, `GkOneshotSender`, `GkOneshotReceiver`, `GkOneshotAbandoned` (no page asked for it;
  users cannot add it later).
- The runner's check text "lacks link_nodes in src (fresh nodes are handed out by a bump pointer)" is out of date
  after the revert (the grep itself still passes).
- From `DECISIONS.md`, "Left for later", none of it built: one waiting abstraction for the whole crate (or a bridge);
  a bounded `GkSender::send` that parks through `GkWaiter`; `send_many` and a lane `push_chain`; loom models for
  `GkTreiberMpmc`; returning pool nodes in batches; a receiver that does not walk idle senders.

## Disk

After the close-out (`git worktree remove --force target/oneshot/base`, no scratch worktree existed, `git worktree
prune`; the B4 build folder `target/oneshot/new-target` and a lint folder of the final node deleted): `target/miri`
361 MiB, `target/loom` 367 MiB, `target` 2.4 GiB in all (both included). They are kept: the runner's last check
builds into them again. `/home` has 230 GiB free. The relay's batons and logs are in `target/relay/`.
