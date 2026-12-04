# 02. Channel nodes: measurement of section 5

Measured 2026-12-04 by the relay node `judge_nodes` (session 1), on the unit's commit `a54c476` (the "new" copy)
against the old copy `target/oneshot/base` (commit `8783c3f`, 0.17.1).

Verdict: BACK. One cell is slower twice (rule P2, answer D11): `treiber lifo` with 3 producers, -4.0% after pairs
1-2 and -4.3% after the third pair, the new maximum below the old minimum each time. Its cause, found with variant
builds: a grown chunk's nodes are written one at a time by `take_fresh` (N4), not in one pass when the chunk is
grown. A variant that keeps the slab untouched until first use but writes a chunk whole when it grows (V5 below)
shows no slower cell, and the slab's gains (sender churn, resident memory of an idle sender) stay.

## Machine and build

The machine of `00-baseline.md`: AMD Ryzen 5 4600G, 6 cores / 12 threads, governor `performance`, 38 GiB, Linux
7.0.0-44-generic, `rustc 1.100.0`. Release profile with Cargo's defaults, system allocator, no `RUSTFLAGS`, builds
through `sccache`. Nothing else running besides the desktop (Xorg, htop and this session at a few % CPU); the load
average before each run is the first line of each raw file (0.93 to 3.48, the benchmarks' own threads).

Each copy builds into its own target folder: the old copy into `target/oneshot/base/target`, the new one (the
repository at `a54c476`, clean) into `target/oneshot/new-target`, the variants into their own worktrees' `target`.
`tests/bench_treiber_channel_nodes.rs` was copied into the old copy for the runs and removed afterwards.

## Commands

In each copy, in the page's order (old channel, new channel, old nodes, new nodes, old memory, new memory), twice,
then a third pair of `bench_treiber_channel` because cells were slower after two:

```sh
cargo test --release --test bench_treiber_channel -- --ignored --nocapture --test-threads=1          # 15 s each
cargo test --release --test bench_treiber_channel_nodes -- --ignored --nocapture --test-threads=1  # old 10 s, new 0.5 s
cargo test --release --test bench_treiber_channel_memory -- --ignored --nocapture --test-threads=1   # 0.6 s
```

(new copy: the same with `CARGO_TARGET_DIR=target/oneshot/new-target`). Every run exited 0. Raw output:
`raw/02-<old|new>-<file>-<n>.txt`, n = 1, 2 (and 3 for `bench_treiber_channel`).

## `bench_treiber_channel`: the treiber columns and the ping-pong p50

Throughput in M msgs/s (a rate: slower when the new maximum is below the old minimum and the medians differ by more
than 3%); ping-pong p50 in µs (a latency: slower when the new minimum is above the old maximum and the medians differ
by more than 3%). Percentages are new median against old median.

| cell | old runs 1, 2, 3 | new runs 1, 2, 3 | after pairs 1-2 | after pair 3 (all three) | verdict |
|---|---|---|---|---|---|
| treiber 1 prod. | 40.82, 40.37, 46.93 | 39.85, 41.44, 45.46 | +0.1%, no change | +1.5%, no change | no change |
| treiber 2 prod. | 159.79, 168.65, 163.42 | 166.89, 171.35, 162.60 | +3.0%, no change | +2.1%, no change | no change |
| treiber 3 prod. | 145.33, 142.37, 147.62 | 136.03, 144.45, 147.37 | -2.5%, no change | -0.6%, no change | no change |
| treiber 4 prod. | 132.82, 132.58, 135.86 | 133.57, 128.50, 134.74 | -1.3%, no change | +0.6%, no change | no change |
| treiber 5 prod. | 128.65, 126.79, 129.01 | 129.71, 128.10, 129.75 | +0.9%, no change | +0.8%, no change | no change |
| treiber 6 prod. | 120.30, 118.79, 121.11 | 120.47, 120.18, 121.25 | +0.7%, no change | +0.1%, no change | no change |
| treiber p50 µs | 0.7, 0.5, 0.2 | 0.2, 0.7, 0.2 | -25.0%, no change | -60.0%, no change | no change |
| treiber 1:1 1 prod. | 44.73, 39.10, 37.54 | 39.15, 37.96, 43.00 | -8.0%, no change | +0.1%, no change | no change |
| treiber 1:1 p50 µs | 0.4, 0.5, 0.4 | 0.2, 0.7, 0.2 | -0.0%, no change | -50.0%, no change | no change |
| treiber b4096 1 prod. | 47.79, 46.19, 43.84 | 39.20, 44.87, 43.22 | -10.5%, slower | -6.4%, no change | no change |
| treiber b4096 2 prod. | 96.82, 90.40, 89.36 | 83.60, 114.39, 95.17 | +5.8%, no change | +5.3%, no change | no change |
| treiber b4096 3 prod. | 155.43, 176.95, 154.65 | 153.04, 152.61, 148.46 | -8.0%, slower | -1.8%, no change | no change |
| treiber b4096 4 prod. | 174.51, 175.29, 175.18 | 172.20, 173.69, 166.74 | -1.1%, no change | -1.7%, no change | no change |
| treiber b4096 5 prod. | 173.64, 146.31, 174.27 | 170.09, 174.05, 170.49 | +7.6%, no change | -1.8%, no change | no change |
| treiber b4096 6 prod. | 142.80, 142.33, 143.36 | 142.14, 141.55, 140.71 | -0.5%, no change | -0.9%, no change | no change |
| treiber b4096 p50 µs | 0.6, 0.6, 0.5 | 0.7, 0.2, 0.2 | -25.0%, no change | -66.7%, no change | no change |
| treiber lifo 1 prod. | 38.51, 80.74, 38.51 | 38.85, 38.46, 38.73 | -35.2%, no change | +0.6%, no change | no change |
| treiber lifo 2 prod. | 91.87, 91.56, 93.02 | 92.92, 93.77, 93.20 | +1.8%, no change | +1.4%, no change | no change |
| treiber lifo 3 prod. | 216.03, 215.86, 213.70 | 206.30, 208.34, 206.52 | -4.0%, slower | -4.3%, slower | slower |
| treiber lifo 4 prod. | 197.05, 195.84, 194.74 | 191.01, 195.82, 189.06 | -1.5%, no change | -2.5%, no change | no change |
| treiber lifo 5 prod. | 176.25, 180.54, 177.68 | 174.02, 176.31, 178.87 | -1.8%, no change | -0.8%, no change | no change |
| treiber lifo 6 prod. | 153.57, 157.46, 153.04 | 152.28, 153.36, 151.86 | -1.7%, no change | -0.8%, no change | no change |
| treiber lifo p50 µs | 0.2, 0.2, 0.4 | 0.4, 0.2, 0.2 | +50.0%, no change | +0.0%, no change | no change |

The cells marked slower after pairs 1-2 were `treiber b4096` with 1 and 3 producers and `treiber lifo` with 3. After
the third pair the two `b4096` cells overlap the old runs again (both are bimodal in `00-baseline.md`); `treiber lifo`
with 3 producers does not: 206.3 to 208.3 new against 213.7 to 216.0 old, and 213.5 to 216.3 in the baseline's two
runs. No cell is faster by the rule.

## Diagnosis: which part of the unit moves `treiber lifo`, 3 producers

Interleaved runs of `bench_treiber_channel` (one copy after the other, rounds repeated), each copy in its own
worktree and target folder, all removed afterwards. Raw: `raw/02-diag-<copy>-<round>.txt`.

| copy | what it is |
|---|---|
| old | `8783c3f` (0.17.1) |
| v0 | `3589936`: unit 1 done, before unit 2 |
| v1 | `a54c476` with N7 undone: fresh nodes only |
| v2 | `3589936` plus N7 only: the registry link in the outbox line, nodes written as in 0.17.1 |
| v3 | `a54c476` with `take_fresh` called first in `take_node_slow` instead of in `try_send` (same order, not inlined) |
| v4 | `a54c476` with `grow` also writing every node's link of the new chunk at once |
| v5 | `a54c476` with `grow` as in 0.17.1 (chunk written and chained into `local` at once); the slab stays fresh |
| new | `a54c476` |

`treiber lifo`, 3 producers, M msgs/s:

| copy | runs | values | min - max | median |
|---|---|---|---|---|
| old | 8 | 214.31, 219.82, 214.99, 212.68, 212.98, 215.51, 217.34, 208.76 | 208.76 - 219.82 | 214.65 |
| v0 | 14 | 214.73, 213.18, 212.71, 216.50, 212.39, 212.38, 216.46, 211.95, 215.83, 215.02, 214.45, 213.21, 218.82, 211.75 | 211.75 - 218.82 | 213.83 |
| v1 | 3 | 208.16, 208.87, 207.36 | 207.36 - 208.87 | 208.16 |
| v2 | 3 | 216.71, 213.56, 205.01 | 205.01 - 216.71 | 213.56 |
| v3 | 3 | 208.88, 207.11, 202.30 | 202.30 - 208.88 | 207.11 |
| v4 | 3 | 217.24, 209.62, 211.78 | 209.62 - 217.24 | 211.78 |
| v5 | 5 | 215.17, 217.38, 216.92, 211.20, 214.97 | 211.20 - 217.38 | 215.17 |
| new | 14 | 209.21, 207.06, 208.57, 207.75, 206.70, 206.02, 208.07, 212.33, 208.82, 209.31, 206.34, 209.73, 211.22, 214.53 | 206.02 - 214.53 | 208.69 |

Reading: the cell follows the fresh nodes (v1, v3 and new near 208; old, v0 and v2 near 214). It is not the
registry link (v2), and not the inlining of `take_fresh` into `try_send` (v3 keeps the loss). It is the chunk: in this
benchmark each sender grows to 57 344 - 196 608 nodes for its 500 000 sends (a probe printed `allocated()` at the end
of each producer of three runs), so 10% to 40% of the measured sends take a node of a chunk that `take_fresh` writes
for the first time, not the "first `grow_nodes` after each growth" the page's cost paragraph expects. Writing the
chunk when it grows (v4 partly, v5 fully as 0.17.1 does) brings the cell back. In rounds 10-14, old against v5
(5 runs each) shows no slower cell in any treiber column or p50; old against new in the same rounds shows `treiber
lifo` 4 producers slower (-3.3%) and 3 producers at -1.5%.

## `bench_treiber_channel_nodes` (new file; same file in both copies)

| measure | old run 1 | old run 2 | new run 1 | new run 2 | verdict |
|---|---|---|---|---|---|
| sender churn, slab 64, ns per round | 1237 | 1289 | 1092 | 1004 | faster |
| sender churn, slab 4096, ns per round | 7092 | 6960 | 1172 | 793 | faster |
| sender churn, slab 65 536, ns per round | 90 472 | 89 875 | 1452 | 1460 | faster |
| idle senders: 256 senders, one sending, M msgs/s | 66.62 | 48.66 | 48.73 | 48.85 | no change |
| idle senders: 1 sender (control), M msgs/s | 43.07 | 43.42 | 43.78 | 47.27 | no change |

The churn rounds use only the slab, so v5 keeps these numbers (not measured on v5). The 256-sender case shows no
gain from the registry link sharing the outbox line on this machine.

## `bench_treiber_channel_memory`

Heap bytes (what the memory hands out), identical in both runs of each copy: the treiber rows are unchanged within
0.3 KiB (64.8 to 64.9 KiB per idle sender with 1 producer, 1031.5 to 1031.8 KiB with 16). This benchmark counts
allocated bytes, not resident ones, so it cannot show first touch.

Resident memory, probed separately (a test in a scratch copy: 256 idle senders of the default config, `VmRSS`
from `/proc/self/statm` before and after creating them, first round in a fresh process): 16 528 KiB for 256
senders on `3589936` (64.6 KiB per sender), 1172 KiB on `a54c476` (4.6 KiB per sender). Later rounds in the same
process reuse memory that is already resident and say nothing.

## The changelog lines with the numbers that held

For the version of the unit that writes a chunk whole when it grows (V5; the next judge measures it again):

```markdown
- A `GkSender` no longer writes every node of its slab when it is created: a slab node is first touched when it
  is first used. An idle sender with the default slab costs about 5 KiB of resident memory, not 65 KiB, and
  creating a sender, sending one value and dropping it takes 0.8 to 1.5 µs whatever `slab_nodes` is (before:
  1.2 µs with 64 nodes, 7 µs with 4096, 90 µs with 65 536). A chunk an unbounded sender grows into is still written
  whole when it grows, and sends from nodes that came home are unchanged.
- The receiver reads one cache line per sender when it looks for jobs, not two: the link of its list of senders
  now sits beside the outbox head.
```
