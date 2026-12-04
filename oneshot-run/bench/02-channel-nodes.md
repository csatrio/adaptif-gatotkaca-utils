# 02. Channel nodes: measurement of section 5

Verdict: KEPT (session 3, commit `7c3ac71`: unit 1 plus N7, the registry link in the outbox line; the lazy slab and
the lazy chunks are reverted). No cell is slower by D11 once its cause is known. The page's three pairs flag one
cell, `treiber 1:1` with 1 producer (-13.8%, the new maximum below the old minimum). Diagnosis shows that cell
takes one of three modes (about 38, 43 or 80+ M msgs/s) by where the scheduler puts the two threads, not by the
code: 0.17.1 itself measured 37.5 to 39.6 in 12 of its 23 runs of sessions 1 and 2 on this machine, and the same
probe built in both copies gives the same medians with 30 runs per round, unpinned and pinned (table below).
Sending N7 back would revert code that has no measured cost, so this was decided unattended and is reported
(session 3 section).

## Session 3: commit `7c3ac71` (registry link in the outbox line only)

Measured 2026-12-04 by `judge_nodes` (session 3): the repository at `7c3ac71` (clean) built into
`target/oneshot/new-target`, against `target/oneshot/base` (`8783c3f`, its own `target`), with
`tests/bench_treiber_channel_nodes.rs` copied into the old copy for the runs and removed afterwards. Machine, build
and commands as in session 1 below. Nothing else ran besides the desktop; the load averages before the runs (0.86
to 2.94) are the first line of each raw file and come from the benchmarks' own threads. Raw files:
`raw/02-r3-<old|new>-<file>-<n>.txt` (the page's pairs), `raw/02-r3-diag-<old|new>-<n>.txt` (six more interleaved
rounds), `raw/02-r3-probe-*.txt` (probes, source in `raw/02-r3-probe-source.rs.txt`).

### `bench_treiber_channel`, the page's three pairs

Same rules as sessions 1 and 2. Run order in each column is pair 1, 2, 3.

| cell | old runs 1, 2, 3 | new runs 1, 2, 3 | after pairs 1-2 | after pair 3 (all three) | verdict |
|---|---|---|---|---|---|
| treiber 1 prod. | 43.29, 44.30, 45.97 | 38.09, 38.74, 47.83 | -12.3%, slower | -12.6%, no change | no change |
| treiber 2 prod. | 165.76, 168.50, 165.79 | 166.72, 167.90, 167.36 | +0.1%, no change | +0.9%, no change | no change |
| treiber 3 prod. | 149.99, 148.31, 147.83 | 146.92, 147.18, 152.09 | -1.4%, no change | -0.8%, no change | no change |
| treiber 4 prod. | 134.06, 135.53, 133.01 | 130.69, 135.33, 136.61 | -1.3%, no change | +0.9%, no change | no change |
| treiber 5 prod. | 127.05, 127.66, 119.68 | 130.63, 130.19, 130.26 | +2.4%, no change | +2.5%, no change | no change |
| treiber 6 prod. | 120.90, 120.41, 119.43 | 122.94, 122.03, 121.93 | +1.5%, no change | +1.3%, no change | no change |
| treiber p50 µs | 0.7, 0.2, 0.2 | 0.2, 0.2, 0.6 | -55.6%, no change | +0.0%, no change | no change |
| treiber 1:1 1 prod. | 77.23, 43.81, 43.01 | 38.48, 37.78, 37.40 | -37.0%, slower | -13.8%, slower | no change (diagnosis) |
| treiber 1:1 p50 µs | 0.7, 0.4, 0.7 | 0.7, 0.2, 0.6 | -18.2%, no change | -14.3%, no change | no change |
| treiber b4096 1 prod. | 80.98, 43.87, 44.18 | 43.54, 48.01, 38.78 | -26.7%, no change | -1.4%, no change | no change |
| treiber b4096 2 prod. | 91.73, 88.83, 91.76 | 121.24, 89.94, 95.06 | +17.0%, no change | +3.6%, no change | no change |
| treiber b4096 3 prod. | 176.17, 155.88, 159.15 | 154.53, 154.65, 154.81 | -6.9%, slower | -2.8%, no change | no change |
| treiber b4096 4 prod. | 172.69, 176.35, 174.59 | 170.31, 170.80, 173.02 | -2.3%, no change | -2.2%, no change | no change |
| treiber b4096 5 prod. | 173.98, 174.97, 174.69 | 172.63, 173.26, 173.22 | -0.9%, no change | -0.8%, no change | no change |
| treiber b4096 6 prod. | 143.41, 142.20, 143.12 | 142.69, 143.20, 141.42 | +0.1%, no change | -0.3%, no change | no change |
| treiber b4096 p50 µs | 0.2, 0.6, 0.7 | 0.7, 0.2, 0.7 | +12.5%, no change | +16.7%, no change | no change |
| treiber lifo 1 prod. | 79.73, 38.69, 38.34 | 38.81, 38.58, 38.50 | -34.6%, no change | -0.3%, no change | no change |
| treiber lifo 2 prod. | 92.43, 92.33, 92.26 | 90.75, 93.24, 91.53 | -0.4%, no change | -0.9%, no change | no change |
| treiber lifo 3 prod. | 216.71, 215.51, 217.62 | 218.59, 213.61, 213.87 | -0.0%, no change | -1.3%, no change | no change |
| treiber lifo 4 prod. | 192.75, 196.81, 194.83 | 195.52, 191.93, 194.14 | -0.5%, no change | -0.4%, no change | no change |
| treiber lifo 5 prod. | 177.30, 179.03, 177.46 | 179.71, 179.02, 178.51 | +0.7%, no change | +0.9%, no change | no change |
| treiber lifo 6 prod. | 153.90, 153.48, 152.93 | 154.30, 157.14, 152.48 | +1.3%, no change | +0.5%, no change | no change |
| treiber lifo p50 µs | 0.2, 0.5, 0.5 | 0.2, 0.5, 0.2 | +0.0%, no change | -60.0%, no change | no change |

After pairs 1-2 three cells were slower: `treiber` 1 producer, `treiber 1:1` 1 producer and `treiber b4096` 3
producers. After the third pair only `treiber 1:1` with 1 producer is: 37.4 to 38.5 new against 43.0 to 77.2 old.

### Diagnosis: `treiber 1:1`, 1 producer

1. **Six more interleaved rounds** (`raw/02-r3-diag-*`). Old 37.74, 43.32, 43.60, 43.76, 45.18, 105.30; new 37.48,
   37.63, 37.88, 38.40, 43.31, 43.80. The ranges overlap, so the rule does not flag it. No other cell is slower
   (the 1:1 p50 is the bimodal 0.2/0.7 µs value: new 0.6-0.7 against old 0.2-0.5 there, and the pairs above had
   it the other way round).
2. **The cell is multimodal on this machine, in 0.17.1 too.** One-producer runs land near 38, near 43 or above 75
   M msgs/s. Share of runs below 40, by copy, over every raw file of the three sessions: old 13/32 (37.5 to 39.6;
   12 of them in sessions 1 and 2), unit 1 alone (`3589936`, v0) 6/14, `a54c476` 13/17, `77341b5` 3/12, vA 3/5,
   vC 4/4, `7c3ac71` 7/9. `a54c476` and `77341b5` carry the same N7 and sit at opposite ends, so the mode does not
   follow N7.
3. **The same probe in both copies** (`raw/02-r3-probe-one-*`, `-x-*`): a copy of `bench_treiber_channel.rs` with a
   test that runs `throughput(TreiberSingle, 1)` and `throughput(Treiber, 1)` 30 times each, built into each
   copy's own target folder. M msgs/s, median of 30 per round:

   | placement | old 1:1 | new 1:1 | old treiber | new treiber |
   |---|---|---|---|---|
   | unpinned, 2 rounds | 43.1, 43.5 | 43.9, 43.6 | 79.9, 44.5 | 43.4, 43.9 |
   | `taskset -c 1,2` (one CCX), 2 rounds | 106.4, 107.5 | 107.0, 109.4 | 106.8, 107.5 | 111.1, 106.2 |
   | `taskset -c 1,4` (two CCXs), 5 rounds | 45.3, 45.2, 45.6, 45.4, 45.7 | 45.3, 44.9, 45.3, 45.5, 45.5 | 45.5, 45.3, 45.5, 45.5, 45.5 | 45.9, 45.0, 45.5, 45.9, 45.6 |

   The first two cross-CCX rounds of the new copy had a low tail (31-40 M msgs/s in 12 of 60 runs, old 0 of 60)
   with the same median. It did not come back in three more rounds (0 of 90). A variant that loads the registry link
   after the outbox swap in `poll` measured the same (`-reord-`). So no cost of N7 was found.

### A build effect outside the cells: `cb unbounded`

Every new run of `bench_treiber_channel` took 16.2 to 16.9 s against 14.7 to 15.1 s for old. The time is in the
crossbeam unbounded column (crossbeam's code, which the unit does not touch): 14-37 M msgs/s with 3 to 6 producers
in the new binary against 41-60 in the old. The same slowdown is in session 1's v2 and session 2's vB and vC, and
not in the other copies. In the probe binary, built from the same library at `7c3ac71`, crossbeam ran as in old
(total 14.9 and 15.0 s against 15.2 and 15.1 s, `raw/02-r3-probe-phases-*`). It is a property of how this one test
binary is laid out, not of the channel code. It shows how far a layout change can move a cell of this benchmark.

### `bench_treiber_channel_nodes` and `bench_treiber_channel_memory`

| measure | old run 1 | old run 2 | new run 1 | new run 2 | verdict |
|---|---|---|---|---|---|
| sender churn, slab 64, ns per round | 1260 | 1256 | 1316 | 1252 | no change |
| sender churn, slab 4096, ns per round | 6808 | 6894 | 6780 | 6828 | no change |
| sender churn, slab 65 536, ns per round | 90 683 | 91 238 | 91 376 | 91 652 | no change |
| idle senders: 256 senders, one sending, M msgs/s | 81.60 | 102.84 | 96.83 | 63.71 | no change (noise) |
| idle senders: 1 sender (control), M msgs/s | 46.97 | 65.85 | 157.22 | 45.75 | no change (noise) |

`bench_treiber_channel_memory` is identical in all four runs: 64.8 KiB per idle sender with 1 producer, 1031.5 KiB
with 16. With the slab written at creation again, churn and memory are 0.17.1's.

### Changelog lines with the numbers that held

The lazy-slab line is gone with the revert. The N7 line stays as it is ("The receiver reads one cache line per
sender when it looks for jobs, not two: ..."). It states what changed in the layout. No number is added because
neither the 256-sender run nor any cell shows a gain beyond the noise, and a number would claim one.

### For the user

- `treiber 1:1` with 1 producer was flagged by the page's protocol and kept on the diagnosis above (decided
  unattended). If D11 is meant to be applied to the protocol's three runs whatever the diagnosis, N7 goes back
  (it is the whole remaining change of this unit: the `registry_next` field of `GkOutbox`).
- The one-producer cells and every p50 cell are multimodal on this machine. Three runs a side cannot tell a
  3% change there, and a layout change can move an untouched column threefold (`cb unbounded` above). A protocol
  with more runs, or pinned threads, would judge these cells better.

Session 2 verdict: BACK (commit `77341b5`). One cell is slower twice by the page's protocol (rule P2, answer D11):
`treiber b4096` with 4 producers, -3.6% after pairs 1-2 and -3.8% after the third pair, the new maximum below the
old minimum each time. Its cause is the slab written on first use (N1/N2), not the send path: the same build with
the slab written when the sender is created (vA) is back at the old numbers, and moving `take_fresh` off the inlined
path (vB) changes nothing. The benchmark creates its senders before the clock starts, so 0.17.1 paid for writing
the slab outside the measurement, and the lazy slab pays for it in the first 4096 sends of each sender, inside it.
No lazy slab can avoid that, so by P2 that part is reverted and reported: the remedy is the unit without the lazy
slab (only the registry link, N7, stays), measured below as vC and given in `target/relay/judge_nodes.md`
(session 2).

## Session 2: commit `77341b5` (lazy slab, chunk written whole)

Measured 2026-12-04 by `judge_nodes` (session 2): the repository at `77341b5` (clean) built into
`target/oneshot/new-target`, against `target/oneshot/base` (`8783c3f`, its own `target`), with
`tests/bench_treiber_channel_nodes.rs` copied into the old copy for the runs and removed afterwards. Machine, build
and commands as in session 1 below. Nothing else ran besides the desktop. The load averages in the raw files' first
lines (0.7 to 5.5) come from the benchmarks' own threads, which ran back to back. Raw files:
`raw/02-r2-<old|new>-<file>-<n>.txt` (the page's pairs) and `raw/02-r2-diag-<copy>-<round>.txt` (diagnosis).

### `bench_treiber_channel`, the page's three pairs

Same rules as session 1: a rate is slower when the new maximum is below the old minimum and the medians differ by
more than 3%; a latency (p50, µs) is slower when the new minimum is above the old maximum and the medians differ
by more than 3%.

| cell | old runs 1, 2, 3 | new runs 1, 2, 3 | after pairs 1-2 | after pair 3 (all three) | verdict |
|---|---|---|---|---|---|
| treiber 1 prod. | 79.45, 41.91, 39.89 | 45.90, 93.34, 45.63 | +14.7%, no change | +9.5%, no change | no change |
| treiber 2 prod. | 163.63, 169.02, 161.73 | 168.65, 166.36, 173.20 | +0.7%, no change | +3.1%, no change | no change |
| treiber 3 prod. | 148.11, 146.37, 144.72 | 150.19, 141.91, 145.74 | -0.8%, no change | -0.4%, no change | no change |
| treiber 4 prod. | 133.01, 134.16, 133.59 | 133.14, 133.60, 135.09 | -0.2%, no change | +0.0%, no change | no change |
| treiber 5 prod. | 127.87, 129.59, 129.71 | 118.96, 129.58, 118.51 | -3.5%, no change | -8.2%, no change | no change |
| treiber 6 prod. | 121.28, 121.27, 119.94 | 119.56, 119.89, 117.42 | -1.3%, no change | -1.4%, no change | no change |
| treiber p50 µs | 0.2, 0.2, 0.7 | 0.2, 0.2, 0.7 | +0.0%, no change | +0.0%, no change | no change |
| treiber 1:1 1 prod. | 77.37, 37.66, 43.47 | 42.53, 81.35, 44.77 | +7.7%, no change | +3.0%, no change | no change |
| treiber 1:1 p50 µs | 0.4, 0.2, 0.5 | 0.2, 0.7, 0.3 | +50.0%, no change | -25.0%, no change | no change |
| treiber b4096 1 prod. | 44.39, 43.59, 42.89 | 42.95, 44.68, 90.79 | -0.4%, no change | +2.5%, no change | no change |
| treiber b4096 2 prod. | 94.95, 98.59, 95.01 | 99.56, 112.14, 96.76 | +9.4%, faster | +4.8%, no change | no change |
| treiber b4096 3 prod. | 155.55, 157.89, 156.32 | 149.58, 152.04, 165.58 | -3.8%, slower | -2.7%, no change | no change |
| treiber b4096 4 prod. | 175.42, 174.84, 173.43 | 167.06, 170.47, 168.15 | -3.6%, slower | -3.8%, slower | slower |
| treiber b4096 5 prod. | 173.43, 173.33, 173.23 | 172.83, 171.50, 169.50 | -0.7%, no change | -1.1%, no change | no change |
| treiber b4096 6 prod. | 141.83, 142.85, 141.64 | 141.09, 143.14, 144.39 | -0.2%, no change | +0.9%, no change | no change |
| treiber b4096 p50 µs | 0.2, 0.2, 0.2 | 0.7, 0.2, 0.7 | +125.0%, no change | +250.0%, no change | no change |
| treiber lifo 1 prod. | 38.52, 38.52, 38.30 | 39.10, 39.19, 81.94 | +1.6%, no change | +1.7%, no change | no change |
| treiber lifo 2 prod. | 93.53, 91.63, 91.23 | 94.02, 94.01, 93.45 | +1.6%, no change | +2.6%, no change | no change |
| treiber lifo 3 prod. | 213.01, 215.54, 214.56 | 218.00, 218.45, 210.09 | +1.8%, no change | +1.6%, no change | no change |
| treiber lifo 4 prod. | 193.38, 194.78, 196.11 | 192.15, 195.31, 196.01 | -0.2%, no change | +0.3%, no change | no change |
| treiber lifo 5 prod. | 179.66, 179.04, 178.80 | 174.94, 179.33, 181.10 | -1.2%, no change | +0.2%, no change | no change |
| treiber lifo 6 prod. | 154.12, 151.78, 152.65 | 154.96, 154.45, 153.27 | +1.1%, no change | +1.2%, no change | no change |
| treiber lifo p50 µs | 0.2, 0.2, 0.2 | 0.5, 0.2, 0.4 | +75.0%, no change | +100.0%, no change | no change |

After pairs 1-2, `treiber b4096` with 3 producers (-3.8%) and with 4 (-3.6%) were slower. After the third pair,
3 producers overlap the old runs again; 4 producers do not: 167.1 to 170.5 new against 173.4 to 175.4 old.
`treiber lifo` with 3 producers, which sent the unit back in session 1, is now +1.6%. The b4096 p50 is bimodal
(0.2 or 0.7 µs, in the baseline too) and not slower by the rule.

### Diagnosis: `treiber b4096`, 3 and 4 producers

Interleaved rounds, each copy in its own worktree and target folder (removed afterwards):

| copy | what it is |
|---|---|
| old | `8783c3f` (0.17.1) |
| new | `77341b5` |
| vA | `77341b5`, plus `new_sender` writing the whole slab (as 0.17.1 did) before `take_fresh` hands it out |
| vB | `77341b5` with `take_fresh` called at the start of `take_node_slow` (`#[inline]`), not inlined in `try_send` |
| vC | `77341b5` without the lazy slab: 0.17.1's sender (`local` is the whole slab, written at creation) plus N7. The remedy |

M msgs/s, rounds 1-5 (old, new, vA, vB) and rounds 6-9 (old, vC, new):

| copy | b4096 3 prod.: min - max, median | b4096 4 prod.: min - max, median |
|---|---|---|
| old, rounds 1-5 | 154.14 - 158.26, 155.60 | 172.65 - 174.91, 174.29 |
| new, rounds 1-5 | 149.32 - 165.59, 153.89 | 166.26 - 173.88, 170.48 |
| vA, rounds 1-5 | 152.22 - 179.40, 155.02 | 169.33 - 175.70, 172.95 |
| vB, rounds 1-5 | 150.76 - 154.50, 151.58 | 168.43 - 172.38, 170.61 |
| old, rounds 6-9 | 154.96 - 175.67, 157.38 | 169.55 - 178.08, 172.01 |
| vC, rounds 6-9 | 154.90 - 158.57, 155.46 | 172.43 - 178.31, 174.42 |
| new, rounds 6-9 | 148.85 - 164.84, 151.16 | 168.55 - 170.80, 169.29 |

Over every run of both sessions, the copies that write the slab when a sender is created have a b4096 median of
155.7 (3 producers) and 174.0 (4 producers) for old (23 runs), and 156.7 and 173.4 for unit 1's `3589936`, session
1's v2, vA and vC (26 runs). The copies with a lazy slab (`a54c476`, its variants v1, v3, v4, v5, `77341b5`, vB: 48
runs) have 152.0 and 169.8: -2.4% to -3.0%. The loss follows the slab's first touch, not the code of the send (vA,
vB).

vC against old in rounds 6-9 showed `treiber` with 2 producers below the old range (153.2 to 163.2 against 167.1 to
170.2, -4.7%). That is noise: vC's code is session 1's v2 (unit 1 plus N7, with a helper renamed), v2 measured 162.3
to 171.3 on that cell, and old's own runs of it span 155.3 to 173.2 in this session. No other vC cell was slower.

### `bench_treiber_channel_nodes` (same file in both copies)

| measure | old run 1 | old run 2 | new run 1 | new run 2 | verdict |
|---|---|---|---|---|---|
| sender churn, slab 64, ns per round | 1199 | 1257 | 1075 | 1077 | faster |
| sender churn, slab 4096, ns per round | 6852 | 6937 | 1091 | 1136 | faster |
| sender churn, slab 65 536, ns per round | 89 811 | 90 084 | 1421 | 1462 | faster |
| idle senders: 256 senders, one sending, M msgs/s | 48.85 | 77.42 | 49.65 | 50.02 | no change |
| idle senders: 1 sender (control), M msgs/s | 48.23 | 47.72 | 90.96 | 44.98 | no change |

The churn gains come from the lazy slab, and the remedy gives them up (vC creates a sender as 0.17.1 does).

### `bench_treiber_channel_memory`

Identical in both runs of each copy, and as in session 1: 64.8 KiB (old) and 64.9 KiB (new) per idle sender with 1
producer, 1031.5 and 1031.8 KiB with 16. This file counts allocated bytes, so it cannot show first touch.

### For the user

Reverted under D11 / P2, against the page's N1: the lazy slab costs 2.4% to 3% in `treiber b4096` with 3 and 4
producers on this machine, because the benchmark keeps sender creation out of the clock. What it saves: about 60 KiB
of resident memory per idle sender with the default slab (64.6 to 4.6 KiB, session 1's probe below), and 1.1x
(slab 64) to 63x (slab 65 536) on creating a sender, sending once and dropping it (table above). The code is in
commit `77341b5` (`take_fresh`, the `fresh` fields of `GkSender`, the two first-touch tests) if that trade is
wanted.

## Session 1: commit `a54c476` (lazy slab and lazy chunks)

Measured 2026-12-04 by the relay node `judge_nodes` (session 1), on the unit's commit `a54c476` (the "new" copy)
against the old copy `target/oneshot/base` (commit `8783c3f`, 0.17.1).

Session 1 verdict: BACK. One cell is slower twice (rule P2, answer D11): `treiber lifo` with 3 producers, -4.0% after
pairs 1-2 and -4.3% after the third pair, the new maximum below the old minimum each time. Its cause, found with variant
builds: a grown chunk's nodes are written one at a time by `take_fresh` (N4), not in one pass when the chunk is grown. A
variant that keeps the slab untouched until first use but writes a chunk whole when it grows (V5 below) shows no slower
cell, and the slab's gains (sender churn, resident memory of an idle sender) stay.

### Machine and build

The machine of `00-baseline.md`: AMD Ryzen 5 4600G, 6 cores / 12 threads, governor `performance`, 38 GiB, Linux
7.0.0-44-generic, `rustc 1.100.0`. Release profile with Cargo's defaults, system allocator, no `RUSTFLAGS`, builds
through `sccache`. Nothing else running besides the desktop (Xorg, htop and this session at a few % CPU); the load
average before each run is the first line of each raw file (0.93 to 3.48, the benchmarks' own threads).

Each copy builds into its own target folder: the old copy into `target/oneshot/base/target`, the new one (the
repository at `a54c476`, clean) into `target/oneshot/new-target`, the variants into their own worktrees' `target`.
`tests/bench_treiber_channel_nodes.rs` was copied into the old copy for the runs and removed afterwards.

### Commands

In each copy, in the page's order (old channel, new channel, old nodes, new nodes, old memory, new memory), twice,
then a third pair of `bench_treiber_channel` because cells were slower after two:

```sh
cargo test --release --test bench_treiber_channel -- --ignored --nocapture --test-threads=1          # 15 s each
cargo test --release --test bench_treiber_channel_nodes -- --ignored --nocapture --test-threads=1  # old 10 s, new 0.5 s
cargo test --release --test bench_treiber_channel_memory -- --ignored --nocapture --test-threads=1   # 0.6 s
```

(new copy: the same with `CARGO_TARGET_DIR=target/oneshot/new-target`). Every run exited 0. Raw output:
`raw/02-<old|new>-<file>-<n>.txt`, n = 1, 2 (and 3 for `bench_treiber_channel`).

### `bench_treiber_channel`: the treiber columns and the ping-pong p50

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

### Diagnosis: which part of the unit moves `treiber lifo`, 3 producers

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

### `bench_treiber_channel_nodes` (new file; same file in both copies)

| measure | old run 1 | old run 2 | new run 1 | new run 2 | verdict |
|---|---|---|---|---|---|
| sender churn, slab 64, ns per round | 1237 | 1289 | 1092 | 1004 | faster |
| sender churn, slab 4096, ns per round | 7092 | 6960 | 1172 | 793 | faster |
| sender churn, slab 65 536, ns per round | 90 472 | 89 875 | 1452 | 1460 | faster |
| idle senders: 256 senders, one sending, M msgs/s | 66.62 | 48.66 | 48.73 | 48.85 | no change |
| idle senders: 1 sender (control), M msgs/s | 43.07 | 43.42 | 43.78 | 47.27 | no change |

The churn rounds use only the slab, so v5 keeps these numbers (not measured on v5). The 256-sender case shows no
gain from the registry link sharing the outbox line on this machine.

### `bench_treiber_channel_memory`

Heap bytes (what the memory hands out), identical in both runs of each copy: the treiber rows are unchanged within
0.3 KiB (64.8 to 64.9 KiB per idle sender with 1 producer, 1031.5 to 1031.8 KiB with 16). This benchmark counts
allocated bytes, not resident ones, so it cannot show first touch.

Resident memory, probed separately (a test in a scratch copy: 256 idle senders of the default config, `VmRSS`
from `/proc/self/statm` before and after creating them, first round in a fresh process): 16 528 KiB for 256
senders on `3589936` (64.6 KiB per sender), 1172 KiB on `a54c476` (4.6 KiB per sender). Later rounds in the same
process reuse memory that is already resident and say nothing.

### The changelog lines with the numbers that held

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
