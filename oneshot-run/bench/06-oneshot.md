Finding (B4, rule P2 / D11): `bench_treiber_mpmc` throughput, `treiber` P 2 C 4 is slower in both pairs (old 16.0, 14.0; new 13.6, 13.6 M jobs/s; -9.3%, the new maximum below the old minimum 14.0). The source of the timed path is unchanged since 0.17.1 (the only change to `mpmc.rs` is the handle-count check in `GkMpmcRef::clone`, which the benchmark runs once per worker before the clock starts), and four more interleaved rounds overlap completely (old 14.0-16.3, new 13.4-16.2, medians +0.7%): see "B4" below.

# 06. The oneshot and the node pool: measurements on this machine

Measured 2026-12-04 by the relay node `bench` (session 1). The new file `tests/bench_treiber_oneshot.rs` (commit
`373da75`) is run on the repository at that commit; B4 compares that code (the final library code of 0.18.0: no
library file changed after `4a196fd`) with the old copy `target/oneshot/base` (commit `8783c3f`, 0.17.1).

## Machine and build

- CPU: AMD Ryzen 5 4600G with Radeon Graphics, 6 cores / 12 threads, 1 socket, 1.4 to 4.31 GHz, governor
  `performance` (`lscpu`, `/sys/.../scaling_governor`). 38 GiB RAM.
- Kernel: Linux 7.0.0-44-generic. Toolchain: `rustc 1.100.0 (0ef1bc386 2026-11-09)`.
- Profile: release. `Cargo.toml` has no `[profile.release]` and `~/.cargo/config.toml` sets only `[profile.dev]`, so
  Cargo's defaults apply: `opt-level = 3`, thin-local LTO, `codegen-units = 16`, `panic = "unwind"`, no debug or
  overflow assertions, no `target-cpu`. System allocator. Builds through `sccache`; no `RUSTFLAGS`.
- No pinning, no governor change (no root). Nothing else running besides the desktop. The load average before each
  run is the first line of its raw file: 0.56 to 1.82 for the new tests, 1.48 to 4.16 for B4 (the benchmarks' own
  threads; the runs follow each other without a pause).
- Each copy builds into its own target folder: the repository into `target` for the new tests and into
  `target/oneshot/new-target` for B4, the old copy into `target/oneshot/base/target`.

## Commands

The new tests, in the repository, each test on its own (`--exact`), twice, then the page's command once for the whole
file (exit 0, 3 passed, 24.9 s, `raw/06-whole-file-1.txt`):

```sh
cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1 --exact bench_spin_polls     # 3.6 s, 3.6 s
cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1 --exact bench_pool_nodes     # 1.9 s, 1.8 s
cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1 --exact bench_oneshot_calls  # 19.2 s, 19.3 s
cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1                              # 24.9 s
```

B4, one copy after the other, pair 1 then pair 2 (each pair: old channel, new channel, old mpmc, new mpmc):

```sh
cd target/oneshot/base && cargo test --release --test bench_treiber_channel -- --ignored --nocapture --test-threads=1   # 14.8 s, 14.9 s
CARGO_TARGET_DIR=target/oneshot/new-target cargo test --release --test bench_treiber_channel -- --ignored --nocapture --test-threads=1  # 15.2 s, 15.2 s
cd target/oneshot/base && cargo test --release --test bench_treiber_mpmc -- --ignored --nocapture --test-threads=1      # 42.0 s, 41.4 s
CARGO_TARGET_DIR=target/oneshot/new-target cargo test --release --test bench_treiber_mpmc -- --ignored --nocapture --test-threads=1     # 41.4 s, 41.0 s
```

then four interleaved rounds (old, new) of `--exact bench_mpmc_throughput` of `bench_treiber_mpmc` (31 s each).
Every run exited 0. Raw output: `raw/06-<test>-<n>.txt`, `raw/06-b4-<old|new>-<file>-<n>.txt`,
`raw/06-b4-diag-<old|new>-bench_mpmc_throughput-<n>.txt`.

Each number is the median of 5 rounds inside one run; a latency is the run (of 5) with the median p50. Threads,
channels, pools and lanes are made before the clock starts, and the timed threads start on a `Barrier`. Every reply
or freed node is summed and the sums are asserted (they held in every run).

## B1. `bench_oneshot_calls`

Run 1 (`raw/06-bench_oneshot_calls-1.txt`):

```
oneshot calls: thousand calls per second (median of 5; 100000 calls per client, u64 -> u64 + 1)
         clients          1          2          4   1 client round trip p50 / p99 / max, µs (run with the median p50)
treiber + pooled     1533.8     4769.2     8625.0   0.6 / 1.1 / 21.2
  treiber + heap     1691.1     3767.4     7195.9   0.6 / 1.1 / 35.8
 cb + bounded(1)      703.0     1185.0     1779.7   0.9 / 8.4 / 318.3
   std + sync(1)      125.0      280.0      449.4   7.8 / 10.4 / 39.8
   mpmc + pooled     1740.4     3682.4     5894.2   0.5 / 1.0 / 18.6
      cb workers      799.0     1593.2     3049.8   0.8 / 4.4 / 35.5
```

In run 2 the treiber and mpmc rows are within 1.5% of run 1, the crossbeam rows within 11% (`cb + bounded(1)`, two
clients). Run 2 (`raw/06-bench_oneshot_calls-2.txt`): treiber + pooled 1536.3, 4763.2, 8611.3; treiber + heap
1698.7, 3754.3, 7252.9; cb + bounded(1) 664.2, 1057.2, 1746.4; std + sync(1) 124.3, 281.4, 458.5; mpmc + pooled
1733.4, 3628.3, 5918.5; cb workers 804.1, 1649.1, 3150.3.

- `treiber + pooled` against `cb + bounded(1)`: faster, 2.2x with one client, 4.0x with two, 4.8x with four; p99
  1.1 against 8.4 µs. Against `std + sync(1)`: faster, 12x, 17x and 19x; p50 0.6 against 7.8 µs.
- `treiber + pooled` against `treiber + heap` (what the pool alone buys): **slower with one client**, 0.91x (1534
  against 1691 thousand calls/s; 1536 against 1699 in run 2), faster with two (1.27x) and four (1.20x). Why the pool
  is 9% slower with one client was not diagnosed (this page measures and reports; it changes no code).
- `mpmc + pooled` against `cb workers` (4 workers both): faster, 2.2x, 2.3x and 1.9x; p99 1.0 against 4.4 µs.
- One client: every treiber and mpmc row has p50 0.5-0.6 µs and p99 1.0-1.1 µs. The one-client rates include an
  `Instant::now()` pair per call (the round-trip timing), in every row alike.

## B2. `bench_pool_nodes`

Run 1 (`raw/06-bench_pool_nodes-1.txt`); "pool / Box" is pool divided by Box (for ns per pair, lower is better):

```
pool nodes: 64-byte nodes, GkTreiberPool against Box (median of 5)
                                            case         pool          Box pool / Box
          same thread: alloc + free, ns per pair         3.37         9.98      0.34x
    other thread frees (bounded 4096), M nodes/s        24.89         6.37      3.90x
          jobs: 2 producers, 4 workers, M jobs/s        39.44        12.45      3.17x
```

Run 2: 3.39 against 9.99 ns; 25.53 against 6.40 M nodes/s (3.99x); 38.91 against 11.77 M jobs/s (3.31x).

- Same thread: faster, 2.96x (3.4 ns against 10.0 ns per alloc and free).
- Other thread frees, a producer on a bounded pool of 4096 and a consumer dropping through `GkTreiberChannel`:
  faster, 3.9x to 4.0x (24.9 and 25.5 against 6.4 M nodes/s).
- Jobs, 2 producers with a bounded pool of 4096 each and 4 workers on `GkTreiberMpmc`: faster, 3.2x to 3.3x (39.4
  and 38.9 against 12.5 and 11.8 M jobs/s). The `Box` control allocates in the producer's loop too (see "Decided
  unattended" below).

## B3. `bench_spin_polls`

Run 1 (`raw/06-bench_spin_polls-1.txt`):

```
spin_polls: ping-pong round trip, µs (30000 round trips, unbounded treiber, run with the median p50 of 5)
spin_polls       p50       p99       max
         0       7.5      10.4     220.9
         1       7.5      10.4     306.9
         4       7.5      10.9      35.7
        16       0.7       1.2      30.3
        64       0.7       1.1      35.9
```

Run 2: p50 7.5, 7.6, 7.6, 0.7, 0.7 µs; p99 10.6, 10.3, 10.5, 1.2, 1.1 µs.

With 0, 1 or 4 polls the receiver parks before the reply arrives and every round trip pays two wake-ups (p50 7.5
µs, as `std mpsc`); from 16 polls, the default `GK_SPIN_POLLS`, it does not (0.7 µs, 10.7x lower). 64 polls gives
no gain over 16 on this machine. For the user's tuning only (decision P4): no default was changed.

## B4. The last look: 0.17.1 against the final code

Rules: as `02-channel-nodes.md`. A rate is slower when the new median is more than 3% below the old one and the new
maximum is below the old spread's minimum; a latency (µs, ms) the other way round. The old spread of a cell is the
lowest and highest of every old run recorded for it: the baseline's two runs and the nine old runs of unit 2's
judge (sessions 1-3) for `bench_treiber_channel`, the baseline's two runs for `bench_treiber_mpmc` (unit 2's judge
recorded none), and this page's old runs. Percentages are new median against old median of this page's runs.

After pair 1 three cells were slower: `treiber b4096` 3 producers (153.37 against 159.55, -3.9%, below 153.44),
mpmc throughput P 1 C 4 (10.6 against 11.2) and P 2 C 4 (13.6 against 16.0). Pair 2 was run for both files.

`bench_treiber_channel`, M msgs/s and µs, runs of pair 1, pair 2:

| cell | old | new | old spread | new / old median | verdict |
|---|---|---|---|---|---|
| treiber 1 prod. | 40.24, 44.38 | 42.03, 43.07 | 39.89 – 79.45 (11 earlier runs) | +0.6% | no change |
| treiber 1:1 1 prod. | 38.89, 44.01 | 45.67, 88.62 | 37.54 – 77.45 (11 earlier runs) | +62.0% | no change |
| treiber b4096 1 prod. | 38.54, 44.04 | 43.79, 87.97 | 38.54 – 82.9 (11 earlier runs) | +59.6% | no change |
| treiber lifo 1 prod. | 38.57, 38.55 | 38.7, 79.92 | 38.3 – 83.08 (11 earlier runs) | +53.8% | no change |
| treiber 2 prod. | 159.98, 165.77 | 166.02, 158.21 | 158.53 – 169.02 (11 earlier runs) | -0.5% | no change |
| treiber b4096 2 prod. | 91.7, 92.37 | 93.29, 93.54 | 88.83 – 137.6 (11 earlier runs) | +1.5% | no change |
| treiber lifo 2 prod. | 92.9, 91.18 | 91.35, 93.31 | 91.18 – 93.53 (11 earlier runs) | +0.3% | no change |
| treiber 3 prod. | 145.55, 146.63 | 149.29, 141.3 | 138.32 – 149.99 (11 earlier runs) | -0.5% | no change |
| treiber b4096 3 prod. | 159.55, 154.21 | 153.37, 178.06 | 153.44 – 178.93 (11 earlier runs) | +5.6% | no change |
| treiber lifo 3 prod. | 211.62, 216.0 | 221.18, 214.94 | 211.62 – 217.62 (11 earlier runs) | +2.0% | no change |
| treiber 4 prod. | 135.03, 132.39 | 134.58, 135.96 | 132.39 – 135.86 (11 earlier runs) | +1.2% | no change |
| treiber b4096 4 prod. | 178.91, 171.62 | 174.86, 175.88 | 171.62 – 178.91 (11 earlier runs) | +0.1% | no change |
| treiber lifo 4 prod. | 194.13, 195.41 | 195.35, 196.49 | 192.75 – 198.41 (11 earlier runs) | +0.6% | no change |
| treiber 5 prod. | 127.62, 128.66 | 129.43, 129.28 | 119.68 – 130.4 (11 earlier runs) | +0.9% | no change |
| treiber b4096 5 prod. | 171.66, 174.29 | 173.01, 172.72 | 146.31 – 174.97 (11 earlier runs) | -0.1% | no change |
| treiber lifo 5 prod. | 179.45, 178.79 | 181.62, 179.76 | 175.25 – 180.54 (11 earlier runs) | +0.9% | no change |
| treiber 6 prod. | 119.5, 120.8 | 119.84, 119.73 | 118.79 – 121.28 (11 earlier runs) | -0.3% | no change |
| treiber b4096 6 prod. | 142.55, 143.1 | 142.8, 142.26 | 141.64 – 144.44 (11 earlier runs) | -0.2% | no change |
| treiber lifo 6 prod. | 153.42, 154.93 | 153.12, 154.21 | 151.77 – 157.46 (11 earlier runs) | -0.3% | no change |
| treiber p50 µs | 0.7, 0.2 | 0.2, 0.7 | 0.2 – 0.7 (11 earlier runs) | +0.0% | no change |
| treiber 1:1 p50 µs | 0.5, 0.4 | 0.5, 0.7 | 0.2 – 0.7 (11 earlier runs) | +33.3% | no change |
| treiber b4096 p50 µs | 0.7, 0.2 | 0.7, 0.2 | 0.2 – 0.7 (11 earlier runs) | +0.0% | no change |
| treiber lifo p50 µs | 0.4, 0.2 | 0.2, 0.2 | 0.2 – 0.5 (11 earlier runs) | -33.3% | no change |

`bench_treiber_mpmc`, the `treiber` column, M jobs/s (throughput) and ms (blocking), runs of pair 1, pair 2:

| cell | old | new | old spread | new / old median | verdict |
|---|---|---|---|---|---|
| mpmc blocking ms P1 C4 | 11.6, 11.5 | 11.5, 11.5 | 11.5 – 11.8 (2 earlier runs) | -0.4% | no change |
| mpmc blocking ms P2 C8 | 12.0, 11.9 | 11.9, 11.9 | 11.9 – 12.1 (2 earlier runs) | -0.4% | no change |
| mpmc blocking ms P4 C8 | 23.0, 23.1 | 23.2, 23.0 | 23.0 – 23.1 (2 earlier runs) | +0.2% | no change |
| mpmc throughput P1 C2 | 37.0, 24.7 | 40.6, 19.7 | 24.5 – 43.7 (2 earlier runs) | -2.3% | no change |
| mpmc throughput P1 C4 | 11.2, 12.5 | 10.6, 12.6 | 11.2 – 12.5 (2 earlier runs) | -2.1% | no change |
| mpmc throughput P1 C8 | 13.6, 15.3 | 15.8, 15.2 | 13.6 – 15.3 (2 earlier runs) | +7.3% | no change |
| mpmc throughput P2 C2 | 16.6, 19.8 | 15.5, 17.3 | 15.3 – 19.8 (2 earlier runs) | -9.9% | no change |
| mpmc throughput P2 C4 | 16.0, 14.0 | 13.6, 13.6 | 14.0 – 16.1 (2 earlier runs) | -9.3% | **slower twice** |
| mpmc throughput P2 C8 | 13.3, 15.5 | 14.7, 12.9 | 12.3 – 15.5 (2 earlier runs) | -4.2% | no change |
| mpmc throughput P4 C2 | 22.1, 19.3 | 21.0, 20.7 | 18.9 – 22.1 (2 earlier runs) | +0.7% | no change |
| mpmc throughput P4 C4 | 17.2, 16.7 | 17.2, 16.6 | 16.7 – 18.3 (2 earlier runs) | -0.3% | no change |
| mpmc throughput P4 C8 | 16.0, 18.7 | 16.8, 16.7 | 16.0 – 18.7 (2 earlier runs) | -3.5% | no change |

The one-producer channel cells and the p50 cells are multimodal, as `00-baseline.md` found (pair 2's new run had
`treiber 1:1`, `b4096` and `lifo` near 80-88 M msgs/s with one producer, against 38-46 in the other runs).

### Diagnosis of mpmc P 2 C 4

1. The source of the timed path did not change: `git diff 8783c3f HEAD -- src/treiber_channel/mpmc.rs` is the
   import of `retained` and `retained(self.refs.fetch_add(..))` in `GkMpmcRef::clone`. The benchmark clones the
   queue once per worker, before `start`.
2. Four more interleaved rounds of `bench_mpmc_throughput` (`raw/06-b4-diag-*`), the whole throughput table:

| cell | old rounds 1-4 | new rounds 1-4 | new / old median |
|---|---|---|---|
| P 1 C 2 | 21.8, 45.6, 21.0, 19.2 | 24.9, 24.3, 44.0, 22.5 | +15.0% |
| P 1 C 4 | 13.4, 12.3, 10.0, 11.3 | 14.5, 10.5, 11.2, 10.8 | -6.8% |
| P 1 C 8 | 13.3, 15.5, 14.2, 16.2 | 13.5, 11.7, 13.7, 12.2 | -13.5% |
| P 2 C 2 | 20.0, 17.0, 16.0, 16.8 | 19.9, 20.6, 17.7, 17.4 | +11.2% |
| P 2 C 4 | 14.0, 14.2, 15.2, 16.3 | 15.1, 16.2, 13.4, 14.5 | +0.7% |
| P 2 C 8 | 13.6, 15.7, 15.1, 13.1 | 15.7, 13.9, 12.6, 13.1 | -5.9% |
| P 4 C 2 | 16.9, 18.5, 21.3, 18.4 | 18.2, 22.5, 22.1, 20.5 | +15.4% |
| P 4 C 4 | 17.5, 17.4, 17.6, 17.0 | 17.6, 16.0, 18.3, 17.0 | -0.9% |
| P 4 C 8 | 17.3, 16.5, 16.4, 16.6 | 16.7, 18.1, 18.0, 16.2 | +4.8% |

   P 2 C 4 overlaps completely (old 14.0-16.3, new 13.4-16.2, +0.7%). The other cells move by -13.5% to +15.4%
   between the copies, in both directions, with the same source: on this machine one round of this table moves
   more than the 3% the rule looks for. Over all six runs P 2 C 4 is old 16.0, 14.0, 14.0, 14.2, 15.2, 16.3
   (median 14.7) and new 13.6, 13.6, 15.1, 16.2, 13.4, 14.5 (median 14.05, -4.4%).
3. Conclusion: no cause in the code is found. The cell is reported as the page requires (slower twice in the
   protocol's pairs), with this evidence that it is noise of the table, for the final judge to weigh.

Verdict: DONE with one finding. `bench_treiber_channel`: no treiber cell slower after pair 2 (the one flagged after
pair 1, `treiber b4096` 3 producers, is 178.06 in pair 2). `bench_treiber_mpmc`: the `treiber` throughput cell P 2
C 4 is slower twice by the page's rule (first line of this file); the diagnosis finds no change of the timed code
and no difference in four more interleaved rounds.

## Decided unattended

- Latency numbers are the run with the median p50 of 5, not the best of 5 as `bench_treiber_channel` does: the
  page's section 1 says each number is a median of `ROUNDS`.
- B1 times each call only with one client (the page asks for the round trip of one client); the rates with two and
  four clients carry no timing.
- B2 "jobs": the `Box` control allocates each node in the producer's loop, as the pool does, rather than before the
  clock as `bench_mpmc_throughput` does: the question is the cost of the node's allocation and free, which
  allocating before the clock would leave out of the control only.
- B2 "other thread frees" and "jobs": both contenders run through the same channel (`GkTreiberChannel::new()`,
  unbounded) or queue (`GkTreiberMpmc::new()`), so only the node's home differs.
- B4's old spread is the widest record of old runs (baseline and unit 2's judge, plus this page's old runs). For
  `bench_treiber_mpmc`, which unit 2's judge did not measure, it is the baseline's two runs plus this page's.

## Not measured

Async receivers (`K = Waker`, `.await`), green threads (a `GkWaiter` that is not an OS thread), more than 4 clients
or workers, `GkRegionMemory`, pools that grow (B2 uses bounded pools of 4096; B1 the default pool), `shrink`, and any
other machine. The numbers name this Ryzen 5 4600G only; README's tables (Apple M3) stay as they are (P3).
