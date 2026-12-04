# Baseline: 0.17.1 on this machine

Measured 2026-12-04 by the relay node `baseline`, on the untouched tree (branch `oneshot` at `e4a3305`, whose code is
0.17.1) and on the old copy `target/oneshot/base` (commit `8783c3f`, 0.17.1, its own target folder). Later pages
compare against "the old spread": the lower and higher value of the two runs below, per cell.

## Machine

- CPU: AMD Ryzen 5 4600G with Radeon Graphics, 6 cores / 12 threads (1 socket), 1.4 to 4.31 GHz, governor
  `performance`. 38 GiB RAM.
- Kernel: Linux 7.0.0-44-generic.
- Toolchain: `rustc 1.100.0 (0ef1bc386 2026-11-09)`; Miri on `cargo 1.102.0-nightly (ede6cefea 2026-11-11)`.
- Release profile: `Cargo.toml` has no `[profile.release]` section and `~/.cargo/config.toml` sets only `[profile.dev]`,
  so Cargo's defaults apply: `opt-level = 3`, `lto = false` (thin local), `codegen-units = 16`, `panic = "unwind"`,
  no debug or overflow assertions, no `target-cpu`. Global allocator: the system's. Builds go through `sccache`; the
  benchmark commands set no `RUSTFLAGS`.
- Load: nothing else running besides the desktop (Xorg and htop at a few % CPU). The load average before each run
  (in the raw files) rises from 1.37 to 3.13 because of the benchmarks' own threads.

## Gates on the untouched tree

Gate: `just verify` passed (exit 0) in 52.6 s wall time (warm build, sccache).
Miri: `just miri` passed (exit 0) in 200.0 s wall time (no `MIRIFLAGS`; 12 suites, 135 tests).

## Commands

In `/home/csatrio/rust-dev/adaptif-gatotkaca-utils/target/oneshot/base` (never with `CARGO_TARGET_DIR`), after one
`cargo test --release --test <file> --no-run` build (7 s), twice in the order channel, mpmc, memory, one after the
other:

```sh
cargo test --release --test bench_treiber_channel -- --ignored --nocapture --test-threads=1          # 15.1 s, 15.1 s
cargo test --release --test bench_treiber_mpmc -- --ignored --nocapture --test-threads=1             # 41.5 s, 41.8 s
cargo test --release --test bench_treiber_channel_memory -- --ignored --nocapture --test-threads=1   # 0.7 s, 0.6 s
```

Raw output, with `uptime` before each run: `raw/base-<file>-<n>.txt`, n = 1 and 2.

## The old spread (treiber columns of `bench_treiber_channel`)

Throughput, M msgs/s, lower – higher of the two runs:

| producers | treiber | treiber 1:1 | treiber b4096 | treiber lifo |
|---|---|---|---|---|
| 1 | 44.51 – 45.66 | 43.92 – 77.45 | 46.94 – 82.90 | 42.87 – 83.08 |
| 2 | 158.53 – 161.78 | - | 91.73 – 137.60 | 91.30 – 91.67 |
| 3 | 138.32 – 145.82 | - | 153.44 – 178.93 | 213.52 – 216.31 |
| 4 | 132.82 – 133.95 | - | 173.19 – 175.72 | 193.93 – 198.41 |
| 5 | 129.39 – 130.40 | - | 172.35 – 173.76 | 175.25 – 179.17 |
| 6 | 119.06 – 119.11 | - | 142.59 – 144.44 | 151.77 – 153.50 |

Ping-pong round trip p50, microseconds, lower – higher:

| channel | p50 |
|---|---|
| treiber | 0.2 – 0.6 |
| treiber 1:1 | 0.4 – 0.4 |
| treiber b4096 | 0.5 – 0.7 |
| treiber lifo | 0.4 – 0.4 |

For reference, the `treiber` column of `bench_treiber_mpmc` throughput (M jobs/s), lower – higher:

| P | C | treiber |
|---|---|---|
| 1 | 2 | 24.5 – 43.7 |
| 1 | 4 | 11.2 – 12.4 |
| 1 | 8 | 14.7 – 15.3 |
| 2 | 2 | 15.3 – 16.8 |
| 2 | 4 | 15.5 – 16.1 |
| 2 | 8 | 12.3 – 14.4 |
| 4 | 2 | 18.9 – 19.9 |
| 4 | 4 | 17.8 – 18.3 |
| 4 | 8 | 17.1 – 17.2 |

Reading the spread: some cells are bimodal on this machine. With one producer, `treiber 1:1`, `treiber b4096` and
`treiber lifo` were near 45 in run 1 and near 80 in run 2 (76% to 94% apart), while `treiber` stayed at 45.
`treiber b4096` was 92 or 138 with two producers (50%) and 153 or 179 with three (17%); the ping-pong p50 of
`treiber` was 0.2 or 0.6 µs; the mpmc `treiber` cell P 1, C 2 was 24.5 or 43.7. Every other treiber cell of the
channel throughput moved by at most 5.4% between the runs. A comparison against the bimodal cells needs more than
two runs per side before it calls a difference.

## `bench_treiber_channel`, run 1

Before the run: `07:44:11 up 2 days, 11:13,  1 user,  load average: 1,37, 0,95, 0,60`

> throughput, M msgs/s (median of 5; 500000 u64 per producer, 1 consumer)

| producers | treiber | treiber 1:1 | treiber b4096 | treiber lifo | cb unbounded | cb b4096 | std mpsc | treiber b / cb b |
|---|---|---|---|---|---|---|---|---|
| 1 | 44.51 | 43.92 | 46.94 | 42.87 | 27.84 | 32.75 | 37.44 | 1.43x |
| 2 | 158.53 | - | 137.60 | 91.30 | 41.98 | 10.40 | 12.79 | 13.23x |
| 3 | 145.82 | - | 153.44 | 216.31 | 47.82 | 7.37 | 9.74 | 20.83x |
| 4 | 132.82 | - | 173.19 | 198.41 | 49.52 | 7.76 | 9.96 | 22.32x |
| 5 | 129.39 | - | 173.76 | 175.25 | 55.46 | 7.09 | 11.52 | 24.50x |
| 6 | 119.06 | - | 142.59 | 151.77 | 46.62 | 8.07 | 13.29 | 17.67x |

> ping-pong round trip, microseconds (30000 round trips, best of 5 by p50)

|  | p50 | p99 | max |
|---|---|---|---|
| treiber | 0.6 | 1.1 | 75.1 |
| treiber 1:1 | 0.4 | 0.8 | 32.3 |
| treiber b4096 | 0.7 | 1.1 | 32.6 |
| treiber lifo | 0.4 | 0.9 | 32.2 |
| cb unbounded | 0.6 | 1.6 | 33.1 |
| cb b4096 | 0.2 | 0.3 | 370.0 |
| std mpsc | 7.2 | 9.7 | 47.7 |

## `bench_treiber_channel`, run 2

Before the run: `07:45:08 up 2 days, 11:14,  1 user,  load average: 3,03, 1,47, 0,80`

> throughput, M msgs/s (median of 5; 500000 u64 per producer, 1 consumer)

| producers | treiber | treiber 1:1 | treiber b4096 | treiber lifo | cb unbounded | cb b4096 | std mpsc | treiber b / cb b |
|---|---|---|---|---|---|---|---|---|
| 1 | 45.66 | 77.45 | 82.90 | 83.08 | 28.14 | 37.47 | 29.82 | 2.21x |
| 2 | 161.78 | - | 91.73 | 91.67 | 36.58 | 10.36 | 12.29 | 8.85x |
| 3 | 138.32 | - | 178.93 | 213.52 | 46.13 | 7.42 | 9.15 | 24.12x |
| 4 | 133.95 | - | 175.72 | 193.93 | 49.92 | 7.57 | 10.14 | 23.22x |
| 5 | 130.40 | - | 172.35 | 179.17 | 43.17 | 7.09 | 11.88 | 24.32x |
| 6 | 119.11 | - | 144.44 | 153.50 | 44.55 | 8.03 | 13.48 | 17.99x |

> ping-pong round trip, microseconds (30000 round trips, best of 5 by p50)

|  | p50 | p99 | max |
|---|---|---|---|
| treiber | 0.2 | 0.3 | 19.4 |
| treiber 1:1 | 0.4 | 1.2 | 46.3 |
| treiber b4096 | 0.5 | 0.8 | 46.3 |
| treiber lifo | 0.4 | 1.1 | 34.8 |
| cb unbounded | 0.6 | 1.7 | 35.9 |
| cb b4096 | 0.2 | 0.4 | 62.6 |
| std mpsc | 7.2 | 9.9 | 55.4 |

## `bench_treiber_mpmc`, run 1

Before the run: `07:44:26 up 2 days, 11:13,  1 user,  load average: 1,73, 1,05, 0,64`

> blocking: 20000 jobs per producer, one in 500 sleeps 1ms; wall time, median of 5

| P | C | treiber | reap-only | cb channel | cb injector | cb deque | (ms) |
|---|---|---|---|---|---|---|---|
| 1 | 4 | 11.5 | 20.9 | 11.3 | 11.2 | 11.2 | ideal 10.0 |
| 2 | 8 | 12.1 | 20.0 | 11.6 | 11.5 | 11.2 | ideal 10.0 |
| 4 | 8 | 23.1 | 44.0 | 22.4 | 22.5 | 22.2 | ideal 20.0 |

> parking pool, continuous producers, empty jobs: millions of jobs per second, median of 5

| P | C | rmw | fence | cb channel |
|---|---|---|---|---|
| 1 | 2 | 5.3 | 5.4 | 5.5 |
| 1 | 4 | 5.2 | 5.4 | 4.9 |
| 2 | 4 | 10.8 | 11.0 | 7.2 |
| 4 | 4 | 24.2 | 19.9 | 7.5 |

> parking pool, bursty producers (400 bursts of 16, 50µs apart): push-to-run latency p50 / p99 in microseconds, run
> with the median p50 of 5

| P | C | rmw | fence | cb channel |
|---|---|---|---|---|
| 1 | 2 | 3.3 / 14.9 | 3.0 / 14.6 | 2.3 / 15.2 |
| 1 | 4 | 2.1 / 6.9 | 2.0 / 6.7 | 1.6 / 5.9 |
| 2 | 4 | 3.0 / 6.3 | 3.1 / 6.4 | 1.0 / 12.6 |
| 4 | 4 | 3.5 / 6.3 | 3.4 / 6.4 | 1.1 / 5.4 |

> throughput, empty jobs: millions of jobs per second, median of 5

| P | C | treiber | reap-only | cb channel | cb injector | cb deque | (M jobs/s) |
|---|---|---|---|---|---|---|---|
| 1 | 2 | 43.7 | 47.3 | 5.5 | 5.0 | 14.2 |
| 1 | 4 | 12.4 | 28.2 | 7.7 | 5.6 | 15.7 |
| 1 | 8 | 15.3 | 21.4 | 8.0 | 8.5 | 22.9 |
| 2 | 2 | 16.8 | 17.9 | 5.7 | 5.4 | 14.7 |
| 2 | 4 | 16.1 | 20.4 | 9.5 | 5.9 | 15.4 |
| 2 | 8 | 14.4 | 20.9 | 8.4 | 8.2 | 23.0 |
| 4 | 2 | 18.9 | 24.8 | 6.1 | 5.5 | 15.0 |
| 4 | 4 | 17.8 | 17.9 | 9.0 | 6.0 | 17.6 |
| 4 | 8 | 17.1 | 22.4 | 8.7 | 8.4 | 24.4 |

## `bench_treiber_mpmc`, run 2

Before the run: `07:45:24 up 2 days, 11:14,  1 user,  load average: 3,12, 1,56, 0,84`

> blocking: 20000 jobs per producer, one in 500 sleeps 1ms; wall time, median of 5

| P | C | treiber | reap-only | cb channel | cb injector | cb deque | (ms) |
|---|---|---|---|---|---|---|---|
| 1 | 4 | 11.8 | 22.2 | 11.3 | 11.2 | 11.1 | ideal 10.0 |
| 2 | 8 | 11.9 | 18.9 | 11.6 | 11.4 | 11.2 | ideal 10.0 |
| 4 | 8 | 23.0 | 43.8 | 22.5 | 22.5 | 22.2 | ideal 20.0 |

> parking pool, continuous producers, empty jobs: millions of jobs per second, median of 5

| P | C | rmw | fence | cb channel |
|---|---|---|---|---|
| 1 | 2 | 5.2 | 5.2 | 5.7 |
| 1 | 4 | 5.4 | 4.5 | 2.8 |
| 2 | 4 | 10.4 | 10.4 | 6.9 |
| 4 | 4 | 19.4 | 20.3 | 7.2 |

> parking pool, bursty producers (400 bursts of 16, 50µs apart): push-to-run latency p50 / p99 in microseconds, run
> with the median p50 of 5

| P | C | rmw | fence | cb channel |
|---|---|---|---|---|
| 1 | 2 | 3.1 / 14.8 | 3.2 / 15.0 | 2.6 / 18.6 |
| 1 | 4 | 2.3 / 7.6 | 2.1 / 15.8 | 1.4 / 5.3 |
| 2 | 4 | 3.1 / 14.8 | 3.0 / 14.1 | 1.2 / 12.2 |
| 4 | 4 | 3.1 / 6.1 | 3.6 / 6.6 | 1.1 / 5.0 |

> throughput, empty jobs: millions of jobs per second, median of 5

| P | C | treiber | reap-only | cb channel | cb injector | cb deque | (M jobs/s) |
|---|---|---|---|---|---|---|---|
| 1 | 2 | 24.5 | 52.6 | 5.6 | 5.3 | 14.3 |
| 1 | 4 | 11.2 | 30.6 | 7.5 | 5.6 | 15.8 |
| 1 | 8 | 14.7 | 21.9 | 8.0 | 7.9 | 23.2 |
| 2 | 2 | 15.3 | 22.0 | 5.6 | 5.3 | 14.6 |
| 2 | 4 | 15.5 | 20.8 | 9.5 | 5.9 | 16.1 |
| 2 | 8 | 12.3 | 22.1 | 7.9 | 8.2 | 23.8 |
| 4 | 2 | 19.9 | 22.8 | 5.6 | 5.3 | 15.0 |
| 4 | 4 | 18.3 | 17.4 | 9.2 | 6.0 | 17.1 |
| 4 | 8 | 17.2 | 19.8 | 8.6 | 8.5 | 24.5 |

## `bench_treiber_channel_memory`, run 1

Before the run: `07:45:08 up 2 days, 11:14,  1 user,  load average: 3,03, 1,47, 0,80`

> heap KiB (live bytes above the pre-channel baseline); unbounded channels queue 200000 u64 per producer, bounded
> ones fill up to their bound (4096 per producer for treiber, 4096 in total for crossbeam)

| producers | channel | queued | idle | backlog | drained | closed | backlog B/msg |
|---|---|---|---|---|---|---|---|
| 1 | treiber | 200000 | 64.8 | 3138.0 | 64.8 | 0.0 | 15.7 |
| 1 | treiber b4096 | 4096 | 64.8 | 64.8 | 64.8 | 0.0 | 0.0 |
| 1 | cb unbounded | 200000 | 0.5 | 3176.1 | 1.0 | 0.0 | 16.3 |
| 1 | cb b4096 | 4096 | 64.6 | 64.6 | 64.6 | 0.0 | 0.0 |
| 1 | std mpsc | 200000 | 0.5 | 3176.1 | 1.0 | 0.0 | 16.3 |
| 4 | treiber | 800000 | 258.2 | 12550.7 | 258.2 | 0.0 | 15.7 |
| 4 | treiber b4096 | 16384 | 258.2 | 258.2 | 258.2 | 0.0 | 0.0 |
| 4 | cb unbounded | 800000 | 0.6 | 12702.5 | 1.1 | 0.0 | 16.3 |
| 4 | cb b4096 | 4096 | 64.7 | 64.7 | 64.7 | 0.0 | 0.0 |
| 4 | std mpsc | 800000 | 0.6 | 12702.5 | 1.1 | 0.0 | 16.3 |
| 16 | treiber | 3200000 | 1031.5 | 50201.5 | 1031.5 | 0.0 | 15.7 |
| 16 | treiber b4096 | 65536 | 1031.5 | 1031.5 | 1031.5 | 0.0 | 0.0 |
| 16 | cb unbounded | 3200000 | 0.8 | 50807.4 | 1.4 | 0.0 | 16.3 |
| 16 | cb b4096 | 4096 | 64.9 | 65.0 | 65.0 | 0.0 | 0.0 |
| 16 | std mpsc | 3200000 | 0.8 | 50807.4 | 1.4 | 0.0 | 16.3 |

## `bench_treiber_channel_memory`, run 2

Before the run: `07:46:05 up 2 days, 11:15,  1 user,  load average: 3,13, 1,81, 0,96`

> heap KiB (live bytes above the pre-channel baseline); unbounded channels queue 200000 u64 per producer, bounded
> ones fill up to their bound (4096 per producer for treiber, 4096 in total for crossbeam)

| producers | channel | queued | idle | backlog | drained | closed | backlog B/msg |
|---|---|---|---|---|---|---|---|
| 1 | treiber | 200000 | 64.8 | 3138.0 | 64.8 | 0.0 | 15.7 |
| 1 | treiber b4096 | 4096 | 64.8 | 64.8 | 64.8 | 0.0 | 0.0 |
| 1 | cb unbounded | 200000 | 0.5 | 3176.1 | 1.0 | 0.0 | 16.3 |
| 1 | cb b4096 | 4096 | 64.6 | 64.6 | 64.6 | 0.0 | 0.0 |
| 1 | std mpsc | 200000 | 0.5 | 3176.1 | 1.0 | 0.0 | 16.3 |
| 4 | treiber | 800000 | 258.2 | 12550.7 | 258.2 | 0.0 | 15.7 |
| 4 | treiber b4096 | 16384 | 258.2 | 258.2 | 258.2 | 0.0 | 0.0 |
| 4 | cb unbounded | 800000 | 0.6 | 12702.5 | 1.1 | 0.0 | 16.3 |
| 4 | cb b4096 | 4096 | 64.7 | 64.7 | 64.7 | 0.0 | 0.0 |
| 4 | std mpsc | 800000 | 0.6 | 12702.5 | 1.1 | 0.0 | 16.3 |
| 16 | treiber | 3200000 | 1031.5 | 50201.5 | 1031.5 | 0.0 | 15.7 |
| 16 | treiber b4096 | 65536 | 1031.5 | 1031.5 | 1031.5 | 0.0 | 0.0 |
| 16 | cb unbounded | 3200000 | 0.8 | 50807.4 | 1.4 | 0.0 | 16.3 |
| 16 | cb b4096 | 4096 | 64.9 | 65.0 | 65.0 | 0.0 | 0.0 |
| 16 | std mpsc | 3200000 | 0.8 | 50807.4 | 1.4 | 0.0 | 16.3 |

