# 06. Benchmarks on this machine

**Status**: specified, not built. **Scope**: the measurements that decide whether the new pieces are worth using,
and a last look that nothing that existed got slower. **Out of scope**: changing code to make a number better
(a slower cell is reported, and sent back by the judge, not tuned here); README's benchmark tables (decision P3).
**Decisions it rests on**: U7 (the user's: short runs, a target folder per copy, old and new interleaved), P1 to
P4 (mine). **Depends on**: units 2 and 5; the old copy made by the `baseline` node.
**Owns**: new `tests/bench_treiber_oneshot.rs`, `oneshot-run/bench/06-oneshot.md`, `oneshot-run/bench/raw/`,
`CHANGELOG.md` (numbers in the 0.18.0 lines).
**Facts** (2026-12-04, this machine, untouched commit): the three existing benchmark files take 16 s, 42 s and
1 s; they are `#[ignore]` tests run with `cargo test --release --test <file> -- --ignored --nocapture
--test-threads=1`; `tests/bench_treiber_mpmc.rs` has a worker loop to copy. `tokio`'s `sync` feature is not
enabled in the dev-dependencies, so `tokio::sync::oneshot` is not a contender (no new dependency, no feature
change). Nothing unverified.

## 1. Interfaces and data

No library change. One measurement file, in the shape of `tests/bench_treiber_channel.rs` (header comment with the
command, constants at the top, `within_limit`, `median`, a table printed with `println!`, every test `#[ignore]`).
Each number is a median of `ROUNDS = 5`; each test is bounded by `RUN_LIMIT = 120 s` and should take under 60 s.

## 2. Behaviour

**B1. `bench_oneshot_calls`**: a call is "send a `u64`, get back that `u64` + 1".
`CALLS = 100_000` per client; clients 1, 2 and 4.

| Contender | Request | Reply | Who answers |
|---|---|---|---|
| `treiber + pooled` | `GkTreiberChannel<GkOneshotSender<u64, GkThreadWakeHandle, u64>>` | pooled oneshot, `recv(&mut GkThreadWaiter)` | one server thread, `recv()` |
| `treiber + heap` | the same | `gk_oneshot_with` | the same |
| `cb + bounded(1)` | `crossbeam_channel::unbounded::<(u64, Sender<u64>)>` | a new `bounded(1)` per call | one server thread |
| `std + sync(1)` | `std::sync::mpsc::channel` | a new `sync_channel(1)` per call | one server thread |
| `mpmc + pooled` | `GkTreiberMpmc<GkOneshotNode<u64, GkThreadWakeHandle, u64>>`, a lane per client | pooled oneshot | 4 workers, the loop of `bench_mpmc_throughput` |
| `cb workers` | one `crossbeam_channel::unbounded` shared by 4 workers | a new `bounded(1)` per call | 4 workers |

Output: thousand calls per second for each contender and client count; and for one client the round trip in
microseconds, p50 / p99 / max, timed around each call (`Instant` before the send, after the receive).

**B2. `bench_pool_nodes`**: a node is 64 bytes (`struct Node { next: AtomicPtr<Node>, data: [u64; 7] }`).

| Case | Pool | Control | Output |
|---|---|---|---|
| same thread | `alloc` then `free`, 5 000 000 times, the pointer through `black_box` | `Box::new` then `drop` | ns per pair |
| other thread frees | producer allocates 1 000 000 nodes from a bounded pool of 4096 (spins when empty) and sends them through a `GkTreiberChannel<GkPoolBox<Node>>`; the consumer drops them | the same with `Box<Node>` | M nodes/s |
| jobs | 2 producers, 4 workers on a `GkTreiberMpmc<Node>`, 500 000 jobs each; each producer has a bounded pool of 4096; workers drop the box | `Box`, as `bench_mpmc_throughput` | M jobs/s |

**B3. `bench_spin_polls`**: the ping-pong of `tests/bench_treiber_channel.rs` (30 000 round trips, unbounded
treiber) for `spin_polls` 0, 1, 4, 16 and 64: p50 / p99 / max in microseconds. For the user's tuning only
(decision P4): no default changes.

**B4. The last look.** With the final code and the old copy (`target/oneshot/base`, its own target folder), once,
in this order: old then new `bench_treiber_channel`; old then new `bench_treiber_mpmc`. If a cell of the treiber
columns is slower by more than 3% and outside what unit 2's judge recorded as the old spread, run that pair a
second time. A cell slower twice is a finding: the verdict of this node is still `DONE`, and the finding is the
first line of `06-oneshot.md` and of the status file, so the final judge sends it back to the unit that caused it.

**The record**, `oneshot-run/bench/06-oneshot.md`:
1. The machine (`lscpu` model, cores), the kernel, `rustc --version`, the profile (release, the manifest's
   settings), the load average before each test.
2. The exact commands.
3. One table per test, as printed, and one sentence per table saying what it shows: faster, slower or no
   difference against each control, with the factor.
4. B4's table and verdict.
5. What was not measured (async receivers, green threads, more than 4 clients, another machine).

Raw output of every run goes to `oneshot-run/bench/raw/<test>-<n>.txt`. Then the 0.18.0 lines of `CHANGELOG.md`
that make a cost claim get their number and the words "on a Ryzen 5 4600G".

## 3. Invariants and failure analysis

The traps that apply (from the benchmark pages), each with what the file does about it:

- A debug build: every command has `--release`; the file's header says so.
- Work folded away: the reply depends on the payload, and each client sums its replies and asserts the sum.
- Set-up inside the timed region: threads, channels, pools and lanes are created before the clock starts; clients
  start together on a `std::sync::Barrier`.
- The measuring code adding contention: per-thread latency vectors, merged after the join.
- An unfair control: the crossbeam and std controls allocate a reply channel per call because that is what one
  writes without this crate; the `treiber + heap` row shows what the pool alone buys.
- Noise: this machine's numbers move with core placement (the untouched commit gave 42.7 M msgs/s with one
  producer and 159.6 with two). Numbers are compared within one run of one file, never with another day's.

No pinning and no governor change: nobody could be asked for root, and both copies run under the same conditions.

## 4. Integration

Nothing depends on the file. `just test` compiles it and runs nothing in it (every test is ignored), which is how
the other benchmark files behave.

## 5. Verification

- `cargo test --release --test bench_treiber_oneshot -- --ignored --nocapture --test-threads=1` exits 0 and
  prints three tables; each asserted sum holds.
- `just verify` passes (the file compiles under clippy with `-D warnings`, also with `--cfg gk_loom`: gate it
  with `#![cfg(not(gk_loom))]` if the other benchmark files do, and do what they do).
- The record has every section of section 2 and a line starting `Verdict:` for B4.

## 6. Gates

`just verify`. `oneshot-run/bench/06-oneshot.md` exists, contains `Verdict:` and the three test names.
`oneshot-run/bench/raw/` holds at least one file per test.
