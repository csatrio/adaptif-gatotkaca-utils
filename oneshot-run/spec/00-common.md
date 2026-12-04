# 00. Rules common to every unit

Status: specified 2026-12-04 at commit `8783c3f`; nothing built. Read this page before any unit page. `AGENTS.md`
of the repository outranks it, and it outranks a skill page. `oneshot-run/DECISIONS.md` holds the decisions these
pages rest on; a unit page quotes the ones it needs.

## The units

| Unit | Page | Depends on | Owns (creates or changes) |
|---|---|---|---|
| 1 fixes | `01-fixes.md` | - | `src/treiber_channel/mod.rs` (`recv_timeout`, `retain`), `mpmc.rs` (`GkMpmcRef::clone`), `src/treiber_channel/retain_tests.rs`, `tests/treiber_channel.rs`, version files |
| 2 channel nodes | `02-channel-nodes.md` | 1 | `mod.rs` (sender, outbox), `tests/treiber_channel_nodes.rs`, `tests/bench_treiber_channel_nodes.rs` |
| 3 pool | `03-pool.md` | 1 | `src/treiber_channel/pool.rs`, `tests/treiber_pool.rs`, `tests/loom_pool.rs`, `src/reused_address_tests.rs` (one test, one `Point`) |
| 4 slot | `04-slot.md` | 1 | `channel_waker.rs` (new traits and types), `src/treiber_channel/oneshot.rs` (the slot only), `tests/treiber_oneshot_slot.rs`, `tests/loom_oneshot.rs` (slot models) |
| 5 oneshot | `05-oneshot.md` | 3, 4 | `oneshot.rs` (node, handles, constructors), `tests/treiber_oneshot.rs`, `tests/loom_oneshot.rs` (handle models) |
| 6 benchmarks | `06-bench.md` | 2, 5 | `tests/bench_treiber_oneshot.rs`, `oneshot-run/bench/` |
| 7 documents | `07-docs.md` | all | `README.md`, `AGENTS.md`, `CHANGELOG.md`, `src/lib.rs` (docs), module docs |

Every unit also adds its public names to `src/lib.rs` (re-exports), its types to `tests/auto_traits.rs`, its test
files to the `Justfile` recipes that list files by name (`loom`, `miri`), and its lines to `CHANGELOG.md`.

## Rules of the repository that every unit meets (from `AGENTS.md`)

- MSRV 1.85, edition 2024. `rustfmt.toml`: 140 columns; comments and strings are kept within 140 by hand, Markdown
  within 120.
- Run `just` recipes, not raw cargo: `just fmt`, `just check`, `just test`, `just loom`, `just doc`, `just msrv`,
  `just publish-dry`, `just verify` (all of these), `just miri` (separate, slow).
- Every public item has a doc comment. Every `unsafe fn` has `# Safety`. Every `unsafe` block has a
  `// Safety:` comment that is the argument for this call, not a reassurance. A branch that matters carries a
  `// BRANCH:` comment, as the files around it do.
- Atomics that synchronise threads come from loom under `cfg(gk_loom)`, never `cfg(loom)`, imported as
  `src/treiber_channel/mod.rs` does:

  ```rust
  #[cfg(gk_loom)]
  use loom::sync::atomic::{AtomicIsize, AtomicPtr, fence};
  #[cfg(not(gk_loom))]
  use std::sync::atomic::{AtomicIsize, AtomicPtr, fence};
  ```

  Links inside chains stay `std` atomics (`Relaxed`, they synchronise nothing). A cell that the protocol guards is
  loom's `UnsafeCell` under `cfg(gk_loom)`, through the small wrapper `wake_slot.rs` already has (`with_mut`); make
  that wrapper `pub(super)` and reuse it, do not write a second one.
- A store-then-load handshake uses `SeqCst` fences, not `SeqCst` accesses. (No unit here needs one: every
  handshake in units 3 to 5 is a compare-and-swap on one atomic from both sides.)
- A push that writes the loaded head into a link and then swaps the head leaves a link that is good for its
  address only, wherever a second thread can push and nodes are freed. Unit 3 has such a push; its page says where
  `treiber_stack::expose` and `treiber_stack::remade` go and which forced interleaving proves it.
- After a compare-and-swap that claims a pointer, use the pointer it returns.
- The auto traits of public types are pinned in `tests/auto_traits.rs`; each unit page gives its rows.
- `CHANGELOG.md` gets the entry under `## 0.18.0`. Unit 1 creates that heading and bumps `version` in
  `Cargo.toml` and the install line of `README.md` (`adaptif-gatotkaca-utils = "0.18"` if that is its form: keep
  the form the line has). Later units add their lines under the same heading.

## Rules of this work

1. **The specification is the brief.** Build what the unit page says. Where it is silent, take the option that
   changes least, write it into your baton as "decided unattended" with the reason, and go on. Where it is wrong
   (it does not compile, it contradicts the code, a named symbol does not exist), do the nearest thing that keeps
   its stated behaviour and report the difference; do not redesign.
2. **Tests first.** A test for a defect is written and seen to fail before the fix. A test for a new type is
   written against the signatures on the page.
3. **No user code half-way through a state change.** `wake`, `handle`, `wait`, a `Waker`'s `clone` and `drop`, and
   the `Drop` of a value, a payload or a handle may take any time, panic, or call back into the same object. Each
   page says in which state each of them runs. Do not add another call site.
4. **Nothing is touched after the step that hands it over.** Where a page says "last touch", the code after that
   line may not read or write the object, and may hold no reference to it as a function argument: such functions
   take `*const Self`, not `&self`. Miri checks this only when the memory is really freed, so the tests named for
   it use heap nodes (`gk_oneshot`, `GkPoolBox::new`).
5. **Shrink workloads under Miri in the test** (`cfg!(miri)`), never in the code under test.
6. **Tests follow the repository's shape**: an integration file per subject under `tests/`, a `within(seconds, ..)`
   helper that turns a hang into a panic naming `HANG` (copy the one in `tests/treiber_channel.rs`), one scenario
   per test, named for what it shows. No test sleeps in place of a signal. A test under 60 seconds.
7. **Loom models** follow `tests/loom_channel.rs`: the shipped code, the `check` helper with the three limits
   reset, the preemption bound 3 unless the page says otherwise, a count of executions that must be above one, two
   spawned threads racing while the model's own thread sets up and joins, loom `Arc` or `UnsafeCell` inside the
   values so a double drop, a leak or an unsynchronised access is reported.
8. **Do not weaken a test, raise a limit or skip a check to get past a failure.** One problem gets three tries;
   then it goes into the baton with its evidence.
9. **Performance** (decision P2): a change to a path that exists today stays only if the existing channel
   benchmark shows no cell slower by more than 3% and outside the spread of the old runs. Only unit 2 touches
   such a path.
10. **Commits**: on branch `oneshot`, one or more per unit, message `<what changed> (0.18.0, not released)`. The
    tree is clean when a node ends. No push, tag, publish, merge, or other branch.
11. **Out of bounds**: `src/fast_hashmap.rs`, `src/refcounted.rs`, `src/treiber_parking.rs`, the public behaviour
    of everything that exists in 0.17.1, the skills repository, and `oneshot-run/` except `oneshot-run/bench/` and
    `oneshot-run/RESULT.md`.

## Commands

| Purpose | Command | Time on this machine |
|---|---|---|
| The fast gate | `just check` | seconds |
| The gate | `just verify` | 1 min warm, about 5 min cold |
| Miri | `just miri` | 200 s at the start of this work; more with the new files |
| One loom file | `CARGO_TARGET_DIR=target/loom RUSTFLAGS="--cfg gk_loom" cargo test --release --test <file>` | per file |
| One Miri file | `CARGO_TARGET_DIR=target/miri cargo +nightly miri test --test <file>` | per file |
| More schedules | `MIRIFLAGS="-Zmiri-many-seeds=0..4" just miri` | 4 times as long |

Never `-Zmiri-strict-provenance` (the stacks and unit 3 make pointers again from exposed addresses).
A command that may run over 8 minutes runs detached, as the relay's common prompt says.

## What a judge checks for every unit

1. `git status` clean; the commits are on `oneshot`; nothing outside the unit's "owns" list changed, except the
   shared files named above.
2. `just verify` and `just miri` pass, run by the judge, and the output shows the unit's new tests ran (a count
   above zero for each new file, loom and Miri included).
3. Each test the page names exists under that name and asserts what the page says it shows.
4. Each mutation the page lists makes a named test or model fail. The judge applies them in a scratch copy
   (`git stash` is not a scratch copy: use `git worktree add target/oneshot/scratch`, its own target folder, removed
   afterwards) and reports which test failed for which mutation.
5. Every `unsafe` block added has a safety comment that is true; every atomic access added names the edge it
   creates or relies on.
6. The lenses of the node's skill pages, as one merged list of findings. Small things the judge corrects and
   commits itself; a defect goes back with the page section it breaks.
