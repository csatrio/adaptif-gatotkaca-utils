# oneshot-run: tasks

Branch `oneshot`. Request (2026-12-04): for `GkTreiberChannel` and `GkTreiberMpmc`, design and implement a oneshot
channel, a better pooling mechanism for the Treiber types and their jobs (recycling included), performance
improvements found by reading the code (measured again on this machine), and fixes for bugs met on the way.
Added while the plan was being made: the oneshot lets the sender wait on the Treiber node it sent, and its waiting
and waking are an abstraction that threads and green threads both use.
My part: plan the design, then generate and test the relay that implements it. The user runs the relay.

Rules I work under: no subagents; everything I think and plan goes into this folder; I run unattended, so an open
point is decided here and recorded in `DECISIONS.md` with its reason.
Rules the relay works under: no subagents; models haiku, sonnet, opus only; effort at most high; every node gets its
skill pages as absolute paths.

Status: `[x]` done, `[-]` dropped (with the reason). Where to read: `DESIGN.md` (one page), `DECISIONS.md`,
`FINDINGS.md`, `spec/` (what gets built), `RUN.md` (how to start the relay).

## A. Ground the work
- [x] A1. Read `AGENTS.md`, the memory notes, the four named skill pages, the Rust skill index and the
      rust-library combo.
- [x] A2. Read the unattended-workflow template: `relay.sh`, `template/{run.sh,prompt.md,decisions.md}`,
      `unattended-runner.md`, `test_relay.sh`.
- [x] A3. Read the code the work touches, in full: `src/treiber_channel/{mod,mpmc,wake_slot,channel_waker,
      channel_memory}.rs`, `src/treiber_stack.rs`.
- [x] A4. Read what the design leans on: `src/treiber_parking.rs` (protocol and push), `src/reused_address_tests.rs`
      (how a forced interleaving is written), `tests/loom_channel.rs` (helpers and a model), `tests/treiber_mpmc.rs`,
      the three `tests/bench_*` files, `tests/auto_traits.rs`, the layout test, README's structure.
- [x] A5. Read the skill pages the nodes carry: lock-free reviewer, loom models, Miri tests, unsafe auditor, test
      design (both), benchmark designer, phase close-out. Not read in full by me, only given to nodes by path:
      code reviewer, test analyzer, public API reviewer, hot path, memory layout, comment analyzer, pr-review,
      architecture critic, documentation hygiene.
- [x] A6. The machine: toolchains (stable 1.100, 1.85, nightly with Miri), `just`, `jq`, `flock`, `setsid`,
      `shellcheck`, `claude` 2.1.336 and its flags. On the untouched commit `just verify` passes (1 min warm) and
      `just miri` passes (200 s). The three benchmark files take 16 s, 42 s and 1 s; their numbers are in
      `FINDINGS.md` section 5.

## B. Findings from reading the code (`FINDINGS.md`)
- [x] B1. Defects: two (`recv_timeout` overflow; handle count overflow on 32-bit). Six things looked at and left,
      each with the reason.
- [x] B2. Performance: three candidates kept, seven rejected, each with why and what would decide it.
- [x] B3. Pooling and recycling as they are, and the one piece that is missing (a pool a producer owns whose nodes
      any thread can send home).

## C. Design (`DESIGN.md` as the index, one specification per unit under `spec/`)
- [x] C1. `DECISIONS.md`: what the user fixed, what I decided (scope, names, performance rule, the relay), what
      is left for later.
- [x] C2. `spec/01-fixes.md`.
- [x] C3. `spec/03-pool.md`: `GkTreiberPool`, `GkPoolBox`.
- [x] C4. `spec/02-channel-nodes.md`: first touch on first use; the registry link on the outbox's line.
- [x] C5. `spec/04-slot.md` (waiting, waking, the state machine) and `spec/05-oneshot.md` (node, handles, both
      transports).
- [-] C6. A separate unit for performance changes. Dropped: the two changes to an existing path are unit 2, and
      their measurement is that unit's judge; the rest of the gain is units 3 to 5.
- [x] C7. `spec/06-bench.md`, and the baseline as the relay's first node.
- [x] C8. `spec/07-docs.md`.
- [x] C9. Read as the implementor, with the review lenses. What that changed: the handle count check takes the old
      count, not the atomic (two atomic types under `gk_loom`); the pool's `oneshot` method lives in `oneshot.rs`;
      a blocking wait after an earlier poll takes the stale handle out first (step W4b, a test and a mutation);
      the old copy and the scratch copy live in `target/oneshot/`, not inside the relay's state folder; the
      `SeqCst` gate looks for uses, not for the word.

## D. The relay (`oneshot-run/relay/`)
- [x] D1. `relay.sh` copied unchanged (same checksum as the academy's, commit `ca9a163` there); `decisions.md` with
      no `TODO(ask)`.
- [x] D2. 14 nodes: `baseline`, five builders each with its judge, `bench`, `docs`, `final`.
- [x] D3. `prompt.md`: common, `baseline`, `build` (shared by the builders), `judge` (shared by the judges), `bench`,
      `docs`, `final`.
- [x] D4. `run.sh`: the pre-check (`ready`), the checks per node, the nodes.
- [x] D5. Tested: the academy's `test_relay.sh` against the copy (38 pass); `shellcheck -x` on every script;
      `./run.sh dry-run` silent and complete; the check functions against this machine's real tree and gate logs;
      `test_run.sh`, the real runner in a throwaway repository with stand-ins (32 pass); `smoke.sh` against
      stand-ins. Not tested: a real session (I may not start one).
- [x] D6. `RUN.md`.

## E. Close
- [x] E1. `oneshot-run/` committed on `oneshot`. No push, no tag.
- [x] E2. Report to the user.
