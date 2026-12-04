# oneshot-run: how to run the relay

The relay builds 0.18.0 from `oneshot-run/spec/` in 14 unattended `claude -p` sessions, one node after the other,
on branch `oneshot`. It commits locally. It never pushes, tags, publishes or merges. Nothing below has been run
against a real model: the relay was tested with stand-ins (see "What was tested").

## Before you start

1. **Read `oneshot-run/DECISIONS.md` and `oneshot-run/relay/decisions.md`.** They are the choices made for you
   while nobody could be asked. Change what is wrong in both files now: once the relay runs, every node treats
   `relay/decisions.md` as your answers. The three most worth a look:
   - the permission mode is `auto` (decision R1). For `bypassPermissions`, start with
     `RELAY_PERM=bypassPermissions`;
   - what is *not* built ("Left for later" in `DECISIONS.md`);
   - the names of the new public types (section "Scope").
2. **The tree must be clean and on `oneshot`.** `oneshot-run/` is committed (the planning session did that); do
   not start with other changes in the tree.
3. **The machine**: the network up (the API, and `cargo publish --dry-run` in `just verify` reads the crates.io
   index); 8 GB free; and as idle as you can make it while `baseline`, `judge_nodes` and `bench` run, because they
   measure. `./run.sh status` says which node is running.

## Start

```sh
cd /home/csatrio/rust-dev/adaptif-gatotkaca-utils
oneshot-run/relay/smoke.sh        # one tiny session per model: finds a model name or a permission mode the CLI refuses
oneshot-run/relay/run.sh dry-run | less   # every prompt as it will be sent; starts nothing
oneshot-run/relay/run.sh start    # detached; prints the pid
```

`smoke.sh` costs a few cents and takes a minute. Do not skip it: a refused model name looks like an API error to
the runner, which then waits and retries for hours.

## Watch

```sh
oneshot-run/relay/run.sh status                      # one line per node
oneshot-run/relay/run.sh wait 540                    # blocks up to 9 min: 0 finished, 2 blocked, 1 gave up, 3 still running, 4 runner gone
oneshot-run/relay/run.sh tail '"ev":"(verdict|rejected|retry|back|infra|blocked|gave_up|finished)"'
oneshot-run/relay/run.sh last <node>                 # the final message of that node's last session
```

State, logs and batons are in `target/relay/` (ignored by git): `events.jsonl` (one line per event),
`<node>.md` (what each node handed over), `<node>.<n>.jsonl` (a session's log), `<node>.verify.log` and
`<node>.miri.log` (the gates the runner ran itself).

## The nodes

| Node | Model, first try | Does | The runner accepts its DONE only if |
|---|---|---|---|
| `baseline` | sonnet, high | gates on the untouched tree; the old copy `target/oneshot/base`; the existing benchmarks, twice | the old copy is at 0.17.1 and `bench/00-baseline.md` has the gate times |
| `fixes`, `judge_fixes` | sonnet / opus, high | `spec/01-fixes.md` | `just verify` and `just miri` pass (run by the runner), version 0.18.0, the two defects' tests exist |
| `nodes`, `judge_nodes` | opus, high | `spec/02-channel-nodes.md`; the judge measures old against new | the same gates; no `link_nodes` left; the new test file ran natively and under Miri; the judge's `bench/02-channel-nodes.md` has a verdict |
| `pool`, `judge_pool` | opus, high | `spec/03-pool.md` | the gates; the pool's tests ran natively, under loom and under Miri; the forced interleaving is in `reused_address_tests.rs` |
| `slot`, `judge_slot` | opus, high | `spec/04-slot.md` | the gates; no `SeqCst` and no `&self` completion in `oneshot.rs`; tests ran in all three |
| `oneshot`, `judge_oneshot` | opus, high | `spec/05-oneshot.md` | the gates; tests ran in all three |
| `bench` | sonnet, high | `spec/06-bench.md` | `bench/06-oneshot.md` has its tables and a verdict; `just verify` |
| `docs` | sonnet, high | `spec/07-docs.md` | README and AGENTS name the new types; `just verify` (their examples are doctests) |
| `final` | opus, high | the whole branch; `RESULT.md`; removes the old copy | the gates; `RESULT.md`; no worktree left |

A try that fails moves a sonnet node to opus; an opus node gets three tries. A judge may send its unit back three
times, the final judge twice (to any unit: that node and all after it run again). Every node's check also stops
the relay (exit 2) if a tag or a remote-tracking ref changed, if HEAD left `oneshot`, or if history was rewritten.

Expect it to take from most of a day to two days of wall time. No cost ceiling is set (decision R7); the bounds
are the tries, the rounds and three hours per session.

## When it stops

- **Finished** (`wait` returns 0): read `oneshot-run/RESULT.md` first, then `oneshot-run/bench/`. The branch holds
  0.18.0, not released. Releasing (merge, tag, publish, push) is yours.
- **Blocked** (2): `run.sh tail '"ev":"blocked"'` says why. A node wrote `BLOCKED` (its status file has the
  evidence), a precondition failed (a toolchain, disk space, another branch checked out), or a rule was broken (a
  tag, a moved remote ref). Remove the cause, then `run.sh start` again: it resumes at that node and tells it that
  it was blocked.
- **Gave up** (1): a node used its tries, or a judge its rounds. The last `rejected` events say what the runner's
  check found each time; the node's baton and its last session say what it tried. After you changed something
  (a specification, a decision, the code), `run.sh reset <node>` and `run.sh start`.
- **Runner gone** (4): look at `target/relay/runner.log`; `run.sh start` resumes after the last node that passed.

`run.sh start` is always safe to repeat: nodes that passed are skipped. `run.sh reset <node>...` makes a node run
again; the nodes after it keep their verdicts unless you reset them too.

## What was tested, and what was not

Tested on 2026-12-04, on this machine:
- `relay.sh` is the academy's file unchanged (same checksum), and its own 38 tests pass against the copy here.
- `relay/test_run.sh`: the real `run.sh` with its real checks, in a throwaway repository, with stand-ins for
  `claude`, `just` and `cargo`. 32 checks: the straight run; models, effort, permission mode and the tool ban of
  every session; a DONE over missing work, over uncommitted changes, over a red gate, over `SeqCst` in the
  oneshot, over a test file that never ran; a judge's BACK; the final judge's BACK to an earlier unit; a tag made
  by a node; another branch; a missing toolchain. Run it again with `oneshot-run/relay/test_run.sh`.
- The check functions against this machine's real tree and real gate logs (`just verify` and `just miri` of the
  untouched commit both pass: 1 minute and 200 seconds).
- `shellcheck` on every script; `run.sh dry-run` renders all 14 prompts with no placeholder left.
- `smoke.sh` against stand-ins that accept and that refuse.

Not tested:
- Any real session: no model was started (the planning session may not start one). `smoke.sh` is that test, and
  it is the first thing to run.
- Whether `auto` lets a headless session do everything a node needs (`git worktree`, detached builds, removing
  the scratch copy). If a node reports that a tool call was denied, restart with `RELAY_PERM=bypassPermissions`.
- The specifications themselves: nothing in them was compiled. Where a page turns out wrong, the builder builds
  the nearest thing and says so, the judge decides, and `RESULT.md` lists every such point.
