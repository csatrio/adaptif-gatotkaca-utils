# 07. Documents

**Status**: specified, not built. **Scope**: what a user and a coding agent read: `README.md`, `AGENTS.md`,
`CHANGELOG.md`, the crate docs in `src/lib.rs`, `Cargo.toml`'s description. **Out of scope**: code, tests, the
benchmark tables that exist in README (decision P3), a release (decision N3).
**Decisions it rests on**: N3, P3 (mine); `AGENTS.md`'s own rule that its examples and README's run as doctests.
**Depends on**: units 1 to 6. **Owns**: the five files named.
**Facts**: `src/lib.rs` includes both Markdown files as doctests under `cfg(doctest)`, so every Rust block in them
compiles and runs in `just test`. Markdown is kept within 120 columns. Nothing unverified.

## 1. Interfaces and data

No code. The examples below are the public API of units 3 to 5 and nothing else.

## 2. Behaviour (what each file gains)

**`README.md`**
1. The module table (the row for `treiber_channel`): add "`GkTreiberPool`: a pool of nodes for intrusive jobs.
   `gk_oneshot` / `GkOneshotNode`: a oneshot whose node is the job, so the sender waits on what it sent."
2. A section `## GkTreiberPool` after `## GkTreiberMpmc`: what it is in three sentences (one owner allocates, any
   thread gives back, nodes may outlive it); one example (a job type whose `drop_node` is
   `drop(GkPoolBox::from_raw(..))`, a producer with a pool and a lane, a worker that runs and drops); the list:
   bounded or growing, `shrink`, `free` on the owner's thread, `GkPoolBox::new` without a pool, the rule for
   `from_raw` (a pointer from `into_raw`, not one made from a reference).
3. A section `## Oneshot: waiting for the reply to a job` after it: the idea (the node carries the payload out and
   the answer back; the sender waits on it); two examples, a call through `GkTreiberChannel` and a call through
   `GkTreiberMpmc`; a table of endings (`send` / `recv`, sender dropped, receiver dropped, job never run, value
   never received) with what each side sees; "Waiting on something other than a thread": `GkWaiter` and
   `GkWakeHandle` in five lines each, `K = Waker` and `.await`, `GkTaskThreadWaiter`, and what a green-thread
   runtime implements (`handle`: what makes the current green thread runnable; `wait`: switch to the scheduler);
   the example of a waiter that runs other work on one thread. A `### Benchmark` subsection with unit 6's three
   tables and the machine.
4. In `## GkTreiberChannel`: one sentence that a sender touches a node first when it uses it, and one that
   `recv_timeout(Duration::MAX)` waits without a limit.
5. `## Safety`: add the pool's and the oneshot's rules (the same wording as `AGENTS.md`'s table).

**`AGENTS.md`**
1. "Pick the right type": three rows.

   | You need | Use | Producer cost | Notes |
   |---|---|---|---|
   | Jobs without an allocation per job | `GkTreiberPool<N>` + `GkPoolBox<N>` | `alloc`: no atomic operation when warm; giving back: 1 CAS from any thread, none on the owner's | `drop_node` is `drop(GkPoolBox::from_raw(..))`; `shrink` after a burst |
   | To wait for the result of a job you sent | `GkOneshotNode` (`gk_oneshot_with`, `GkTreiberPool::oneshot`) | the transport's push, plus 1 CAS to complete | the node is the job (`into_raw`) or the value (`GkOneshotSender`); blocking, timeout, `try_recv` or `.await` |
   | To wait from a green thread or your own runtime | implement `GkWaiter` + `GkWakeHandle` | - | the waiting context keeps the waiter and gives away an owned handle |

2. Recipes, each a doctest: "Pooled jobs: `GkTreiberPool`"; "A call and its reply: the oneshot" (both
   transports); "A waiter for your runtime" (the single-thread waiter, with the mapping to a green thread in two
   comment lines); "A oneshot slot in a node of your own: `GkOneshotSlot`" (the raw functions, who frees the node
   after each answer).
3. "Safety rules": rows for `GkPoolBox::from_raw` (a pointer from `into_raw`; broken: the header is out of
   reach, undefined behaviour), "one completing side, one waiting side, per `GkOneshotSlot`" (broken: a value
   written or taken twice), "after `complete` returned `Ok`, `close` returned `true` or `abandon` returned
   `completer_owns`, do not touch the slot" (broken: use after free), "a `GkWaiter::wait` must return at once
   after an earlier wake-up, or by itself in bounded time" (broken: the wait never ends).
4. "Progress guarantees": rows for `GkTreiberPool::alloc` / `free` (never wait; allocate only to grow), giving a
   node back (lock-free), `GkOneshotSender::send` (never waits for the receiver; runs the handle's `wake`),
   `GkOneshotReceiver::recv` (blocks through its `GkWaiter`; spins for a few instructions only while the sender is
   between taking the handle and publishing the value), `try_recv` and `poll` (never wait).
5. "Testing your integration": `--cfg gk_loom` now switches the pool and the oneshot to loom too; a waiter in a
   model is `GkThreadWaiter` (loom's park) or one built on loom's `Mutex` and `Condvar`.
6. "Working on this crate": a function after whose last step the other side may free the object takes
   `*const Self`, never `&self` (`GkOneshotSlot`, the pool's return); `just loom` and `just miri` list their
   files by name, so a new test file is added to the recipe.

**`CHANGELOG.md`**: the `## 0.18.0` section in the order: added (oneshot, waiters, slot, pool), changed (channel
nodes, with the measured numbers), fixed (the two defects), then one "Costs" bullet and one bullet on what the
loom models and Miri runs cover, in the manner of the 0.17.1 section. No date, no "released".

**`src/lib.rs`**: the module list in the crate docs matches the modules; the re-exports are sorted as `rustfmt`
leaves them.

**`Cargo.toml`**: `description` ends "..., a many-producer many-consumer job queue for thread pools, a node pool
for its jobs, and a oneshot whose node is the job." Keywords and categories stay.

## 3. Invariants and failure analysis

1. Every Rust block in both Markdown files compiles and runs (`just test`); a block that must not run is marked
   `no_run` with the reason in the text, never `ignore`.
2. No claim without its source: a number names the benchmark and the machine; a guarantee is one the unit pages
   state.
3. Nothing in the documents says 0.18.0 is released.

Input matrix, crash matrix, race matrix: none; this unit changes no behaviour.

## 4. Integration

Earlier text that the new text makes wrong is corrected in the same commit: README's and AGENTS.md's statements
that `GkTreiberMpmc` jobs are "freed with `Box`" stay true as the default and gain "or a pool"; the sentence in
the module docs of `mpmc.rs`, "it never allocates per job and has no nodes to send home", stays true of the
queue and gains a pointer to the pool.

## 5. Verification

- `just test` runs the doctests: the count of README and AGENTS doctests rises by the number of new blocks.
- `just doc` passes with warnings as errors (every intra-doc link resolves).
- `awk 'length > 120' README.md AGENTS.md CHANGELOG.md` prints only lines that were longer before this work or
  are table rows or links (compare with `git show 8783c3f:<file>`).
- Read as a user who knows only the crate's 0.17 README: can they make a call through each transport from the
  README alone?

## 6. Gates

`just verify`. `grep -c 'GkTreiberPool' README.md AGENTS.md` and `grep -c 'gk_oneshot' README.md AGENTS.md` are
each at least 1 per file. `grep -n 'released' CHANGELOG.md | head -3` shows nothing under `## 0.18.0`.
