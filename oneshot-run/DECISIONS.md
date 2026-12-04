# oneshot-run: decisions taken for the user

Taken on 2026-12-04 by the planning session, which ran unattended and could not ask. Each one is the user's to
overrule: change it here and in `relay/decisions.md` before starting the relay. "Fixed by the user" marks what the
request itself said; those are not mine to change.

## Fixed by the user (quoted from the request)

| # | Rule |
|---|---|
| U1 | Work on branch `oneshot`. |
| U2 | No subagents, in the planning session and in every relay session. |
| U3 | Relay agents are haiku, sonnet or opus; effort at most high. |
| U4 | Every relay agent gets its skill pages as absolute paths. |
| U5 | The planning session only generates and tests the relay. The user runs it. |
| U6 | The oneshot lets the sender wait on the Treiber node it sent, and works on green threads too: the wait and wake mechanics are an abstraction that threads and green threads both implement (message of 2026-12-04, mid-run). |
| U7 | Standing rules from earlier sessions (memory notes): benchmarks stay short; every copy of the source builds into its own target folder; old and new runs are interleaved; no push, publish or tag without being asked; performance weighs as much as correctness. |

## Scope

| # | Decision | Why | What the other option costs |
|---|---|---|---|
| S1 | The work is five code units, in this order: fixes, channel nodes, pool, oneshot slot, oneshot handles; then benchmarks, then documents. | Each unit leaves a crate that passes its gate, so the relay can stop after any of them and nothing is half built. | One large change could not be judged unit by unit. |
| S2 | The oneshot is new public API in `treiber_channel::oneshot`: `GkOneshotSlot` (the raw state machine, for a node of your own), `GkOneshotNode` with `GkOneshotSender` / `GkOneshotReceiver` (safe), `gk_oneshot()` (heap) and `GkTreiberPool::oneshot()` (pooled). | U6: the sender waits on the node it sent. The node is a `TreiberNode`, so the same node goes through `GkTreiberMpmc` as a job, or through `GkTreiberChannel` as a value. | A reply channel that is separate from the job costs a second node and a second hand-over per call. |
| S3 | Waiting and waking are two new traits, `GkWaiter` (the waiting context: gives a handle, then waits) and `GkWakeHandle` (owned, `Send`, consumed by `wake`). Shipped: `GkThreadWaiter`, `std::task::Waker` as a handle (async tasks), `GkTaskThreadWaiter` (a thread waiting with a `Waker`). A green-thread runtime implements the two traits. | U6. The existing `GkWaker` is one object used by both sides through a reference, which is why 0.17.1 needed `hook_home` and task cells: the receiver must wait until the waking side is out of `unpark`. An owned handle that the completing side moves out before it publishes the value has no such window, so the slot can be recycled the moment the value is visible. | Reusing `GkWaker` would bring that window into the oneshot, and a blocking wait would have to spin while a wake-up is in user code. |
| S4 | `GkReceiver` keeps `GkWaker`. No bridge between the two abstractions in this work. | The request names the oneshot. Changing how the channel's receiver sleeps reopens what 0.17.1 settled. | A green-thread runtime implements `GkWaker` for the channel's receiver and `GkWaiter` for replies: two small types instead of one. Listed in "Left for later". |
| S5 | Pooling of jobs is a new public type, `GkTreiberPool<N, M>`, with `GkPoolBox<N>` as its owning pointer: one owner allocates without atomics, any thread gives a node back with one compare-and-swap, the owner can `shrink`, and nodes that outlive the pool free it when the last one comes home. It is the thread channel's inbox / pending protocol made generic. | "Pooling of the Treiber and its job, including its recycling": `GkTreiberMpmc` has no pool today, every job is a `Box`. | Without it every job and every reply costs an allocation and a free on another thread. |
| S6 | `GkTreiberChannel`'s own nodes are not moved onto `GkTreiberPool`. They get two changes instead: a node is first touched when it is first used (no pass over the slab when a sender is created or grows), and the registry link moves onto the outbox's cache line. | The channel returns nodes as chain slices with no home pointer per node (0.14.0 removed it for speed: a `u64` job is 16 bytes). The generic pool needs 16 bytes of header per node. | Moving it would add 8 to 16 bytes per job and rewrite the path the last three releases tuned. |
| S7 | Rejected after reading the code, with the reason in `FINDINGS.md`: taking the inbox before fresh nodes; recycling retired thread channels; a batched `send_many`; a `push_chain` for lanes; loom models for the existing `GkTreiberMpmc`; parking a bounded sender that is full. | Each is either a cost on the path that is fast today, a gain too small to measure after S6, or new surface nobody asked for. | Listed under "Left for later" so they are not lost. |
| S8 | Bug fixes are limited to the two defects found (`recv_timeout` overflow, handle count overflow). | "Bug fixes along the way if you see a bug": these are the ones I saw. | None. |

## Names and versions

| # | Decision |
|---|---|
| N1 | New modules: `src/treiber_channel/pool.rs`, `src/treiber_channel/oneshot.rs`. The waiting traits go into `src/treiber_channel/channel_waker.rs`, which is already "how a receiver sleeps and is woken". |
| N2 | Errors reuse `GkTreiberChannelError`: `DISCONNECTED` (the sender is gone and sent nothing), `TIMEOUT`, `OUT_OF_MEMORY`, `INVALID_CONFIG`. A send to a receiver that is gone hands the value back as `Err(value)`, as `GkSender::send` does. No new error type. |
| N3 | The next version is 0.18.0 (new public API). The relay writes the changelog entry and bumps `Cargo.toml` and the README's install line. It does not tag, publish or push (U7). |
| N4 | Tests keep this repository's own convention (`within(seconds, ..)`, a panic that says `HANG`), not the `--OK--` / `--KO--` markers of the test-design page: `AGENTS.md` outranks a skill page, and the repository has no marker helper. |

## Performance

| # | Decision |
|---|---|
| P1 | The numbers in README and CHANGELOG come from an Apple M3. This machine is a Ryzen 5 4600G (6 cores, 12 threads). The relay measures the untouched commit first (`baseline`), then the same benchmarks after the channel unit, old and new interleaved, each copy with its own target folder. |
| P2 | A change to an existing hot path stays only if no cell of the existing channel benchmark is slower by more than 3% and outside the spread of the old runs, in two interleaved pairs. Otherwise the judge sends it back; if it cannot be made neutral in the rounds allowed, that part is reverted and reported. A fix for a defect is exempt, and is reported with its cost. |
| P3 | README's benchmark tables stay as they are (one machine per table). The new numbers go into `oneshot-run/bench/` and into the changelog entry, with the machine named. |
| P4 | `spin_polls` and the other tuning defaults are not changed: the relay reports what this machine measures and leaves the choice to the user. |

## The relay

| # | Decision | Why |
|---|---|---|
| R1 | Permission mode `auto`. | Nobody could be asked, and `bypassPermissions` "lets sessions do anything, so ask for it explicitly". `auto` runs builds, tests and local commits. `RELAY_PERM=bypassPermissions ./run.sh start` switches, if the user wants that. |
| R2 | No sudo. No node needs it. | |
| R3 | A node commits on `oneshot`. It does not merge, push, tag, publish, or touch another branch or a remote. The runner's checks compare the remote-tracking refs and the tags with what they were at the start. | U7. |
| R4 | A choice the specification leaves open: the option that changes least and keeps every decision here, recorded as "decided unattended" with its reason. | The template's rule. |
| R5 | Builders of lock-free code start on opus at high effort. Mechanical nodes (baseline, benchmarks, documents) start on sonnet at high effort and move to opus on a failed try. Judges are opus at high effort. Haiku is not used: no node is simple enough to risk it on `unsafe` code or on a measurement someone will rely on. | U3, and "put an expensive model only where a decision is made". |
| R6 | The planning session wrote the specifications (`oneshot-run/spec/`), so the relay has no plan node: a builder's brief is its specification, and its judge checks the work against the same text. | The specifications are the design; a plan node on a smaller model would only restate them. |
| R7 | No cost ceiling is set. The runner bounds the work instead: 3 tries per node, 3 rounds per judge, a time limit per session. | No answer was available; the bounds are the template's. |
| R8 | The relay's state is `target/relay/` (ignored by git). What the user should read afterwards is committed: `oneshot-run/bench/` and `oneshot-run/RESULT.md`. | |
| R9 | The skills repository is read, never changed, and nothing is copied from it except `relay.sh` (the template says to copy it). | Memory note: read, don't copy. |

## Left for later (not built, not forgotten)

- One waiting abstraction for the whole crate: `GkReceiver` sleeping through `GkWaiter`, or a bridge.
- A bounded `GkSender::send` that parks through `GkWaiter` when full. Today it spins and yields, which holds the
  whole OS thread of a green thread.
- A batched `GkSender::send_many` and a lane `push_chain`: one compare-and-swap per batch.
- Loom models for `GkTreiberMpmc`'s lanes and chain slots (it has stress and Miri tests, no model).
- Returning pool nodes in batches (one compare-and-swap for many nodes of one pool).
- A receiver that does not walk idle senders (today a lap reads every sender's outbox).
