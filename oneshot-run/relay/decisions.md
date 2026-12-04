Written 2026-12-04, before the run. Every node receives this file whole. The user could not be asked while the plan
was made (the planning session ran unattended): "the user's" marks what the request itself said, "planned" what the
planning session decided for the user. The user reads this file before starting the relay and changes what is wrong;
once the relay runs, every line is an answer to keep.

| # | Question | Answer | Whose |
|---|---|---|---|
| D1 | Permission mode of the sessions | `auto`. Not `bypassPermissions`, unless the runner was started with `RELAY_PERM=bypassPermissions`. | planned |
| D2 | May a node use sudo? | No. | planned |
| D3 | Commit, merge, push | A node commits on branch `oneshot`, and only there. No merge, no push, no tag, no `cargo publish` (the dry run of `just verify` is fine), no change to any remote or to another branch. | the user's |
| D4 | A choice the specification does not settle | The option that changes least and keeps every answer here, written into the baton as "decided unattended" with its reason. | planned |
| D5 | Subagents | None. A session does its own work: no Agent, Task or Workflow tool. | the user's |
| D6 | Models and effort | haiku, sonnet or opus; effort at most high. The runner sets them; a session never starts another model. | the user's |
| D7 | Skill pages | Only the pages the node's prompt lists, by their absolute paths. The skills repository is read, never changed, and nothing is copied out of it. | the user's |
| D8 | What is built | The seven units of `oneshot-run/spec/`, as written. `oneshot-run/DECISIONS.md` holds the reasons and what is left for later; nothing on its "Left for later" list is built. | planned |
| D9 | Version | 0.18.0 in `Cargo.toml`, the README's install line and the changelog. Not released: no date, no tag. | planned |
| D10 | Benchmarks | Short (each file under two minutes). Every copy of the source builds into its own target folder (the old copy is `target/oneshot/base`). Old and new are run in pairs, one after the other. Numbers name this machine. README's existing benchmark tables stay as they are. | the user's, from earlier sessions |
| D11 | A change that makes an existing fast path slower | Not kept: slower by more than 3% and outside the spread of the old runs, twice, means the change goes back or is reverted and reported. A fix for a defect is exempt and is reported with its cost. | planned |
| D12 | Tuning defaults (`spin_polls` and the like) | Not changed. Measured and reported. | planned |
| D13 | Tests | The repository's own shape (`within(seconds, ..)`, a panic that names `HANG`), not `--OK--` / `--KO--` markers. Miri never with `-Zmiri-strict-provenance`. | planned |
| D14 | Where things are written | Code and tests in the repository. A node's hand-over in its baton under the relay's state folder. Under `oneshot-run/` only `bench/` and `RESULT.md` are written; the specifications are not edited (a page that is wrong is reported, with the nearest thing that was built instead). | planned |

Deciding unattended: take the option that changes least and keeps every answer above; record it as "decided
unattended" with its reason. What could only be done by reversing an answer is left undone and listed "for the user".
