# 01. Fixes

**Status**: specified, not built. **Scope**: the two defects of `FINDINGS.md` section 1, and the version
bookkeeping every later unit relies on. **Out of scope**: everything in `FINDINGS.md` section 2.
**Decisions it rests on**: S8, N3 (mine). **Depends on**: nothing. **Owns**: `src/treiber_channel/mod.rs`
(`GkReceiver::recv_timeout`, new `retained`, `GkSharedRef::clone`), `src/treiber_channel/mpmc.rs`
(`GkMpmcRef::clone`), new `src/treiber_channel/retain_tests.rs`, `tests/treiber_channel.rs` (one test),
`Cargo.toml`, `README.md` (install line), `CHANGELOG.md`.
**Facts**: `Instant + Duration` panics on overflow and `Instant::checked_add` returns `None`
(`std::time::Instant`, 1.85). `Arc::clone` aborts when the old count is above `isize::MAX`
(`alloc::sync::Arc`, `MAX_REFCOUNT`). Nothing unverified.

## 1. Interfaces and data

No public signature changes. Two private functions in `mod.rs`, next to `snooze`:

```rust
/// Call with what a handle count was before it was raised by one. Aborts the process if there are more than
/// `isize::MAX` handles: a count that wrapped would free the state while handles use it, and `mem::forget` makes
/// such a count reachable on a 32-bit target without using memory. (`Arc` does the same.)
#[inline]
pub(super) fn retained(before: usize) {
    // BRANCH: more handles than any program can hold
    if handle_limit_passed(before) {
        std::process::abort();
    }
}

/// True if a handle count that was `before` may not be raised any further.
#[inline(always)]
const fn handle_limit_passed(before: usize) -> bool {
    before > isize::MAX as usize
}
```

It takes the old count, not the atomic, because the two callers count with different types under `cfg(gk_loom)`
(`mod.rs` with loom's `AtomicUsize`, `mpmc.rs` with `std`'s). `mod.rs` is the parent of `mpmc`, so `mpmc.rs`
imports `retained` through `super::`.

## 2. Behaviour

**F1.** `GkReceiver::recv_timeout`:

```rust
// before
self.recv_until(Some(Instant::now() + timeout))
// after
// A timeout the clock cannot add is no deadline at all.
self.recv_until(Instant::now().checked_add(timeout))
```

Its doc comment gains: "A timeout too long for the clock to add (`Duration::MAX`) waits without a limit."

**F2.** `GkSharedRef::clone` and `GkMpmcRef::clone` wrap their increment, and keep its comment:

```rust
// before
self.refs.fetch_add(1, Ordering::Relaxed);
// after
retained(self.refs.fetch_add(1, Ordering::Relaxed));
```

Nothing else in either function changes.

## 3. Invariants and failure analysis

1. A handle count never wraps: it is checked on every increment, and the process ends above `isize::MAX`, which
   leaves room for `isize::MAX` threads to be between the increment and the check.
2. `recv_timeout` never panics on its own account for any `Duration`.

No race matrix: neither change adds a shared access (the increment is the one that was there). Abort, not panic:
`GkTreiberChannel::new_sender` clones the handle after `register` succeeded, and an unwind there would leave a
registered thread channel with no sender, counted in `senders` for ever.

## 4. Integration

- `mod.rs`: the two edits above; `#[cfg(all(test, not(gk_loom)))] mod retain_tests;` beside `mod registry_tests;`.
- `mpmc.rs`: the import and the one call.
- `Cargo.toml`: `version = "0.18.0"`. `README.md` line 21: `adaptif-gatotkaca-utils = "0.18"`.
- `CHANGELOG.md`: a new first section

  ```markdown
  ## 0.18.0

  - `GkReceiver::recv_timeout` no longer panics for a timeout too long to add to the clock (`Duration::MAX`): it
    waits without a limit, as `std::sync::mpsc` does. Before, it panicked even when a value was ready.
  - A channel or job queue with more than `isize::MAX` handles aborts the process, as `Arc` does. Before, the
    count could wrap on a 32-bit target (`mem::forget(channel.clone())` in a loop) and free the shared state under
    the other handles.
  ```

  Not released: the heading has no date and no tag is made. Nothing breaks for existing users.

## 5. Verification

| Test | File | Guards against |
|---|---|---|
| `recv_timeout_with_the_longest_duration_does_not_panic` | `tests/treiber_channel.rs` | F1. Sends 7, then `recv_timeout(Duration::MAX)` is `Ok(7)`. Must fail (panic) before the fix: run it first. |
| `a_count_at_the_limit_may_still_be_raised` | `retain_tests.rs` | An off-by-one in the limit: `handle_limit_passed(isize::MAX as usize)` is false, `handle_limit_passed(isize::MAX as usize + 1)` is true, `handle_limit_passed(0)` is false; and `retained(1)` returns. |
| `a_count_over_the_limit_aborts` | `retain_tests.rs` | The check not being wired to the abort. The test runs itself in a child process, as `clearing_after_park_loses_a_wakeup` in `tests/loom_parking.rs` does: the parent starts `std::env::current_exe()` with `["--exact", "treiber_channel::retain_tests::a_count_over_the_limit_aborts", "--nocapture"]` and the environment variable `GK_RETAIN_CHILD=1`; the child (variable set) calls `retained(isize::MAX as usize + 1)` and then `std::process::exit(0)`. The parent asserts the child did not succeed and did not end with libtest's failure code 101. `#[cfg_attr(miri, ignore = "starts a process")]`. |
| `a_cloned_channel_and_queue_still_count_their_handles` | `retain_tests.rs` | The edit breaking the count: clone a `GkTreiberChannel<u64>` and a `GkTreiberMpmc<Job>` 3 times, drop all, with a `GkRegionMemory` whose `in_use()` is 0 at the end. |

Miri: the lib tests run under `just miri` already (`--lib`); the child-process test is ignored there.
Loom: none; no interleaving changed.

## 6. Gates

`just verify`, `just miri`. `grep -n 'Instant::now() + ' src/` finds nothing. `grep -n 'refs.fetch_add' src/` finds
two lines, both inside `retained(..)`. `grep -n '^version = "0.18.0"' Cargo.toml` and `grep -n '^## 0.18.0'
CHANGELOG.md` each find one line.
