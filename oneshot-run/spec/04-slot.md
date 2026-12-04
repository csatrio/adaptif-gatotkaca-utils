# 04. Waiting, waking, and the oneshot slot

**Status**: specified, not built. **Scope**: the two traits a context waits and is woken through, their shipped
implementations, and `GkOneshotSlot`, the state machine one value passes through. **Out of scope**: who owns the
slot's memory and how it is recycled (unit 5 builds that on what this unit's functions return), `GkWaker` and the
channel's receiver.
**Decisions it rests on**: U6 (the user's: the sender waits on the node it sent; threads and green threads through
one abstraction), S2, S3, S4, N1, N2 (mine). **Depends on**: unit 1.
**Owns**: `src/treiber_channel/channel_waker.rs` (additions only), new `src/treiber_channel/oneshot.rs` (the slot
part), `src/treiber_channel/wake_slot.rs` (its `UnsafeCell` wrapper becomes `pub(super)`),
`src/treiber_channel/mod.rs` (`pub mod oneshot;`), new `tests/treiber_oneshot_slot.rs`, new
`tests/loom_oneshot.rs` (slot models), `src/lib.rs`, `tests/auto_traits.rs`, `Justfile`, `CHANGELOG.md`.
**Facts**: loom 0.7.3 has `loom::thread::{current, park}`, `Thread::unpark`, `loom::sync::atomic::AtomicU8` with
`with_mut`, and `loom::cell::UnsafeCell::with_mut` (read in `~/.cargo/registry/src/*/loom-0.7.3/src/`).
`std::thread::park` returns at once if an `unpark` came first (its token). `std::task::Wake` is implemented for
`Arc<W>` and gives a `Waker` without `unsafe`. Nothing unverified.

## 1. Interfaces and data

### 1.1 The abstraction (`channel_waker.rs`)

```rust
/// What wakes one waiting context: an owned handle, sent to whoever will end the wait, and used up by the wake-up.
///
/// The other half of [`GkWaiter`]. A handle may be woken on any thread, at most once (waking takes it), or never:
/// it is then dropped, on any thread. Waking a context that no longer waits must be harmless.
pub trait GkWakeHandle: Send + 'static {
    /// Ends the wait of the context this handle was made for, now or the next time it waits. May panic; the panic
    /// goes to whoever completed the oneshot, after the value was delivered.
    fn wake(self);
}

/// How one execution context waits: an OS thread, a green thread, a loop that runs other work meanwhile.
///
/// The context that waits keeps the waiter and never shares it. Before it may sleep it asks for a handle, which the
/// oneshot hands to the other side; then it calls `wait`.
///
/// To implement it for a green-thread runtime: `handle` returns what makes the current green thread runnable
/// again (its id and a reference to the run queue), and `wait` switches to the scheduler until that happened.
pub trait GkWaiter {
    /// The handle that wakes this context.
    type Handle: GkWakeHandle;

    /// A handle for the wait that follows. Called on the waiting context, with nothing registered yet. May panic:
    /// the oneshot is then as before the call.
    fn handle(&mut self) -> Self::Handle;

    /// Suspends the context until a handle from [`handle`](Self::handle) was woken, or `timeout` passed. A wake-up
    /// that came before this call must end it at once (as `std::thread::park` does with its token), or the call
    /// must return by itself within a bounded time. It may return early for any reason: the oneshot looks again
    /// and, if nothing arrived, calls `wait` again with the same handle still registered.
    fn wait(&mut self, timeout: Option<Duration>);
}

/// [`GkWaiter`] for an OS thread: `std::thread::park`. Use it on the thread that waits.
#[derive(Clone, Copy, Debug, Default)]
pub struct GkThreadWaiter;

/// The handle of [`GkThreadWaiter`]: unparks the thread.
#[derive(Debug)]
pub struct GkThreadWakeHandle(/* private */ Thread);

/// [`GkWaiter`] for an OS thread whose handle is a [`Waker`], so one oneshot type serves threads and async tasks.
/// It belongs to the thread that created it (it is not `Send`). Creating it allocates once; waiting does not.
pub struct GkTaskThreadWaiter { /* waker: Waker, _not_send: PhantomData<*const ()> */ }
impl GkTaskThreadWaiter { pub fn new() -> Self; }
impl Default for GkTaskThreadWaiter;
impl fmt::Debug for GkTaskThreadWaiter;

impl GkWakeHandle for GkThreadWakeHandle;     // self.0.unpark()
impl GkWakeHandle for Waker;                  // Waker::wake(self): an async task, or anything that can make a Waker
impl GkWaiter for GkThreadWaiter;             // Handle = GkThreadWakeHandle; handle(): thread::current(); wait: park / park_timeout
impl GkWaiter for GkTaskThreadWaiter;         // Handle = Waker; handle(): self.waker.clone(); wait: park / park_timeout
```

`GkTaskThreadWaiter::new` builds its waker with `Waker::from(Arc::new(ThreadWake(thread::current())))`, where the
private `ThreadWake` implements `std::task::Wake` (`wake` and `wake_by_ref` both `unpark`).

Under `cfg(gk_loom)`, `thread::current`, `park` and `Thread` are `loom::thread`'s, and `wait(Some(_))` is
`loom::thread::yield_now()` (loom has no clock): the same switch at the top of the file as the atomics elsewhere.

Why a second abstraction beside `GkWaker`, for the module docs: `GkWaker` is one object both sides use through a
reference, for a receiver that sleeps many times; whoever wakes it holds it while `unpark` runs. A oneshot is
waited on once, by whoever sent the job, so the waiting side gives away an owned handle and keeps nothing shared.

### 1.2 The slot (`oneshot.rs`)

```rust
/// Room for one value that one side completes and the other side takes, and for the handle that wakes the taker.
/// The raw state machine: it owns no memory and frees none. [`GkOneshotNode`] is the safe form.
pub struct GkOneshotSlot<T, K: GkWakeHandle = GkThreadWakeHandle> {
    state: AtomicU8,                                  // loom's under cfg(gk_loom)
    value: UnsafeCell<MaybeUninit<T>>,                // the wrapper from wake_slot.rs
    handle: UnsafeCell<MaybeUninit<K>>,
}

impl<T, K: GkWakeHandle> GkOneshotSlot<T, K> {
    pub const fn new() -> Self;                       // not `const` under cfg(gk_loom), as GkParkingStack::new
    // The completing side: exactly one of these two, once.
    pub unsafe fn complete(this: *const Self, value: T) -> Result<(), T>;
    pub unsafe fn close(this: *const Self) -> bool;
    // The completing side, before it completes: a hint that the other side gave up.
    pub unsafe fn is_abandoned(this: *const Self) -> bool;
    // The waiting side.
    pub unsafe fn try_take(this: *const Self) -> Result<Option<T>, GkTreiberChannelError>;
    pub unsafe fn wait<P: GkWaiter<Handle = K>>(this: *const Self, waiter: &mut P, timeout: Option<Duration>)
        -> Result<T, GkTreiberChannelError>;
    pub unsafe fn abandon(this: *const Self) -> GkOneshotAbandoned<T, K>;
}
impl<T> GkOneshotSlot<T, Waker> {
    pub unsafe fn poll_take(this: *const Self, cx: &mut Context<'_>) -> Poll<Result<T, GkTreiberChannelError>>;
}
impl<T, K: GkWakeHandle> Default for GkOneshotSlot<T, K>;
impl<T, K: GkWakeHandle> Drop for GkOneshotSlot<T, K>;       // drops a value never taken (READY) or a handle still registered (WAITING)
impl<T, K: GkWakeHandle> fmt::Debug for GkOneshotSlot<T, K>; // "GkOneshotSlot(..)", no state read
unsafe impl<T: Send, K: GkWakeHandle> Send for GkOneshotSlot<T, K> {}
unsafe impl<T: Send, K: GkWakeHandle> Sync for GkOneshotSlot<T, K> {}
impl<T, K: GkWakeHandle> RefUnwindSafe for GkOneshotSlot<T, K> {}   // every change is one atomic step, or a write nobody sees before the next one

/// What the waiting side found when it gave up; see [`GkOneshotSlot::abandon`].
pub struct GkOneshotAbandoned<T, K> {
    /// True: the completing side owns the slot's memory now, and frees it when it completes. False: the completion
    /// had already happened, and the memory is still the caller's.
    pub completer_owns: bool,
    /// A value that had arrived and was never taken.
    pub value: Option<T>,
    /// The handle that was registered and never used.
    pub handle: Option<K>,
}
```

Every function takes `*const Self`, not `&self`: the other side may free the slot's memory as soon as one step of
the function is visible, and a reference argument must stay valid until the function returns.

Roles and the common `# Safety` of every function: `this` is valid; there is one completing side, which calls
`complete` or `close` once in the slot's life; there is one waiting side, which calls its functions from one
context at a time, takes at most once, and calls nothing after `abandon`. Each function adds what it returns
about the memory.

States (`u8` constants, private):

| State | Means | `value` | `handle` | Entered by | Left by |
|---|---|---|---|---|---|
| `EMPTY` 0 | nothing yet | no | no | `new`; a retract (R) | W4, C2, A2 |
| `WAITING` 1 | the waiter registered | no, or written (C1) | yes, owned by the state | W4, P4 | C3, R |
| `WAKING` 2 | the completer is taking the handle out | as it will be | being moved | C3 | C3b (the completer only; no user code runs here) |
| `READY` 3 | completed with a value | yes | no | C2, C3b | T (to `TAKEN`) |
| `CLOSED` 4 | completed without one | no | no | C2, C3b | - |
| `ABANDONED` 5 | the waiter gave up first | no, or written and returned (C4) | no | A2 | - |
| `TAKEN` 6 | the value was moved out | no | no | T, A3 | - |

"Owned by the state": while the state is `WAITING`, the handle belongs to whoever moves the state away from it
with a compare-and-swap, and to nobody before.

## 2. Behaviour

Labels are referred to by sections 3 and 5. `CAS(a -> b, success, failure)` is a strong `compare_exchange` unless
marked weak.

**C. `complete(this, value)` and `close(this)`** (completing side). `complete` first writes the value (C1); both
then run `finish(terminal)` with `READY` or `CLOSED`:

```
C1  (complete only) value.write(value)        // only this side writes it, once; nobody reads it before READY
    state = load(Acquire)
    loop:
C2    EMPTY:     CAS_weak(EMPTY -> terminal, Release, Acquire): Ok => return delivered; Err(s) => state = s
C3    WAITING:   CAS_weak(WAITING -> WAKING, Acquire, Acquire): Err(s) => state = s; Ok =>
C3a                 h = handle.assume_init_read()         // the cell is empty again
C3b                 store(terminal, Release)              // LAST TOUCH of the slot
C3c                 h.wake()                              // user code, on a handle this side owns
                    return delivered
C4    ABANDONED: return abandoned
      other:     unreachable!("a oneshot was completed twice")
```

`complete` returns `Ok(())` for delivered and, for abandoned, `Err(value)` with the value read back out of the
slot (`assume_init_read`): the caller owns the slot's memory. `close` returns `true` for delivered and `false`
for abandoned. After "delivered" the caller must not touch the slot: the waiting side owns the memory and may
already have freed it. A panic in C3c leaves after the value was delivered.

**`is_abandoned(this)`**: `load(Relaxed) == ABANDONED`. A hint: a completer may skip work nobody waits for.

**T. Taking** (private, waiting side, state seen `READY` with `Acquire`): `v = value.assume_init_read();
store(TAKEN, Relaxed); v`. The memory stays the waiting side's.

**`try_take(this)`**: `load(Acquire)`: `READY` => `Ok(Some(T))`; `CLOSED` => `Err(DISCONNECTED)`; `EMPTY`,
`WAITING`, `WAKING` => `Ok(None)`; `TAKEN`, `ABANDONED` => `debug_assert!(false)` and `Err(DISCONNECTED)`.

**R. Retract** (private, waiting side): `CAS(WAITING -> EMPTY, Acquire, Acquire)`. `Ok` => the handle is this
side's again: `Some(handle.assume_init_read())`. `Err` => `None`: the completer has it (`WAKING`) or is done.

**W. `wait(this, waiter, timeout)`** (waiting side):

```
W0  deadline = timeout.and_then(|t| Instant::now().checked_add(t))       // too long to add: no deadline
W1  [not under gk_loom] up to SPIN_STEPS (6) times: if load(Acquire) != EMPTY break; Backoff::spin()
    registered = false                                // this call put its own handle into the slot
    loop:
      match load(Acquire):
W2      READY   => return Ok(T)
        CLOSED  => return Err(DISCONNECTED)
W3      WAKING  => snooze; continue                  // the completer is between C3 and C3b: a few instructions, no user code
W4      EMPTY   => if deadline passed: return Err(TIMEOUT)             // so a zero timeout is a try
                   h = waiter.handle()                                 // user code, nothing registered
                   handle.write(h)
                   CAS(EMPTY -> WAITING, Release, Acquire): Ok => registered = true;
                       Err(_) => { drop(handle.assume_init_read()); continue }
W4b     WAITING, not registered => if let Some(old) = R { drop(old) }; continue
                                                      // a handle left by an earlier poll, or by a wait that unwound,
                                                      // would wake someone else: take it out and register our own
        WAITING, registered     => {}                 // `wait` returned early; our handle is still in the slot
        other   => debug_assert!(false); return Err(DISCONNECTED)
W5    waiter.wait(remaining time, None if no deadline)                 // user code, registered
W6    if deadline passed: if let Some(h) = R: { drop(h); return Err(TIMEOUT) }      // else the loop takes what came
```

`snooze` is `mod.rs`'s helper (spin, then yield; `loom::thread::yield_now` under loom). `SPIN_STEPS` is a private
constant with a doc comment saying what it buys (a reply that is a microsecond away costs no sleep and no wake-up).
After `Err(TIMEOUT)` the slot is `EMPTY` or completed, nothing is registered, and the waiting side may wait again.
If `waiter.handle()` panics, the slot is as before the call. If `waiter.wait()` panics, the handle stays
registered: the waiting side then calls `abandon` (unit 5's receiver does, in its `Drop`), or waits or polls
again, which takes the stale handle out first (W4b, P3).

**P. `poll_take(this, cx)`** (waiting side, `K = Waker`):

```
    loop:
      match load(Acquire):
P1      READY   => return Ready(Ok(T))
        CLOSED  => return Ready(Err(DISCONNECTED))
P2      WAKING  => cx.waker().wake_by_ref(); return Pending       // the value is a few instructions away: be polled again
P3      WAITING => match R: None => continue;
                              Some(old) => if !old.will_wake(cx.waker()) { new = cx.waker().clone(); drop(old); h = new } else { h = old }
                                           goto P4 with h
        EMPTY   => h = cx.waker().clone()                          // user code, nothing registered
P4                 handle.write(h); CAS(EMPTY -> WAITING, Release, Acquire): Ok => return Pending;
                       Err(_) => { drop(handle.assume_init_read()); continue }
        other   => debug_assert!(false); return Ready(Err(DISCONNECTED))
```

P2 never waits for the completer and never loses a wake-up: the completer's C3c wakes the handle it took, which
may belong to an earlier task, so this poll asks for another poll itself. In P3, clone before dropping the old
waker; if the clone panics, `old` is dropped by the unwind and the slot is `EMPTY`.

**A. `abandon(this)`** (waiting side; it runs no user code and returns what it found):

```
    left = { completer_owns: false, value: None, handle: None }
    loop:
      match load(Acquire):
A1      WAITING   => left.handle = R (if None, loop again)             // then EMPTY, or the completer took it
A2      EMPTY     => CAS(EMPTY -> ABANDONED, Release, Acquire): Ok => { left.completer_owns = true; return left }   // LAST TOUCH
        WAKING    => snooze
A3      READY     => left.value = Some(value.assume_init_read()); store(TAKEN, Relaxed); return left
        CLOSED | TAKEN => return left
        ABANDONED => unreachable!("a oneshot was abandoned twice")
```

After a result with `completer_owns == true` the caller must not touch the slot. The caller drops `left.value` and
`left.handle` (user code) after it has dealt with the memory.

**`Drop for GkOneshotSlot`** (exclusive access, so no ordering): `READY` => drop the value; `WAITING` => drop the
handle; every other state holds nothing.

**Progress.** `complete`, `close`: lock-free, and wait-free unless the waiter registers and retracts in a loop
(each retry needs the waiter to move the state). They never wait for the waiting side. `try_take`, `poll_take`:
never wait. `wait`, `abandon`: wait only at W3 and in A's `WAKING` arm, for a completer that is between two of its
own instructions and runs no user code there; if that thread is descheduled exactly there, they yield until it
runs. Nothing allocates.

**Orderings and edges.**

| Access | Ordering | Edge |
|---|---|---|
| C2 success | `Release` | the value's write (C1) happens before the taker's `Acquire` load |
| C3 success | `Acquire` | the waiter's write of the handle (W4, P4, `Release`) happens before C3a reads it |
| C3b | `Release` | the value's write, and the completer's last use of the slot, happen before the taker reads, frees or reuses it |
| W4, P4 success | `Release` | the handle's write happens before C3a |
| R success | `Acquire` | nothing of the completer's is read: `Acquire` only keeps the failure and success sides alike |
| A2 success | `Release` | the waiter's last use of the slot (R's read of the handle) happens before the completer frees or reuses it |
| every load that decides (C, W, P, A, `try_take`) and every failure ordering | `Acquire` | the state it acts on carries what the other side wrote |
| `is_abandoned`, T's and A3's `store(TAKEN)` | `Relaxed` | a hint; and a state only the owner of the memory reads afterwards |

No fence and no `SeqCst`: "register, then look again" is one compare-and-swap on `state` (W4, P4), and "complete,
then look for a waiter" is one too (C2, C3). Both sides modify the same atomic, so one of them sees the other.
Nothing can change and change back unnoticed: the only cycle is `EMPTY -> WAITING -> EMPTY`, made by the waiting
side alone, and the completer's compare-and-swaps are right on either value.

## 3. Invariants and failure analysis

1. The value is written at most once (C1) and leaves the slot at most once: T, A3, C4 (`complete`'s `Err`), or
   the slot's `Drop`.
2. A handle that was registered is consumed exactly once: woken (C3c), or dropped by the waiting side (W4's and
   P4's failure arm, W6, P3, the caller of `abandon`), or dropped with the slot.
3. Exactly one side owns the slot's memory at the end: the waiting side after "delivered", the completing side
   after `completer_owns`. The two answers are given by one compare-and-swap each, on the same atomic (C2 or C3
   against A2), so both cannot be told "yours" and both cannot be told "not yours".
4. The handle's cell is written only in `EMPTY`, by the waiting side, and read only by whoever moved the state
   away from `WAITING`. The value's cell is written only by the completing side before its terminal store.
5. No user code runs in `WAKING`.
6. After a side's last touch (C3b, C2's success, A2's success) that side reads and writes nothing in the slot.

The comment for C3a to C3c:

> Safety: the compare-and-swap took the state away from `WAITING`, so the handle is ours, and it was written before
> the `Release` we acquired. It is moved out before the terminal store because that store hands the slot to the
> waiting side, which may free it at once: nothing of the slot is used after it, and the wake-up runs on our own
> copy of the handle.

The comment for W4 and P4's write:

> Safety: the state is `EMPTY` and only this side leaves `EMPTY` towards `WAITING`, so the completing side does not
> touch the handle's cell until the compare-and-swap below publishes it. If that fails, the completion happened
> without the handle, and it is still ours to take back out.

Race matrix:

| Pair | Interleavings and outcome |
|---|---|
| C / W (register) | C2 first: W4's CAS fails, the waiter drops its handle and takes the value without sleeping. W4 first: C3 claims the handle, C3b publishes, C3c wakes; the waiter is in W5 or about to be, and a wake-up before `wait` ends it at once (the waiter's contract). A waiter woken while the state is still `WAKING` (it cannot be: C3c is after C3b) or returning early for another reason: W3 yields until C3b. |
| C / R (timeout, re-poll) | R first: the state is `EMPTY`, C2 delivers, nobody is woken; the waiter returned `TIMEOUT` (or registers again in P4, whose CAS then fails and it takes the value). C3 first: R fails; the waiter's loop sees `WAKING` or the terminal state and takes the value. The handle is woken once, harmlessly. |
| C / A | A2 first: C4, the completer keeps its value and the memory. C2 or C3 first: A finds `READY` (returns the value, memory stays the waiter's), `CLOSED`, or `WAKING` (yields until C3b). From `WAITING`: A1's R against C3 as above. |
| C / P | As C / W, with P2 in place of W3: the poll asks to be polled again and returns `Pending`. |
| C / `try_take` | `Ok(None)` or the outcome; never a torn value (`READY` is stored after the value). |
| `close` / any | As `complete` with no value: the waiting side gets `DISCONNECTED`. |
| C3c panics | The state is terminal and the slot is the waiter's; the panic leaves `complete` or `close`. |
| `handle()` or the waker's `clone` panics | Nothing registered; state `EMPTY` (after P3: `EMPTY`, old waker dropped). |
| `wait()` panics | State `WAITING` or beyond; the waiting side abandons (A1 retracts). |
| two completions, two takers | Excluded by the roles (`# Safety`); debug builds stop at the `unreachable!` or the assertion. |

## 4. Integration

- `src/treiber_channel/mod.rs`: `pub mod oneshot;`. `wake_slot.rs`: the `UnsafeCell` wrapper and its `new` and
  `with_mut` become `pub(super)`.
- `src/lib.rs`: add `GkTaskThreadWaiter, GkThreadWaiter, GkThreadWakeHandle, GkWaiter, GkWakeHandle` to the
  `channel_waker` re-export, and `pub use treiber_channel::oneshot::{GkOneshotAbandoned, GkOneshotSlot};`. Crate
  docs: extend the `channel_waker` line with "and [`GkWaiter`] / [`GkWakeHandle`], how the sender of a job waits
  for its reply"; add "- [`treiber_channel::oneshot`]: [`GkOneshotSlot`], room for one value and the handle that
  wakes whoever waits for it." (unit 5 extends this line).
- `tests/auto_traits.rs`:

  ```
  GkThreadWaiter:                [true,  true,  true,  true,  true];
  GkThreadWakeHandle:            [true,  true,  true,  true,  true];
  GkTaskThreadWaiter:            [false, false, true,  true,  true];
  GkOneshotSlot<String>:         [true,  true,  true,  true,  true];
  GkOneshotSlot<String, std::task::Waker>: [true, true, true, true, true];
  GkOneshotAbandoned<String, GkThreadWakeHandle>: [true, true, true, true, true];
  ```

  As in unit 3: if the compiler disagrees with one of the last two columns, find the field that decides it and
  report; `Send` and `Sync` are as written.
- `Justfile`: `loom` gets `--test loom_oneshot`; `miri`, second line, gets `--test treiber_oneshot_slot`.
- `CHANGELOG.md` under `## 0.18.0`:

  ```markdown
  - Added `GkWaiter` and `GkWakeHandle`: how the context that sent a job waits for its reply, and what wakes it. The
    waiting context gives away an owned handle and keeps the waiter, so nothing is shared while a wake-up runs.
    Shipped: `GkThreadWaiter` (an OS thread), `std::task::Waker` as a handle (async tasks), `GkTaskThreadWaiter` (a
    thread that waits with a `Waker`). A green-thread runtime implements the two traits.
  - Added `GkOneshotSlot<T, K>`: the raw state machine of a oneshot, for a node of your own: one side completes it
    with a value (or closes it), the other takes the value, waits for it through a `GkWaiter`, polls for it, or
    abandons it. Each side learns from its last call whether the slot's memory is now its own.
  ```

## 5. Verification

`tests/treiber_oneshot_slot.rs` (run by `just test` and `just miri`). The tests own the slot's memory themselves:
a `Box` turned into a raw pointer, freed by the side the functions say owns it, so Miri sees a use after the last
touch.

| Test | Shows |
|---|---|
| `a_value_completed_first_is_taken_without_waiting` | C2 then W2: a waiter whose `handle` and `wait` panic is never called. |
| `a_waiting_thread_is_woken_by_the_completion` | W4, W5, C3: `GkThreadWaiter`; the waiter is seen asleep (a flag set in a wrapper's `wait`) before the completion. |
| `a_closed_slot_disconnects_the_waiter` | `close` before and during the wait. |
| `a_completion_after_the_abandon_keeps_its_value` | A2 then C4: `completer_owns`, then `Err(value)`; the completer frees the box. |
| `an_abandon_after_the_completion_returns_the_value` | C2 then A3: `value: Some`, `completer_owns == false`. |
| `an_abandon_while_registered_returns_the_handle` | A1: register through `poll_take`, abandon: `handle: Some`, and the completer then gets `Err`. |
| `a_wait_that_times_out_can_wait_again` | W6 and R: a 5 ms timeout gives `TIMEOUT`; a later completion is taken by a second `wait`. |
| `a_zero_timeout_is_a_try` | W4's deadline check: `TIMEOUT` with `handle` never called; `Ok` when the value is there. |
| `the_longest_timeout_does_not_panic` | W0: `Some(Duration::MAX)` with a value ready. |
| `a_wait_after_a_poll_registers_its_own_handle` | W4b: a `Waker` slot is polled once (`Pending`, task A registered); then a thread waits on it with `GkTaskThreadWaiter`; the completion wakes the thread (not a hang), and task A's waker was dropped unwoken. |
| `an_early_return_does_not_register_again` | W's `WAITING` arm: a waiter whose `wait` returns at once 5 times: `handle` was called once. |
| `a_poll_registers_and_the_completion_wakes_it` | P4, C3c: a waker that sets a flag. |
| `a_poll_with_another_waker_wakes_only_the_last` | P3: two wakers with counters: the first is dropped unwoken, the second is woken once. |
| `a_poll_with_the_same_waker_keeps_it` | P3's `will_wake` arm: the clone count stays 1. |
| `a_panicking_wake_still_delivers` | C3c: `complete` unwinds, `try_take` returns the value. |
| `a_panicking_handle_leaves_the_slot_empty` | W4: after the unwind, `complete` is `Ok` and `try_take` has the value. |
| `a_panicking_wait_leaves_a_handle_to_abandon` | W5: after the unwind, `abandon` returns the handle. |
| `a_waiter_that_runs_other_work_while_it_waits` | The abstraction beyond threads: one OS thread, a waiter whose `wait` runs closures from a local queue until its handle set a flag; one of those closures completes the slot. A `thread::park` here would hang. |
| `a_thread_waits_with_a_task_handle` | `GkTaskThreadWaiter` on a `GkOneshotSlot<_, Waker>`, completed from another thread. |
| `a_slot_dropped_with_a_value_or_a_handle_drops_it` | `Drop`: drop counters for both. |
| `timeouts_race_completions` | W6 against C: 2 000 rounds (40 under Miri), a 1 to 50 µs timeout against a completer started at the same time; in every round the value is taken exactly once (by the first or a second `wait`) or returned to the completer, and the box is freed by the side that was told so. |

`tests/loom_oneshot.rs` (`#![cfg(gk_loom)]`, the `check` helper; the slot in a `Box` freed by the owning side;
values holding a loom `Arc`; a model's waiter is `GkThreadWaiter`, which is loom's park under `gk_loom`, and a
task is the `Task` flag of `tests/loom_channel.rs`):

| Model | Threads | Asserts |
|---|---|---|
| `a_completion_races_the_wait` | `complete` / `wait(None)` | the value arrives; a lost wake-up is a deadlock |
| `a_close_races_the_wait` | `close` / `wait(None)` | `DISCONNECTED`; no deadlock |
| `a_completion_races_a_poll` | `complete` / `poll_take`, then the poller waits for its task's flag and polls again | `Ready(Ok)` at the first or the second poll; P2's path counts as a wake-up |
| `a_completion_races_a_second_poll` | `complete` / two polls with two tasks | the value arrives by a poll after the last task was woken or self-woken; the first task's waker is dropped or woken, never leaked |
| `a_completion_races_the_abandon` | `complete` / `abandon` (nothing registered) | exactly one of: `Err(value)` and `completer_owns`; or `Ok` and the value in `left.value`; the box is freed once, by the owner |
| `a_completion_races_the_abandon_of_a_registered_waiter` | `complete` / poll then `abandon` | as above; the handle is woken or returned, once |
| `a_close_races_the_abandon` | `close` / `abandon` | `close`'s answer and `completer_owns` agree; freed once |

Loom has no clock, so W6's deadline branch is not modelled: its compare-and-swap is R, which the poll and abandon
models run, and `timeouts_race_completions` runs the branch itself.

Mutations the judge applies:

| Mutation | Fails |
|---|---|
| C3b before C3a (publish, then read the handle) | `a_completion_races_the_wait` under loom (unsynchronised access to the handle's cell) or under Miri (`a_waiting_thread_is_woken_by_the_completion` with heap slots: use after free) |
| W4 with a plain `store(WAITING)` in place of the compare-and-swap | `a_completion_races_the_wait` (deadlock or a lost value) |
| P2 returning `Pending` without `wake_by_ref` | `a_completion_races_a_second_poll` (deadlock) |
| A2 returning `completer_owns: true` without the compare-and-swap succeeding | `a_completion_races_the_abandon` (double free) |
| W4b removed (a `WAITING` state always counts as "registered") | `a_wait_after_a_poll_registers_its_own_handle` (a hang, reported by `within`) |

Cannot be tested here: nothing a green-thread runtime would add beyond `a_waiter_that_runs_other_work_while_it_waits`
(no such runtime is a dependency).

## 6. Gates

`just verify`, `just miri`. `grep -c 'loom_oneshot' Justfile` and `grep -c 'treiber_oneshot_slot' Justfile` are
at least 1. `grep -n 'fn complete(&self\|fn close(&self\|fn abandon(&self' src/treiber_channel/oneshot.rs` finds
nothing (rule 4 of `00-common.md`). `grep -En 'Ordering::SeqCst|fence\(' src/treiber_channel/oneshot.rs` finds nothing.
