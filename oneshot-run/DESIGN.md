# oneshot-run: the design in one page

Specified 2026-12-04 at commit `8783c3f` (0.17.1). Nothing here has been compiled or run: the relay builds it.
The decisions behind it are in `DECISIONS.md`, what the code reading found in `FINDINGS.md`, and the page an
implementor builds from is the unit's own under `spec/`.

## What is asked, and what answers it

| Asked | Answer | Units |
|---|---|---|
| A oneshot channel for `GkTreiberChannel` and `GkTreiberMpmc`; the sender waits on the Treiber node it sent | `GkOneshotNode`: one node that carries the payload out and the answer back. It is a `TreiberNode`, so it is the job itself in `GkTreiberMpmc`, and its sender end is the value in `GkTreiberChannel`. | 4, 5 |
| Waiting and waking abstracted, for threads and green threads | `GkWaiter` (kept by the waiting context) and `GkWakeHandle` (owned, given away, used up by the wake-up). Threads, async tasks and a thread-with-a-`Waker` ship; a green-thread runtime implements two small traits. | 4 |
| Better pooling of the Treiber types and their jobs, recycling included | `GkTreiberPool` + `GkPoolBox`: the thread channel's own inbox and `pending` protocol, made generic, so any intrusive job can be pooled and sent home from any thread. And the channel's own nodes are touched first when used. | 2, 3 |
| Performance, found by reading, measured here | Two changes to the channel (no pass over the slab; one cache line per sender per lap), and no allocation per job or per call through the pool. Measured against the untouched commit on this machine, old and new interleaved. | 2, 6 |
| Bugs seen on the way | `recv_timeout(Duration::MAX)` panics; a handle count that can wrap on 32-bit targets. | 1 |

## One call, end to end

```text
caller thread (or green thread, or task)                 answering side (channel receiver, or a pool worker)
----------------------------------------                 -------------------------------------------------
(tx, rx) = pool.oneshot(request)        node: [link | home | next | slot: EMPTY | payload: request]
lane.push(tx.into_raw())   -- or --   sender.send(tx)
                                                         tx = GkOneshotSender::from_raw(job)  -- or --  receiver.recv()
rx.recv(&mut waiter):                                    reply = work(tx.payload())
  slot EMPTY -> spin a little                            tx.send(reply):
  handle = waiter.handle()                                 write the value
  slot EMPTY -> WAITING (one CAS)                          slot WAITING -> WAKING (one CAS), move the handle out
  waiter.wait()   ......................................   slot -> READY (last touch), handle.wake()
  slot READY: take the value
  node goes home to the pool (one CAS; none through pool.free)
```

If the answer is there first, the caller's `recv` takes it without registering (no compare-and-swap, no sleep). If
the caller gives up first (drop, or a timeout it does not retry), the slot says `ABANDONED`, the answering side
gets its value back from `send` and sends the node home itself. If the job is never run or the value never
received, dropping it closes the slot and the caller's wait ends with `DISCONNECTED`. Exactly one side recycles
the node, and the slot's one atomic decides which.

## Why it is shaped this way (the three choices that carry the rest)

1. **The handle is owned and moved out before the value is published.** The completing side takes the handle out
   of the slot, then stores `READY`, then wakes. After that store it never touches the node, so the waiting side
   may recycle it at once, and a wake-up that takes long or panics holds nothing. The price is one transient
   state (`WAKING`, a few instructions, no user code) that a waiter spins through and a poll answers by asking to
   be polled again. `GkWaker`, used through a shared reference by both sides, cannot give this: that is the
   window 0.17.1 closed for the channel with `hook_home` and task cells.
2. **Both sides decide on one atomic.** Register and complete are compare-and-swaps on the slot's state, so "check,
   register, check again" is a single step and no fence is needed. The same atomic says who frees the node.
3. **The node is the job.** One node, from the caller's pool, goes out as the job and comes back through its own
   reply. Nothing else is allocated or handed over per call, and the pool's return path is the one the thread
   channel has used since 0.12.

## Units, in the order the relay builds them

| # | Unit | New public names | Proof |
|---|---|---|---|
| 1 | Fixes | - | a test that panics before; a predicate test and a child-process abort test |
| 2 | Channel nodes | - | a memory that shows which bytes were touched; the existing suites and loom models unchanged; old against new on the channel benchmark |
| 3 | Pool | `GkTreiberPool`, `GkTreiberPoolConfig`, `GkPoolBox`, `GK_POOL_SLAB_NODES`, `GK_POOL_GROW_NODES` | 18 tests, 4 loom models, a forced interleaving under Miri with address reuse |
| 4 | Waiting and the slot | `GkWaiter`, `GkWakeHandle`, `GkThreadWaiter`, `GkThreadWakeHandle`, `GkTaskThreadWaiter`, `GkOneshotSlot`, `GkOneshotAbandoned` | 21 tests, 7 loom models, heap slots under Miri |
| 5 | Oneshot | `GkOneshotNode`, `GkOneshotSender`, `GkOneshotReceiver`, `GkOneshotPool`, `gk_oneshot`, `gk_oneshot_with`, `GkTreiberPool::oneshot` | 23 tests through both transports, 6 loom models |
| 6 | Benchmarks | - | calls per second and round trip against crossbeam and `std`; pool against `Box`; the last look at the existing tables |
| 7 | Documents | - | README and AGENTS examples run as doctests |

Each unit ends with `just verify` and `just miri` passing, a judge that reads the diff against the unit's page,
and the mutations of its page shown to fail a named test. Version 0.18.0, not released.

## What is not in it

See "Left for later" in `DECISIONS.md`. The two a user of green threads will meet first: the channel's own
receiver still sleeps through `GkWaker`, and a bounded sender that is full still spins and yields the OS thread.
