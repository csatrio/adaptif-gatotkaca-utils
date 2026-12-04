//! Loom models of the node pool that ships. With `--cfg gk_loom`, `treiber_channel::pool` takes its inbox and its count
//! from loom, so these tests run the same code as a release build, not a copy.
//!
//! What fails a model:
//! - a node handed out twice, or not coming home: the models compare the addresses the pool hands out;
//! - a value dropped twice or never: every value holds a loom `Arc`, which loom checks at the end of each execution;
//! - memory freed twice or never, or freed while a box still uses it: a counting memory must be back at zero after the
//!   join (a use after free is Miri's to see: `tests/treiber_pool.rs`).
//!
//! Limits:
//! - The blocks are plain memory and their links `std` atomics: loom does not see an access to them, so an ordering
//!   that only orders those accesses (the `Release` of a return, the `AcqRel` of the owner's drop) has its written
//!   reason in `pool.rs` and Miri's runs behind it, not these models. Measured with Miri's default seed: a `Relaxed`
//!   return makes `many_threads_give_back_to_one_pool` report a data race, a `Relaxed` swap in the drop
//!   `the_pool_is_dropped_while_its_boxes_come_home` (both in `tests/treiber_pool.rs`); these models pass either way.
//! - At most 3 preemptions per execution (like the other models), `LOOM_MAX_PREEMPTIONS` sets another bound.
//!
//! ```sh
//! RUSTFLAGS="--cfg gk_loom" cargo test --release --test loom_pool
//! ```
#![cfg(gk_loom)]

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{GkChannelMemory, GkHeapMemory, GkPoolBox, GkTreiberPool, GkTreiberPoolConfig};

use loom::{sync::Arc, thread};

use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
};

// ==== Helpers ====

fn check(model: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    // Loom reads these from the environment, and a run that one of them cuts short passes.
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.checkpoint_file = None;
    // `LOOM_MAX_PREEMPTIONS` is the one limit still taken from the environment (to try a deeper bound). Below 3 it
    // explores less than this gate is meant to: leave it unset for `just loom`.
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(3);
    }
    builder.max_branches = 10_000;
    // Counted with `std` types, which outlive the closure: a model that explores one schedule shows nothing.
    let runs = std::sync::Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    builder.check(move || {
        counted.fetch_add(1, Ordering::Relaxed);
        model()
    });
    assert!(runs.load(Ordering::Relaxed) > 1, "the model explored one schedule only, so it shows nothing");
}

/// A value loom tracks: dropped twice or never, its `Arc` is reported.
#[derive(Debug)]
struct Value {
    id: u64,
    _alive: Arc<()>,
}

fn value(id: u64) -> Value {
    Value { id, _alive: Arc::new(()) }
}

/// Where a box's value lives.
fn address(node: &GkPoolBox<Value>) -> usize {
    (&**node as *const Value).addr()
}

/// A bounded pool of `nodes` on the heap.
fn bounded(nodes: usize) -> GkTreiberPool<Value> {
    GkTreiberPool::with_config(GkTreiberPoolConfig::DEFAULT.with_slab_nodes(nodes).with_bounded(true)).unwrap()
}

/// The heap, counting the blocks out. A `std` atomic: the count is the test's bookkeeping, not part of the protocol.
#[derive(Clone, Default)]
struct Blocks(std::sync::Arc<AtomicUsize>);

impl Blocks {
    fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

// Safety: forwards to the heap.
unsafe impl GkChannelMemory for Blocks {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0.fetch_sub(1, Ordering::Relaxed);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(ptr, layout) }
    }
}

/// An unbounded pool in a counting memory: a slab of 2 and blocks of 1 beyond it.
fn counted(memory: &Blocks) -> GkTreiberPool<Value, Blocks> {
    let config = GkTreiberPoolConfig::DEFAULT.with_slab_nodes(2).with_grow_nodes(1);
    GkTreiberPool::with_memory(config, memory.clone()).unwrap()
}

// ==== Returns against the owner ====

/// A box is dropped while the owner, with its other node out, allocates: the owner's look at the inbox races the
/// return. The `alloc` gets that node or hands the value back; both outcomes must occur across the schedules.
#[test]
fn a_return_races_the_owners_take() {
    let outcomes = std::sync::Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let seen = outcomes.clone();
    check(move || {
        let mut pool = bounded(2);
        let returning = pool.alloc(value(0)).unwrap();
        let held = pool.alloc(value(1)).unwrap();
        let (returning_at, held_at) = (address(&returning), address(&held));
        let returner = thread::spawn(move || drop(returning));
        let owner = thread::spawn(move || {
            let first = pool.alloc(value(2));
            (pool, first)
        });
        returner.join().unwrap();
        let (mut pool, first) = owner.join().unwrap();
        match first {
            Ok(node) => {
                assert_eq!(address(&node), returning_at, "the owner got a node that was not at home");
                seen[0].fetch_add(1, Ordering::Relaxed);
            }
            Err(back) => {
                assert_eq!(back.id, 2, "the value came back changed");
                seen[1].fetch_add(1, Ordering::Relaxed);
            }
        }
        let again = pool.alloc(value(3)).expect("the returned node never came home");
        assert_eq!(address(&again), returning_at);
        assert_ne!(address(&again), held_at);
        assert!(pool.alloc(value(4)).is_err(), "a node was handed out twice");
        drop((held, again, pool));
    });
    let [taken, refused] = [outcomes[0].load(Ordering::Relaxed), outcomes[1].load(Ordering::Relaxed)];
    assert!(taken > 0 && refused > 0, "only one outcome was reached: taken {taken}, refused {refused}");
}

/// Two boxes are dropped at once, on two threads: both compare-and-swaps land, and the owner gets both nodes back.
#[test]
fn two_returns_race() {
    check(|| {
        let mut pool = bounded(2);
        let first = pool.alloc(value(0)).unwrap();
        let second = pool.alloc(value(1)).unwrap();
        let mut expected = [address(&first), address(&second)];
        let returners = [thread::spawn(move || drop(first)), thread::spawn(move || drop(second))];
        for returner in returners {
            returner.join().unwrap();
        }
        let again = [pool.alloc(value(2)).unwrap(), pool.alloc(value(3)).unwrap()];
        let mut got = [address(&again[0]), address(&again[1])];
        got.sort_unstable();
        expected.sort_unstable();
        assert_eq!(got, expected, "a node was lost or handed out twice");
        assert!(pool.alloc(value(4)).is_err(), "a third node was handed out");
        drop((again, pool));
    });
}

// ==== Returns against the owner's drop ====

/// A box is dropped while the pool is dropped: whichever is last frees the memory, exactly once.
#[test]
fn a_return_races_the_pools_drop() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = counted(&memory);
        let out = pool.alloc(value(0)).unwrap();
        // One node at home on the private list, so the drop counts it.
        let home = pool.alloc(value(1)).unwrap();
        pool.free(home);
        let returner = thread::spawn(move || drop(out));
        let owner = thread::spawn(move || drop(pool));
        returner.join().unwrap();
        owner.join().unwrap();
        assert_eq!(memory.get(), 0, "the pool's memory was not freed exactly once");
    });
}

/// Two boxes are dropped on two threads while the model's own thread drops the pool (it is not `Sync`, so it cannot be
/// shared): returns land in the inbox, see the orphan, or both.
#[test]
fn two_returns_race_the_pools_drop() {
    check(|| {
        let memory = Blocks::default();
        let mut pool = counted(&memory);
        let first = pool.alloc(value(0)).unwrap();
        let second = pool.alloc(value(1)).unwrap();
        let returners = [thread::spawn(move || drop(first)), thread::spawn(move || drop(second))];
        drop(pool);
        for returner in returners {
            returner.join().unwrap();
        }
        assert_eq!(memory.get(), 0, "the pool's memory was not freed exactly once");
    });
}
