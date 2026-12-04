//! GkTreiberPool and GkPoolBox: nodes reused on the owner's thread and sent home from others, bounded and growing
//! pools, `shrink`, values dropped exactly once, boxes that outlive their pool, exhausted memory, panicking drops,
//! alignment, and pooled jobs carried through `GkTreiberMpmc`.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GK_POOL_GROW_NODES, GK_POOL_SLAB_NODES, GkChannelMemory, GkHeapMemory, GkPoolBox, GkRegionMemory, GkTreiberChannelError, GkTreiberMpmc,
    GkTreiberMpmcConfig, GkTreiberPool, GkTreiberPoolConfig, TreiberNode,
};

use std::{
    alloc::Layout,
    collections::HashSet,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::NonNull,
    sync::{
        Arc, Barrier, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicIsize, AtomicPtr, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

// ==== Helpers ====

/// Runs `f` on its own thread and panics with `HANG` if it is not done within `seconds` (a longer limit under Miri),
/// so a failed assertion and a hang look different.
#[track_caller]
fn within<R: Send + 'static>(seconds: u64, f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    let thread = thread::spawn(move || {
        let _ = tx.send(f());
    });
    let limit = if cfg!(miri) { LIMIT } else { seconds.min(LIMIT) };
    match rx.recv_timeout(Duration::from_secs(limit)) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Disconnected) => std::panic::resume_unwind(thread.join().unwrap_err()),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("HANG: not finished after {limit} s"),
    }
}

/// The longest wait, in seconds. Miri's clock counts interpreted steps, not real time, so there the real limit has to
/// come from whatever runs the test.
const LIMIT: u64 = if cfg!(miri) { 40 } else { 25 };

/// A workload: `full`, or `small` under Miri.
const fn load(full: u64, small: u64) -> u64 {
    if cfg!(miri) { small } else { full }
}

/// The tests that run long under Miri take turns: Miri's clock counts the steps of every thread in the process, so two
/// of them side by side would each be charged for the other's work against the limit of [`within`].
fn one_long_test_at_a_time() -> MutexGuard<'static, ()> {
    static LONG: Mutex<()> = Mutex::new(());
    LONG.lock().unwrap_or_else(PoisonError::into_inner)
}

fn config(slab_nodes: usize, grow_nodes: usize, bounded: bool) -> GkTreiberPoolConfig {
    GkTreiberPoolConfig::DEFAULT.with_slab_nodes(slab_nodes).with_grow_nodes(grow_nodes).with_bounded(bounded)
}

/// A bounded pool of `nodes` on the heap.
fn bounded<N>(nodes: usize) -> GkTreiberPool<N> {
    GkTreiberPool::with_config(config(nodes, 1, true)).unwrap()
}

/// Where a box's value lives.
fn address<N>(node: &GkPoolBox<N>) -> usize {
    (&**node as *const N).addr()
}

/// A value that counts its drops.
#[derive(Debug)]
struct Tracked {
    id: u64,
    drops: Arc<AtomicUsize>,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::Relaxed);
    }
}

fn tracked(id: u64, drops: &Arc<AtomicUsize>) -> Tracked {
    Tracked { id, drops: drops.clone() }
}

/// The heap, counting blocks out; `empty` refuses every request, `left` refuses once it ran out (`usize::MAX`: never).
#[derive(Clone)]
struct Counting {
    blocks: Arc<AtomicIsize>,
    empty: Arc<AtomicBool>,
    /// Allocations still granted.
    left: Arc<AtomicUsize>,
}

impl Default for Counting {
    fn default() -> Self {
        Self { blocks: Arc::default(), empty: Arc::default(), left: Arc::new(AtomicUsize::new(usize::MAX)) }
    }
}

impl Counting {
    fn blocks(&self) -> isize {
        self.blocks.load(Ordering::SeqCst)
    }
}

// Safety: the heap memory does the allocating.
unsafe impl GkChannelMemory for Counting {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        assert!(layout.size() > 0, "the pool asked its memory for zero bytes");
        // The budget is only set in single-threaded tests, so a load and a store are enough.
        let left = self.left.load(Ordering::Relaxed);
        if self.empty.load(Ordering::Relaxed) || left == 0 {
            return None;
        }
        if left != usize::MAX {
            self.left.store(left - 1, Ordering::Relaxed);
        }
        self.blocks.fetch_add(1, Ordering::SeqCst);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, block: NonNull<u8>, layout: Layout) {
        assert!(layout.size() > 0, "the pool gave its memory zero bytes back");
        self.blocks.fetch_sub(1, Ordering::SeqCst);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(block, layout) }
    }
}

// ==== The owner's list ====

#[test]
fn a_freed_node_is_the_next_one_allocated() {
    let mut pool = GkTreiberPool::<u64>::new();
    let first = pool.alloc(1).unwrap();
    let place = address(&first);
    pool.free(first);
    let again = pool.alloc(2).unwrap();
    assert_eq!(address(&again), place, "free did not put the node on the owner's list");
    assert_eq!(*again, 2);
}

#[test]
fn a_box_dropped_on_another_thread_comes_home() {
    within(10, || {
        let mut pool = bounded::<u64>(1);
        let first = pool.alloc(1).unwrap();
        let place = address(&first);
        assert_eq!(pool.alloc(2).unwrap_err(), 2);
        thread::spawn(move || drop(first)).join().unwrap();
        let again = pool.alloc(3).expect("the node dropped on another thread did not come home");
        assert_eq!(address(&again), place);
        assert_eq!(*again, 3);
    });
}

#[test]
fn a_bounded_pool_hands_the_value_back_when_every_node_is_out() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut pool = bounded::<Tracked>(2);
    let first = pool.alloc(tracked(1, &drops)).unwrap();
    let _second = pool.alloc(tracked(2, &drops)).unwrap();
    let refused = pool.alloc(tracked(3, &drops)).unwrap_err();
    assert_eq!(refused.id, 3, "the value came back changed");
    assert_eq!(drops.load(Ordering::Relaxed), 0, "a refused value was dropped");
    assert_eq!(pool.allocated(), 2);
    drop(first);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    let third = pool.alloc(refused).expect("a node came home, so the pool must take the value");
    assert_eq!(third.id, 3);
    assert_eq!(pool.allocated(), 2);
}

#[test]
fn an_unbounded_pool_grows_by_whole_blocks() {
    let mut pool = GkTreiberPool::<u64>::with_config(config(3, 2, false)).unwrap();
    assert_eq!(pool.allocated(), 3);
    let mut boxes = Vec::new();
    for (id, expected) in [3, 3, 3, 5, 5, 7, 7, 9].into_iter().enumerate() {
        boxes.push(pool.alloc(id as u64).unwrap());
        assert_eq!(pool.allocated(), expected, "after {} allocations", id + 1);
    }
    let values: Vec<u64> = boxes.iter().map(|node| **node).collect();
    assert_eq!(values, (0..8).collect::<Vec<_>>());
    let places: HashSet<usize> = boxes.iter().map(address).collect();
    assert_eq!(places.len(), boxes.len(), "a node was handed out twice");
}

// ==== Shrink ====

#[test]
fn shrink_frees_only_blocks_whose_nodes_are_all_at_home() {
    let memory = Counting::default();
    let mut pool = GkTreiberPool::<u64, Counting>::with_memory(config(2, 4, false), memory.clone()).unwrap();
    let mut boxes: Vec<_> = (0..6).map(|id| pool.alloc(id).unwrap()).collect();
    assert_eq!(pool.allocated(), 6);
    let blocks = memory.blocks();
    let last = boxes.pop().unwrap();
    // Some come home through `free`, some from another thread through the inbox.
    let away = boxes.split_off(3);
    for node in boxes {
        pool.free(node);
    }
    thread::spawn(move || drop(away)).join().unwrap();
    assert_eq!(pool.shrink(), 0, "a block with a node out was freed");
    assert_eq!(pool.allocated(), 6);
    assert_eq!(memory.blocks(), blocks);
    drop(last);
    assert_eq!(pool.shrink(), 4);
    assert_eq!(pool.allocated(), 2);
    assert_eq!(memory.blocks(), blocks - 1);
    assert_eq!(pool.shrink(), 0, "nothing is left to free");
    // The slab is kept, and the pool grows again after it.
    let again: Vec<_> = (0..3).map(|id| pool.alloc(id).unwrap()).collect();
    assert_eq!(pool.allocated(), 6);
    drop((again, pool));
    assert_eq!(memory.blocks(), 0);
}

#[test]
fn shrink_frees_a_block_that_was_never_used_up() {
    let memory = Counting::default();
    let mut pool = GkTreiberPool::<u64, Counting>::with_memory(config(1, 4, false), memory.clone()).unwrap();
    let slab = pool.alloc(0).unwrap();
    let grown = pool.alloc(1).unwrap();
    assert_eq!(pool.allocated(), 5);
    // Three nodes of the block were never used, and one is out.
    assert_eq!(pool.shrink(), 0, "a block with a node out was freed");
    let next = pool.alloc(2).unwrap();
    assert_eq!(address(&next), address(&grown) + size_of_block_of::<u64>(), "the unused nodes were not kept");
    pool.free(next);
    drop(grown);
    assert_eq!(pool.shrink(), 4, "a block whose unused nodes are at home stays");
    assert_eq!(pool.allocated(), 1);
    // No unused node of the freed block may be handed out: the pool grows again.
    let after = pool.alloc(3).unwrap();
    assert_eq!(*after, 3);
    assert_eq!(pool.allocated(), 5);
    drop((after, slab, pool));
    assert_eq!(memory.blocks(), 0);
}

/// The distance between two neighbouring nodes of one block: a link, a home pointer and the value, padded.
fn size_of_block_of<N>() -> usize {
    let (layout, _) = Layout::new::<AtomicPtr<u8>>().extend(Layout::new::<*const u8>()).unwrap();
    layout.extend(Layout::new::<N>()).unwrap().0.pad_to_align().size()
}

// ==== Values ====

#[test]
fn a_value_is_dropped_exactly_once() {
    let drops = Arc::new(AtomicUsize::new(0));
    let count = || drops.load(Ordering::Relaxed);
    let mut pool = GkTreiberPool::<Tracked>::with_config(config(2, 2, false)).unwrap();

    // The box is dropped.
    drop(pool.alloc(tracked(1, &drops)).unwrap());
    assert_eq!(count(), 1, "box dropped");

    // `free` on the owner's thread.
    let node = pool.alloc(tracked(2, &drops)).unwrap();
    pool.free(node);
    assert_eq!(count(), 2, "free");

    // `into_inner`: the value moves out, and neither the box nor the pool drops it.
    let node = pool.alloc(tracked(3, &drops)).unwrap();
    let value = GkPoolBox::into_inner(node);
    assert_eq!((value.id, count()), (3, 2), "into_inner");
    drop(value);
    assert_eq!(count(), 3, "the value taken out");

    // A box dropped after the pool; the pool's drop drops no value.
    let node = pool.alloc(tracked(4, &drops)).unwrap();
    drop(pool);
    assert_eq!(count(), 3, "the pool dropped a value");
    drop(node);
    assert_eq!(count(), 4, "box dropped after the pool");
}

#[test]
fn boxes_outlive_their_pool() {
    within(20, || {
        let memory = Counting::default();
        let mut pool = GkTreiberPool::<u64, Counting>::with_memory(config(2, 1, false), memory.clone()).unwrap();
        let boxes: Vec<_> = (0..3).map(|id| pool.alloc(id).unwrap()).collect();
        let blocks = memory.blocks();
        assert!(blocks > 0);
        drop(pool);
        assert_eq!(memory.blocks(), blocks, "the pool's memory was freed while boxes were out");
        let last = boxes.len() - 1;
        for (index, node) in boxes.into_iter().enumerate() {
            thread::spawn(move || assert_eq!(*node, index as u64)).join().unwrap();
            let expected = if index == last { 0 } else { blocks };
            assert_eq!(memory.blocks(), expected, "after {} of 3 boxes came home", index + 1);
        }
    });
}

#[test]
fn the_pool_is_dropped_while_its_boxes_come_home() {
    within(50, || {
        for round in 0..load(200, 10) {
            let memory = Counting::default();
            let mut pool = GkTreiberPool::<u64, Counting>::with_memory(config(4, 2, false), memory.clone()).unwrap();
            let barrier = Arc::new(Barrier::new(5));
            let threads: Vec<_> = (0..4)
                .map(|thread| {
                    let boxes: Vec<_> = (0..2).map(|id| pool.alloc(thread * 2 + id).unwrap()).collect();
                    let barrier = barrier.clone();
                    thread::spawn(move || {
                        barrier.wait();
                        drop(boxes);
                    })
                })
                .collect();
            barrier.wait();
            drop(pool);
            for thread in threads {
                thread.join().unwrap();
            }
            assert_eq!(memory.blocks(), 0, "round {round}");
        }
    });
}

#[test]
fn many_threads_give_back_to_one_pool() {
    let _turn = one_long_test_at_a_time();
    within(50, || {
        let total = load(100_000, 300);
        let mut pool = bounded::<u64>(64);
        let (seen_sender, seen) = mpsc::channel::<Vec<u64>>();
        let returners: Vec<_> = (0..4)
            .map(|_| {
                let (sender, receiver) = mpsc::channel::<GkPoolBox<u64>>();
                let seen_sender = seen_sender.clone();
                thread::spawn(move || {
                    let ids: Vec<u64> = receiver.into_iter().map(GkPoolBox::into_inner).collect();
                    seen_sender.send(ids).unwrap();
                });
                sender
            })
            .collect();
        drop(seen_sender);
        for id in 0..total {
            let mut value = id;
            let node = loop {
                match pool.alloc(value) {
                    Ok(node) => break node,
                    Err(back) => {
                        value = back;
                        thread::yield_now();
                    }
                }
            };
            returners[(id % 4) as usize].send(node).unwrap();
        }
        drop(returners);
        let mut ids: Vec<u64> = seen.into_iter().flatten().collect();
        ids.sort_unstable();
        assert_eq!(ids, (0..total).collect::<Vec<_>>(), "a value was lost or seen twice");
        assert_eq!(pool.allocated(), 64);
    });
}

// ==== Boxes without a pool, and foreign boxes ====

#[test]
fn a_heap_box_needs_no_pool() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut node = GkPoolBox::new(tracked(7, &drops));
    assert_eq!(node.id, 7);
    node.id = 8;
    assert_eq!(format!("{:?}", GkPoolBox::new(5u64)), "5");
    let raw = GkPoolBox::into_raw(node);
    // Safety: from `into_raw`, turned into a box once.
    let node = unsafe { GkPoolBox::from_raw(raw) };
    let value = GkPoolBox::into_inner(node);
    assert_eq!((value.id, drops.load(Ordering::Relaxed)), (8, 0));
    drop(value);
    drop(GkPoolBox::new(tracked(9, &drops)));
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn free_sends_a_foreign_box_to_its_own_pool() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut pool = GkTreiberPool::<Tracked>::with_config(config(4, 4, false)).unwrap();
    let mut other = bounded::<Tracked>(1);
    let foreign = other.alloc(tracked(1, &drops)).unwrap();
    pool.free(foreign);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    assert_eq!(pool.allocated(), 4, "the pool took a node it does not own");
    let again = other.alloc(tracked(2, &drops)).expect("the foreign node did not go back to its pool");
    // A heap box has no pool: `free` frees it.
    pool.free(GkPoolBox::new(tracked(3, &drops)));
    assert_eq!(drops.load(Ordering::Relaxed), 2);
    assert_eq!(pool.allocated(), 4);
    // The pool's own nodes were not disturbed: four come out without growing.
    let own: Vec<_> = (0..4).map(|id| pool.alloc(tracked(10 + id, &drops)).unwrap()).collect();
    assert_eq!(pool.allocated(), 4);
    drop((own, again));
    assert_eq!(drops.load(Ordering::Relaxed), 7);
}

// ==== Memory ====

#[test]
fn exhausted_memory_is_an_error_not_a_panic() {
    let memory = Counting::default();
    memory.empty.store(true, Ordering::Relaxed);
    let refused = GkTreiberPool::<u64, Counting>::with_memory(config(4, 4, false), memory.clone());
    assert_eq!(refused.err(), Some(GkTreiberChannelError::OUT_OF_MEMORY));
    assert_eq!(memory.blocks(), 0);
    memory.empty.store(false, Ordering::Relaxed);

    // Run out at each allocation creating takes: nothing may stay allocated.
    let created = (0..8).find_map(|grant| {
        memory.left.store(grant, Ordering::Relaxed);
        match GkTreiberPool::<u64, Counting>::with_memory(config(1, 1, false), memory.clone()) {
            Ok(pool) => Some(pool),
            Err(error) => {
                assert_eq!(error, GkTreiberChannelError::OUT_OF_MEMORY, "with {grant} allocations granted");
                assert_eq!(memory.blocks(), 0, "with {grant} allocations granted, a block was left");
                None
            }
        }
    });
    let mut pool = created.expect("the pool was never created");
    memory.left.store(usize::MAX, Ordering::Relaxed);
    let first = pool.alloc(1).unwrap();
    memory.empty.store(true, Ordering::Relaxed);
    assert_eq!(pool.alloc(2).unwrap_err(), 2, "growth failed, so the value comes back");
    assert_eq!(pool.allocated(), 1);
    memory.empty.store(false, Ordering::Relaxed);
    let second = pool.alloc(3).unwrap();
    assert_eq!(pool.allocated(), 2);
    drop((first, second, pool));
    assert_eq!(memory.blocks(), 0);
}

#[test]
fn region_memory_is_given_back() {
    let mut buffer = vec![0u64; 16 * 1024];
    let base = NonNull::new(buffer.as_mut_ptr().cast::<u8>()).unwrap();
    // Safety: the buffer outlives the pools and nothing else uses it.
    let region = unsafe { GkRegionMemory::new(base, buffer.len() * 8) }.unwrap();
    for pool_first in [true, false] {
        let mut pool = GkTreiberPool::<u64, GkRegionMemory>::with_memory(config(8, 8, false), region).unwrap();
        let boxes: Vec<_> = (0..12).map(|id| pool.alloc(id).unwrap()).collect();
        assert_eq!(pool.allocated(), 16);
        assert!(region.in_use() > 0);
        if pool_first {
            drop(pool);
            drop(boxes);
        } else {
            drop(boxes);
            drop(pool);
        }
        assert_eq!(region.in_use(), 0, "pool dropped first: {pool_first}");
    }
}

// ==== Panics ====

/// A value whose `Drop` panics while `armed`.
#[derive(Debug)]
struct Bomb {
    armed: bool,
}

impl Drop for Bomb {
    fn drop(&mut self) {
        if self.armed {
            panic!("the value's drop panicked");
        }
    }
}

#[test]
fn a_panicking_drop_still_sends_the_node_home() {
    let mut pool = bounded::<Bomb>(1);
    let node = pool.alloc(Bomb { armed: true }).unwrap();
    let place = address(&node);
    assert!(catch_unwind(AssertUnwindSafe(|| drop(node))).is_err());
    let node = pool.alloc(Bomb { armed: true }).expect("the dropped box did not come home");
    assert_eq!(address(&node), place);
    assert!(catch_unwind(AssertUnwindSafe(|| pool.free(node))).is_err());
    let node = pool.alloc(Bomb { armed: false }).expect("the freed box did not come home");
    assert_eq!(address(&node), place);
}

// ==== Layout ====

#[repr(align(64))]
#[derive(Debug, PartialEq)]
struct Wide(u64);

#[test]
fn over_aligned_and_zero_sized_values() {
    let mut pool = GkTreiberPool::<Wide>::with_config(config(3, 3, false)).unwrap();
    let mut boxes: Vec<_> = (0..10).map(|id| pool.alloc(Wide(id)).unwrap()).collect();
    boxes.push(GkPoolBox::new(Wide(10)));
    for (id, node) in boxes.into_iter().enumerate() {
        assert_eq!(address(&node) % 64, 0, "box {id} is misaligned");
        let raw = GkPoolBox::into_raw(node);
        // Safety: from `into_raw`, turned into a box once.
        let node = unsafe { GkPoolBox::from_raw(raw) };
        assert_eq!(*node, Wide(id as u64));
    }

    let mut pool = GkTreiberPool::<()>::with_config(config(3, 3, false)).unwrap();
    let mut boxes: Vec<_> = (0..10).map(|_| pool.alloc(()).unwrap()).collect();
    boxes.push(GkPoolBox::new(()));
    let places: HashSet<usize> = boxes.iter().map(address).collect();
    assert_eq!(places.len(), 11, "zero-sized values share a node");
    for node in boxes {
        let raw = GkPoolBox::into_raw(node);
        // Safety: from `into_raw`, turned into a box once.
        GkPoolBox::into_inner(unsafe { GkPoolBox::from_raw(raw) });
    }
    assert_eq!(pool.allocated(), 12);
}

#[test]
fn invalid_config() {
    let config = GkTreiberPoolConfig::DEFAULT;
    assert_eq!((config.slab_nodes, config.grow_nodes, config.bounded), (GK_POOL_SLAB_NODES, GK_POOL_GROW_NODES, false));
    assert_eq!(GkTreiberPoolConfig::default(), config);
    let invalid = GkTreiberChannelError::INVALID_CONFIG;
    let no_slab = config.with_bounded(true).with_slab_nodes(0);
    assert_eq!(no_slab.validate(), Err(invalid), "bounded with no slab");
    assert_eq!(GkTreiberPool::<u64>::with_config(no_slab).err(), Some(invalid));
    let no_growth = config.with_grow_nodes(0);
    assert_eq!(no_growth.validate(), Err(invalid), "unbounded with no growth");
    assert_eq!(GkTreiberPool::<u64>::with_config(no_growth).err(), Some(invalid));
    // The field the mode does not use may be 0.
    assert_eq!(config.with_bounded(true).with_grow_nodes(0).validate(), Ok(()));
    assert_eq!(config.with_slab_nodes(0).validate(), Ok(()));
    let pool = GkTreiberPool::<u64>::with_config(config.with_slab_nodes(0)).unwrap();
    assert_eq!((pool.allocated(), pool.config()), (0, config.with_slab_nodes(0)));
}

// ==== The job queue ====

/// A job of `GkTreiberMpmc` whose node comes from a pool.
struct PooledJob {
    next: AtomicPtr<PooledJob>,
    id: u64,
    drops: Arc<AtomicUsize>,
}

impl Drop for PooledJob {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::Relaxed);
    }
}

impl TreiberNode for PooledJob {
    type Value = u64;

    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    fn value(&self) -> &u64 {
        &self.id
    }

    unsafe fn drop_node(ptr: *mut Self) {
        // Safety: every job in the queue came from `GkPoolBox::into_raw`, and the queue hands each back once.
        drop(unsafe { GkPoolBox::from_raw(NonNull::new_unchecked(ptr)) });
    }
}

#[test]
fn pooled_jobs_run_through_the_job_queue() {
    let _turn = one_long_test_at_a_time();
    within(50, || {
        // Under Miri, above the pool's 256 so a producer can run out, and no more: Miri fails a weak compare-and-swap
        // by chance (80% by default), and each failure costs a give-back a backoff, so 500 a producer overran the time
        // limit (measured: 25 to 36 ms of Miri's clock per job).
        let per_producer = load(50_000, 300);
        let memory = Counting::default();
        let queue = GkTreiberMpmc::<PooledJob>::with_config(GkTreiberMpmcConfig::DEFAULT.with_max_lanes(2)).unwrap();
        let drops = Arc::new(AtomicUsize::new(0));
        let ran = Arc::new((0..2 * per_producer).map(|_| AtomicU64::new(0)).collect::<Vec<_>>());
        let producing = Arc::new(AtomicUsize::new(2));

        let producers: Vec<_> = (0..2u64)
            .map(|producer| {
                let (queue, drops, producing, memory) = (queue.clone(), drops.clone(), producing.clone(), memory.clone());
                thread::spawn(move || {
                    let mut pool = GkTreiberPool::<PooledJob, Counting>::with_memory(config(256, 1, true), memory).unwrap();
                    let mut lane = queue.lane().unwrap();
                    for seq in 0..per_producer {
                        let mut job = PooledJob { next: AtomicPtr::default(), id: producer * per_producer + seq, drops: drops.clone() };
                        let node = loop {
                            match pool.alloc(job) {
                                Ok(node) => break node,
                                // The pool is empty: wait for a worker to drop a box.
                                Err(back) => {
                                    job = back;
                                    thread::yield_now();
                                }
                            }
                        };
                        // Safety: a node fresh from the pool, in no other queue; not touched again here.
                        unsafe { lane.push(GkPoolBox::into_raw(node)) };
                    }
                    assert_eq!(pool.allocated(), 256, "the pool grew");
                    producing.fetch_sub(1, Ordering::Release);
                    (pool, lane)
                })
            })
            .collect();
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let (queue, ran, producing) = (queue.clone(), ran.clone(), producing.clone());
                thread::spawn(move || {
                    loop {
                        let done = producing.load(Ordering::Acquire) == 0;
                        match queue.try_reap() {
                            Some(chain) => {
                                for job in chain {
                                    // Safety: from `GkPoolBox::into_raw` on a producer, handed out once by the queue.
                                    let job = unsafe { GkPoolBox::from_raw(job) };
                                    ran[job.id as usize].fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            None if done && !queue.has_work() && queue.shared_chains() == 0 => return,
                            None => thread::yield_now(),
                        }
                    }
                })
            })
            .collect();
        let ends: Vec<_> = producers.into_iter().map(|producer| producer.join().unwrap()).collect();
        for worker in workers {
            worker.join().unwrap();
        }
        assert!(ran.iter().all(|runs| runs.load(Ordering::Relaxed) == 1), "a job ran twice or never");
        assert_eq!(drops.load(Ordering::Relaxed) as u64, 2 * per_producer);

        // Jobs pushed and never run are freed with the queue, and their nodes go home.
        let before = drops.load(Ordering::Relaxed);
        let mut ends = ends;
        let (pool, lane) = &mut ends[0];
        for id in 0..10 {
            let node = pool.alloc(PooledJob { next: AtomicPtr::default(), id, drops: drops.clone() }).ok().unwrap();
            // Safety: a node fresh from the pool, in no other queue.
            unsafe { lane.push(GkPoolBox::into_raw(node)) };
        }
        let mut pools = Vec::new();
        for (pool, lane) in ends {
            drop(lane);
            pools.push(pool);
        }
        drop(queue);
        assert_eq!(drops.load(Ordering::Relaxed) - before, 10, "unrun jobs were not dropped with the queue");
        assert!(pools.iter().all(|pool| pool.allocated() == 256), "a pool grew");
        // A pool frees its memory when it is dropped only if every node is home.
        drop(pools);
        assert_eq!(memory.blocks(), 0, "a node of an unrun job did not come home");
    });
}
