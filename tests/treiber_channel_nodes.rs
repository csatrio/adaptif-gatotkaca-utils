//! A sender's own nodes: a node is first written when it is first used, and fresh nodes are counted with the nodes at
//! home when the sender is dropped. Small enough for Miri, where a node of a freed chunk used again is a use after free
//! and a miscount is a leak.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::{
    GkChannelMemory, GkHeapMemory, GkRegionMemory, GkThreadWaker, GkTreiberChannel, GkTreiberChannelConfig, treiber_channel::GkTrySendError,
};

use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

// ==== Helpers ====

/// Runs `f` on a thread. Fails the test if it takes longer than `seconds` (at most [`LIMIT`]), and passes on its panic,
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

/// What a fresh block holds before the channel writes to it.
const POISON: u8 = 0xA5;

/// Size of a `u64` job node: a link and the payload.
const NODE: usize = 16;

/// A block handed out and not given back yet.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Block {
    ptr: NonNull<u8>,
    size: usize,
}

// Safety: only an address and a length; the tests read the block on the thread that owns the channel.
unsafe impl Send for Block {}

/// Heap memory that fills every block it hands out with [`POISON`] and remembers the blocks that are out, so a test can
/// see which bytes the channel wrote.
#[derive(Clone, Default)]
struct Poisoned {
    blocks: Arc<Mutex<Vec<Block>>>,
}

// Safety: the heap memory does the allocating; the fill writes inside the fresh block.
unsafe impl GkChannelMemory for Poisoned {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let ptr = GkHeapMemory.allocate(layout)?;
        // Safety: fresh memory for `layout.size()` bytes.
        unsafe { ptr.as_ptr().write_bytes(POISON, layout.size()) };
        self.blocks.lock().unwrap().push(Block { ptr, size: layout.size() });
        Some(ptr)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.blocks.lock().unwrap().retain(|block| block.ptr != ptr);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(ptr, layout) }
    }
}

impl Poisoned {
    /// The blocks that are out now.
    fn blocks(&self) -> Vec<Block> {
        self.blocks.lock().unwrap().clone()
    }

    /// The one block of `size` bytes that is out.
    fn only_block_of(&self, size: usize) -> Block {
        let found: Vec<Block> = self.blocks().into_iter().filter(|block| block.size == size).collect();
        assert_eq!(found.len(), 1, "expected one block of {size} bytes");
        found[0]
    }
}

/// The bytes of a block that is still out. Read on the thread that owns the channel, while no other thread uses it.
fn bytes(block: Block) -> Vec<u8> {
    bytes_in(block, 0..block.size)
}

/// The bytes in `range` of a block that is still out, read as [`bytes`] reads them. Every byte in `range` must be
/// initialised: the payload of a node the channel wrote whole (`MaybeUninit::uninit()`) is not, and is not read.
fn bytes_in(block: Block, range: std::ops::Range<usize>) -> Vec<u8> {
    assert!(range.end <= block.size, "range {range:?} past the block of {} bytes", block.size);
    // Safety: the block is out and `range` lies inside it; the caller reads only bytes the fill or the channel
    // initialised, and the channel's threads are not running.
    range.map(|i| unsafe { block.ptr.as_ptr().add(i).read() }).collect()
}

/// The offsets in `range` whose byte is no longer the poison.
fn written(bytes: &[u8], range: std::ops::Range<usize>) -> Vec<usize> {
    range.filter(|&i| bytes[i] != POISON).collect()
}

/// Fails with `what` if a byte in `range` is no longer the poison.
#[track_caller]
fn assert_untouched(bytes: &[u8], range: std::ops::Range<usize>, what: &str) {
    let written = written(bytes, range);
    assert!(written.is_empty(), "{what}: {} bytes written, the first at offset {}", written.len(), written[0]);
}

fn config(slab: usize, grow: usize) -> GkTreiberChannelConfig {
    GkTreiberChannelConfig::DEFAULT.with_slab_nodes(slab).with_grow_nodes(grow).with_spin_polls(0)
}

/// A region over a buffer the caller keeps alive for longer than every channel in it.
fn region(buffer: &mut [u64]) -> GkRegionMemory {
    let base = NonNull::new(buffer.as_mut_ptr().cast::<u8>()).unwrap();
    // Safety: the caller keeps the buffer alive for longer than every channel in the region, and nothing else uses it.
    unsafe { GkRegionMemory::new(base, buffer.len() * 8) }.unwrap()
}

// ==== First touch ====

#[test]
fn a_new_sender_leaves_its_slab_untouched() {
    within(10, || {
        let memory = Poisoned::default();
        let channel = GkTreiberChannel::<u64, GkThreadWaker, _>::with_memory(config(64, 64), memory.clone()).unwrap();
        let receiver = channel.receiver().unwrap();
        let sender = channel.sender().unwrap();
        let slab = bytes(memory.only_block_of(64 * NODE));
        assert_untouched(&slab, 0..slab.len(), "creating the sender wrote to its slab");
        drop((sender, receiver, channel));
    });
}

#[test]
fn a_send_touches_only_the_node_it_uses() {
    within(10, || {
        let memory = Poisoned::default();
        let channel = GkTreiberChannel::<u64, GkThreadWaker, _>::with_memory(config(64, 64), memory.clone()).unwrap();
        let receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        for i in 0..3 {
            sender.try_send(i).unwrap();
        }
        let slab = bytes(memory.only_block_of(64 * NODE));
        assert_untouched(&slab, 3 * NODE..slab.len(), "three sends wrote past the third node");
        drop((sender, receiver, channel));
    });
}

#[test]
fn a_grown_chunk_is_written_when_it_grows() {
    within(10, || {
        const GROW: usize = 8;
        let memory = Poisoned::default();
        let channel = GkTreiberChannel::<u64, GkThreadWaker, _>::with_memory(config(2, GROW), memory.clone()).unwrap();
        let receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        sender.try_send(u64::MAX).unwrap();
        sender.try_send(u64::MAX).unwrap();
        let before = memory.blocks();
        // BRANCH: the slab is used up, so this send grows by one chunk
        sender.try_send(u64::MAX).unwrap();
        let grown: Vec<Block> = memory.blocks().into_iter().filter(|block| !before.contains(block)).collect();
        assert_eq!(grown.len(), 1, "the third send grows by one block");
        let chunk = grown[0];
        // The chunk is its header, then `GROW` nodes.
        let header = chunk.size - GROW * NODE;
        let head = bytes_in(chunk, 0..header);
        assert!(!written(&head, 0..header).is_empty(), "the chunk's header was not written");
        // Only the links are read: the payloads of a chunk written whole are uninitialised. The node's field order is
        // not fixed, so the link is the half of node 0 that is not its payload (`u64::MAX`, which no pointer is).
        let first = bytes_in(chunk, header..header + NODE);
        let payload_first = first[..8].iter().all(|&b| b == 0xFF);
        assert_ne!(payload_first, first[8..].iter().all(|&b| b == 0xFF), "node 0 holds the payload in exactly one half");
        let link = if payload_first { 8 } else { 0 };
        for i in 0..GROW {
            let at = header + i * NODE + link;
            let link_bytes = bytes_in(chunk, at..at + 8);
            assert!(!written(&link_bytes, 0..8).is_empty(), "node {i} of the chunk was not written when it grew");
        }
        drop((sender, receiver, channel));
    });
}

// ==== Shrink ====

#[test]
fn shrink_frees_a_chunk_whose_other_nodes_were_never_used() {
    within(10, || {
        let channel = GkTreiberChannel::<u64>::with_config(config(2, 4)).unwrap();
        let mut receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        for i in 0..3 {
            sender.try_send(i).unwrap();
        }
        for i in 0..3 {
            assert_eq!(receiver.recv().unwrap(), i);
        }
        // One chunk node came home and three were never used: the whole chunk is at home.
        assert_eq!(sender.shrink(), 4);
        assert_eq!(sender.allocated(), 2);
        for i in 0..3 {
            sender.try_send(i).unwrap();
        }
        assert_eq!(sender.allocated(), 6);
        for i in 0..3 {
            assert_eq!(receiver.recv().unwrap(), i);
        }
    });
}

#[test]
fn shrink_keeps_a_chunk_with_a_node_away() {
    within(10, || {
        let channel = GkTreiberChannel::<u64>::with_config(config(1, 4)).unwrap();
        let mut receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        sender.try_send(0).unwrap();
        sender.try_send(1).unwrap();
        // BRANCH: one chunk node is away, so its three unused neighbours do not make the chunk free
        assert_eq!(sender.shrink(), 0);
        assert_eq!(sender.allocated(), 5);
        assert_eq!(receiver.recv().unwrap(), 0);
        assert_eq!(receiver.recv().unwrap(), 1);
        assert_eq!(sender.shrink(), 4);
        assert_eq!(sender.allocated(), 1);
    });
}

#[test]
fn a_send_after_shrink_does_not_use_the_freed_chunk() {
    within(10, || {
        let channel = GkTreiberChannel::<u64>::with_config(config(1, 4)).unwrap();
        let mut receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        sender.try_send(0).unwrap();
        sender.try_send(1).unwrap();
        assert_eq!(receiver.recv().unwrap(), 0);
        assert_eq!(receiver.recv().unwrap(), 1);
        // The chunk is freed with three nodes never used: they must not be handed out afterwards.
        assert_eq!(sender.shrink(), 4);
        for i in 0..5 {
            sender.try_send(i).unwrap();
        }
        for i in 0..5 {
            assert_eq!(receiver.recv().unwrap(), i);
        }
        assert_eq!(sender.allocated(), 5);
    });
}

// ==== Dropping the sender ====

/// Sends `sent` values on a fresh sender (slab 4, grow 4), receives `received_before` of them, drops the sender,
/// receives the rest, drops everything and checks that the region is empty again.
fn gives_back(case: &str, sent: u64, received_before: u64) {
    let mut buffer = vec![0u64; 16 * 1024];
    let memory = region(&mut buffer);
    let channel = GkTreiberChannel::<u64, GkThreadWaker, _>::with_memory(config(4, 4), memory).unwrap();
    let mut receiver = channel.receiver().unwrap();
    let mut sender = channel.sender().unwrap();
    for i in 0..sent {
        sender.try_send(i).unwrap();
    }
    for i in 0..received_before {
        assert_eq!(receiver.recv().unwrap(), i, "{case}");
    }
    drop(sender);
    for i in received_before..sent {
        assert_eq!(receiver.recv().unwrap(), i, "{case}");
    }
    assert!(receiver.try_recv().is_none(), "{case}");
    drop((receiver, channel));
    assert_eq!(memory.in_use(), 0, "{case}: the thread channel was not given back");
}

#[test]
fn a_sender_with_fresh_nodes_gives_its_memory_back() {
    within(10, || {
        gives_back("never sent", 0, 0);
        gives_back("1 of 4 slab nodes used", 1, 1);
        gives_back("slab used and 2 of 4 chunk nodes used", 6, 6);
        gives_back("the same with 3 values in the channel when the sender is dropped", 6, 3);
    });
}

// ==== Bound and order ====

#[test]
fn a_bounded_sender_is_full_after_its_slab() {
    within(10, || {
        // A batch of one sends each received node home at once.
        let config = GkTreiberChannelConfig::DEFAULT.with_bounded(true).with_slab_nodes(4).with_return_batch(1).with_spin_polls(0);
        let channel = GkTreiberChannel::<u64>::with_config(config).unwrap();
        let mut receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        for i in 0..4 {
            sender.try_send(i).unwrap();
        }
        // BRANCH: every node is away and no fresh one is left
        assert!(matches!(sender.try_send(4), Err(GkTrySendError::Full(4))), "the fifth send got a node past the slab");
        assert_eq!(sender.allocated(), 4);
        assert_eq!(receiver.recv().unwrap(), 0);
        sender.try_send(4).unwrap();
        for i in 1..5 {
            assert_eq!(receiver.recv().unwrap(), i);
        }
    });
}

#[test]
fn fifo_across_fresh_and_returned_nodes() {
    within(30, || {
        const TOTAL: u64 = load(10_000, 200);
        let channel = GkTreiberChannel::<u64>::with_config(config(8, 8)).unwrap();
        let mut receiver = channel.receiver().unwrap();
        let mut sender = channel.sender().unwrap();
        let producer = thread::spawn(move || {
            for i in 0..TOTAL {
                sender.send(i).unwrap();
            }
        });
        for i in 0..TOTAL {
            assert_eq!(receiver.recv().unwrap(), i);
        }
        producer.join().unwrap();
        assert!(receiver.try_recv().is_none());
    });
}
