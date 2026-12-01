//! Wakers whose layout is unusual: zero-sized (the channel must not ask its memory for zero bytes) and over-aligned.
//! Small enough for Miri; the zero-sized cases matter most in a release build, where no debug assertion stops the
//! request before it reaches the allocator.

use adaptif_gatotkaca_utils::{
    GkChannelMemory, GkHeapMemory, GkRegionMemory, GkTreiberChannel, GkTreiberChannelConfig, GkTreiberChannelError, GkWaker,
};

use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

// ==== Helpers ====

/// Heap memory that holds the channel to its contract ("the channel never asks for zero bytes") and counts the blocks
/// that are out.
#[derive(Clone, Default)]
struct Strict {
    blocks: Arc<AtomicIsize>,
    /// Refuse every request, to reach the out-of-memory path.
    empty: Arc<AtomicBool>,
}

// Safety: the heap memory does the allocating.
unsafe impl GkChannelMemory for Strict {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        assert!(layout.size() > 0, "the channel asked its memory for zero bytes");
        if self.empty.load(Ordering::Relaxed) {
            return None;
        }
        self.blocks.fetch_add(1, Ordering::Relaxed);
        GkHeapMemory.allocate(layout)
    }

    unsafe fn deallocate(&self, block: NonNull<u8>, layout: Layout) {
        assert!(layout.size() > 0, "the channel gave its memory zero bytes back");
        self.blocks.fetch_sub(1, Ordering::Relaxed);
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(block, layout) }
    }
}

fn small() -> GkTreiberChannelConfig {
    GkTreiberChannelConfig::DEFAULT.with_slab_nodes(4).with_grow_nodes(4).with_spin_polls(0)
}

// ==== Zero-sized wakers ====

/// A zero-sized waker, legal by every bound of `GkWaker`: its receiver never really sleeps. Counts its drops.
struct Spin;

static SPIN_DROPS: AtomicUsize = AtomicUsize::new(0);

impl GkWaker for Spin {
    fn prepare(&mut self) {}

    fn park(&self, _: Option<Duration>) {
        thread::yield_now();
    }

    fn unpark(&self) {}
}

impl Drop for Spin {
    fn drop(&mut self) {
        SPIN_DROPS.fetch_add(1, Ordering::Relaxed);
    }
}

/// The only test that makes a `Spin`, so the drop count is its own.
#[test]
fn a_zero_sized_waker_takes_no_memory_and_is_dropped_once() {
    let memory = Strict::default();
    let channel = GkTreiberChannel::<String, Spin, Strict>::with_memory(small(), memory.clone()).unwrap();
    let mut receiver = channel.receiver_with_waker(Spin).unwrap();
    let mut sender = channel.sender().unwrap();

    // Parks (through the waker) and times out, then is woken by a send.
    assert_eq!(receiver.recv_timeout(Duration::from_millis(1)).unwrap_err(), GkTreiberChannelError::TIMEOUT);
    sender.send("one".to_string()).unwrap();
    assert_eq!(receiver.recv().unwrap(), "one");
    assert_eq!(SPIN_DROPS.load(Ordering::Relaxed), 0, "the waker lives as long as the channel");

    drop((sender, receiver, channel));
    assert_eq!(SPIN_DROPS.load(Ordering::Relaxed), 1, "the waker is dropped exactly once");
    assert_eq!(memory.blocks.load(Ordering::Relaxed), 0, "every block went back");

    // No room for the receiver's task cell: the waker is dropped by the failed call, and the receiver can be taken
    // again.
    let channel = GkTreiberChannel::<String, Spin, Strict>::with_memory(small(), memory.clone()).unwrap();
    memory.empty.store(true, Ordering::Relaxed);
    assert_eq!(channel.receiver_with_waker(Spin).err(), Some(GkTreiberChannelError::OUT_OF_MEMORY));
    assert_eq!(SPIN_DROPS.load(Ordering::Relaxed), 2);
    memory.empty.store(false, Ordering::Relaxed);
    let receiver = channel.receiver_with_waker(Spin).unwrap();
    drop((receiver, channel));
    assert_eq!(SPIN_DROPS.load(Ordering::Relaxed), 3);
    assert_eq!(memory.blocks.load(Ordering::Relaxed), 0, "every block went back");
}

/// A zero-sized waker made by `Default`, on the heap: what `receiver()` does.
#[derive(Default)]
struct Quiet;

impl GkWaker for Quiet {
    fn prepare(&mut self) {}

    fn park(&self, _: Option<Duration>) {
        thread::yield_now();
    }

    fn unpark(&self) {}
}

#[test]
fn a_zero_sized_default_waker_works_on_the_heap() {
    let channel = GkTreiberChannel::<u64, Quiet>::with_config(small()).unwrap();
    let mut receiver = channel.receiver().unwrap();
    let mut sender = channel.sender().unwrap();
    let producer = thread::spawn(move || (0..8).for_each(|value| sender.send(value).unwrap()));
    let received: Vec<u64> = (0..8).map(|_| receiver.recv().unwrap()).collect();
    producer.join().unwrap();
    assert_eq!(received, (0..8).collect::<Vec<_>>());
    assert_eq!(receiver.recv().unwrap_err(), GkTreiberChannelError::DISCONNECTED);
}

/// Zero-sized and aligned to a page: no memory, and still an aligned address.
#[repr(align(4096))]
#[derive(Default)]
struct WideQuiet;

impl GkWaker for WideQuiet {
    fn prepare(&mut self) {
        assert_eq!(ptr_of(self) % 4096, 0);
    }

    fn park(&self, _: Option<Duration>) {
        assert_eq!(ptr_of(self) % 4096, 0);
        thread::yield_now();
    }

    fn unpark(&self) {
        assert_eq!(ptr_of(self) % 4096, 0);
    }
}

#[test]
fn a_zero_sized_over_aligned_waker_gets_an_aligned_address() {
    let channel = GkTreiberChannel::<u64, WideQuiet, Strict>::with_memory(small(), Strict::default()).unwrap();
    let mut receiver = channel.receiver().unwrap();
    let mut sender = channel.sender().unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_millis(1)).unwrap_err(), GkTreiberChannelError::TIMEOUT);
    sender.send(1).unwrap();
    assert_eq!(receiver.recv().unwrap(), 1);
}

// ==== Over-aligned wakers ====

/// A waker aligned to a page, which checks its own address wherever the channel uses it.
#[repr(align(4096))]
struct Wide(u8);

impl GkWaker for Wide {
    fn prepare(&mut self) {
        assert_eq!(ptr_of(self) % 4096, 0);
    }

    fn park(&self, _: Option<Duration>) {
        assert_eq!(ptr_of(self) % 4096, 0);
    }

    fn unpark(&self) {
        assert_eq!(ptr_of(self) % 4096, 0);
        assert_eq!(self.0, 1);
    }
}

fn ptr_of<X>(value: &X) -> usize {
    std::ptr::from_ref(value).addr()
}

fn round_trip<M: GkChannelMemory>(channel: &GkTreiberChannel<u64, Wide, M>) {
    let mut receiver = channel.receiver_with_waker(Wide(1)).unwrap();
    let mut sender = channel.sender().unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_millis(1)).unwrap_err(), GkTreiberChannelError::TIMEOUT);
    sender.send(1).unwrap();
    assert_eq!(receiver.recv().unwrap(), 1);
}

#[test]
fn an_over_aligned_waker_is_placed_at_its_alignment_on_the_heap() {
    round_trip(&GkTreiberChannel::<u64, Wide>::with_config(small()).unwrap());
}

#[test]
fn an_over_aligned_waker_is_placed_at_its_alignment_in_a_region() {
    let mut buffer = vec![0u64; 4 * 1024];
    let base = NonNull::new(buffer.as_mut_ptr().cast::<u8>()).unwrap();
    // Safety: the buffer outlives the region's users below, and nothing else uses it.
    let region = unsafe { GkRegionMemory::new(base, buffer.len() * 8) }.unwrap();
    // Twice: the second channel gets the memory the first gave back.
    for _ in 0..2 {
        round_trip(&GkTreiberChannel::<u64, Wide, _>::with_memory(small(), region).unwrap());
    }
    assert_eq!(region.in_use(), 0);
}
