//! A forced interleaving that needs a pause inside the registry's push, which no public hook gives.

use super::GkThreadChannel;
use crate::{GkChannelMemory, GkHeapMemory, GkThreadWaker, GkTreiberChannel, GkTreiberChannelConfig};

use std::{
    alloc::Layout,
    cell::RefCell,
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, Sender},
    },
    thread,
};

thread_local! {
    /// Set by a test on the one thread it wants to stop: it reports on the first channel and waits for the second.
    static PAUSE: RefCell<Option<(Sender<()>, Receiver<()>)>> = const { RefCell::new(None) };
}

/// Called by `GkShared::register` between writing its link and its compare-and-swap.
pub(super) fn before_registry_claim() {
    if let Some((reached, resume)) = PAUSE.with(|pause| pause.borrow_mut().take()) {
        reached.send(()).unwrap();
        resume.recv().unwrap();
    }
}

/// Heap memory that remembers the address of the last thread channel it handed out.
#[derive(Clone, Default)]
struct LastChannel(Arc<Mutex<usize>>);

// Safety: the heap memory does the allocating.
unsafe impl GkChannelMemory for LastChannel {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let block = GkHeapMemory.allocate(layout)?;
        if layout == Layout::new::<GkThreadChannel<u64, LastChannel>>() {
            *self.0.lock().unwrap() = block.as_ptr().addr();
        }
        Some(block)
    }

    unsafe fn deallocate(&self, block: NonNull<u8>, layout: Layout) {
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(block, layout) }
    }
}

impl LastChannel {
    fn address(&self) -> usize {
        *self.0.lock().unwrap()
    }
}

/// A registration writes the registry's head into its link and stops. That head's channel is retired and freed, and a new
/// one is allocated at the same address and registered. The first compare-and-swap then succeeds, with a link whose
/// pointer was made from the freed allocation, and the receiver must still be able to follow it.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_registration_over_a_head_at_a_reused_address_leaves_a_usable_link() {
    let memory = LastChannel::default();
    let config = GkTreiberChannelConfig::DEFAULT.with_slab_nodes(1).with_grow_nodes(1).with_spin_polls(0);
    let channel = GkTreiberChannel::<u64, GkThreadWaker, LastChannel>::with_memory(config, memory.clone()).unwrap();
    let mut receiver = channel.receiver().unwrap();
    let first = channel.sender().unwrap();
    let first_address = memory.address();

    let (reached_sender, reached) = mpsc::channel();
    let (resume, resume_receiver) = mpsc::channel();
    let other = channel.clone();
    let stopped = thread::spawn(move || {
        PAUSE.with(|pause| *pause.borrow_mut() = Some((reached_sender, resume_receiver)));
        other.sender().unwrap()
    });
    reached.recv().unwrap();

    assert_eq!(receiver.try_recv(), None); // takes the first channel from the registry
    drop(first);
    assert_eq!(receiver.try_recv(), None); // retires and frees it
    // New senders until one is at the same address; it is then the registry's head.
    let mut others = Vec::new();
    while memory.address() != first_address || others.is_empty() {
        assert!(others.len() < 64, "the address was never reused, so this run shows nothing");
        others.push(channel.sender().unwrap());
    }

    resume.send(()).unwrap();
    let mut stopped = stopped.join().unwrap();
    // The receiver walks the link, and reaches every sender through it.
    stopped.send(1).unwrap();
    others.last_mut().unwrap().send(2).unwrap();
    let mut values = [receiver.try_recv().unwrap(), receiver.try_recv().unwrap()];
    values.sort_unstable();
    assert_eq!(values, [1, 2]);
    drop((stopped, others, receiver, channel));
}
