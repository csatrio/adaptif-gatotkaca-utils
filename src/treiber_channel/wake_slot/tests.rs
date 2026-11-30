//! A forced interleaving that needs a pause inside [`GkWakeSlot::wake`], which no public hook gives.

use crate::{
    GkAsyncWaker, GkChannelMemory, GkHeapMemory, GkReceiver, GkTreiberChannel, GkTreiberChannelConfig, GkWaker,
    treiber_channel::wake_slot::GkTaskCell,
};

use std::{
    alloc::Layout,
    cell::RefCell,
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, Sender},
    },
    task::{Context, Poll, Waker},
    thread,
    time::Duration,
};

thread_local! {
    /// Set by a test on the one thread it wants to stop: it reports on the first channel and waits for the second.
    static PAUSE: RefCell<Option<(Sender<()>, Receiver<()>)>> = const { RefCell::new(None) };
}

/// Called by [`GkWakeSlot::wake`] between its load of a published cell and its claim.
pub(super) fn before_cell_claim() {
    if let Some((reached, resume)) = PAUSE.with(|pause| pause.borrow_mut().take()) {
        reached.send(()).unwrap();
        resume.recv().unwrap();
    }
}

/// Heap memory that remembers the address of the last task cell it handed out.
#[derive(Clone, Default)]
struct LastCell(Arc<Mutex<usize>>);

// Safety: the heap memory does the allocating.
unsafe impl GkChannelMemory for LastCell {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let block = GkHeapMemory.allocate(layout)?;
        if layout == Layout::new::<GkTaskCell>() {
            *self.0.lock().unwrap() = block.as_ptr().addr();
        }
        Some(block)
    }

    unsafe fn deallocate(&self, block: NonNull<u8>, layout: Layout) {
        // Safety: forwarded from this function's contract.
        unsafe { GkHeapMemory.deallocate(block, layout) }
    }
}

impl LastCell {
    fn address(&self) -> usize {
        *self.0.lock().unwrap()
    }
}

/// A hook whose `unpark` stays until it is released, so that the receiver has to publish task cells.
struct Held {
    entered: Mutex<Sender<()>>,
    release: Mutex<Receiver<()>>,
}

impl GkWaker for Held {
    fn prepare(&mut self) {}

    fn park(&self, _: Option<Duration>) {}

    fn unpark(&self) {
        self.entered.lock().unwrap().send(()).unwrap();
        self.release.lock().unwrap().recv().unwrap();
    }
}

impl GkAsyncWaker for Held {
    fn register(&mut self, _: &Waker) {}
}

fn drain(receiver: &mut GkReceiver<u64, Held, LastCell>) -> Vec<u64> {
    let mut context = Context::from_waker(Waker::noop());
    let mut values = Vec::new();
    while let Poll::Ready(Ok(value)) = receiver.poll_recv(&mut context) {
        values.push(value);
    }
    values.sort_unstable();
    values
}

/// One try at the interleaving of [`a_claim_of_a_cell_at_a_reused_address_uses_the_claimed_pointer`]. False if the freed
/// cell's address was not handed out again, so that the try showed nothing.
fn claim_at_a_reused_address() -> bool {
    let memory = LastCell::default();
    let config = GkTreiberChannelConfig::DEFAULT.with_slab_nodes(5).with_grow_nodes(5).with_spin_polls(0).with_return_batch(1);
    let channel = GkTreiberChannel::<u64, Held, LastCell>::with_memory(config, memory.clone()).unwrap();
    let (entered_sender, entered) = mpsc::channel();
    let (release, release_receiver) = mpsc::channel();
    let hook = Held { entered: Mutex::new(entered_sender), release: Mutex::new(release_receiver) };
    let mut receiver = channel.receiver_with_waker(hook).unwrap();
    let first_cell = memory.address(); // the receiver's own cell

    // One sender claims the hook and stays inside `unpark`.
    let mut holder = channel.sender().unwrap();
    assert!(drain(&mut receiver).is_empty());
    let holder = thread::spawn(move || {
        holder.send(1).unwrap();
        holder
    });
    entered.recv().unwrap();

    let mut stopped = channel.sender().unwrap();
    let mut claimer = channel.sender().unwrap();
    assert_eq!(drain(&mut receiver), [1]); // publishes the first cell

    // `stopped` loads that cell from `sleeper` and stops before its claim.
    let (reached_sender, reached) = mpsc::channel();
    let (resume, resume_receiver) = mpsc::channel();
    let stopped = thread::spawn(move || {
        PAUSE.with(|pause| *pause.borrow_mut() = Some((reached_sender, resume_receiver)));
        stopped.send(10).unwrap();
        stopped
    });
    reached.recv().unwrap();

    // `claimer` takes the cell, and frees it when it is dropped.
    claimer.send(20).unwrap();
    drop(claimer);
    // New senders until one gets its cell at the same address. Another block of that size may have taken it for good.
    let mut others = Vec::new();
    let reuser = (0..32).find_map(|_| {
        let sender = channel.sender().unwrap();
        if memory.address() == first_cell {
            return Some(sender);
        }
        others.push(sender);
        None
    });
    let Some(mut reuser) = reuser else {
        // Let both held threads go, and end this attempt.
        resume.send(()).unwrap();
        let stopped = stopped.join().unwrap();
        release.send(()).unwrap();
        let holder = holder.join().unwrap();
        drop((stopped, others, holder, receiver, channel));
        return false;
    };
    assert_eq!(drain(&mut receiver), [10, 20]);
    reuser.send(30).unwrap(); // gives the receiver the new cell at the old address
    assert_eq!(drain(&mut receiver), [30]); // publishes it

    resume.send(()).unwrap(); // the claim of `stopped` succeeds
    let stopped = stopped.join().unwrap();
    release.send(()).unwrap();
    let holder = holder.join().unwrap();
    drop((stopped, reuser, others, holder, receiver, channel));
    true
}

/// A sender loads a published cell and stops. The cell is claimed by another sender, freed with it, allocated again at
/// the same address and published again. The first sender's claim then succeeds, and it must use the pointer the claim
/// returned, not the one it loaded.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_claim_of_a_cell_at_a_reused_address_uses_the_claimed_pointer() {
    // Which freed block an allocation gets is Miri's choice, so try again until it is the one that matters.
    assert!((0..32).any(|_| claim_at_a_reused_address()), "the address was never reused, so this run shows nothing");
}
