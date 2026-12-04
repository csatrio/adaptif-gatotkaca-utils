//! Forced interleavings in which a node is freed and another one allocated at its address while a thread stands between
//! loading that address and its compare-and-swap. The swap compares addresses, so it succeeds, and what the thread (or
//! the consumer after it) then follows must be a pointer to the new node, not to the freed one.
//!
//! No public hook stops a thread there, so the pushes and the slot claim call [`pause`] in test builds. The faults are
//! undefined behaviour without a wrong result, so only Miri sees them, and only when it hands freed addresses out again
//! and does not fail a weak compare-and-swap by chance: `just miri` runs these with the flags for that, and the module
//! exists only under Miri. Each test checks that the address was reused and that the stopped thread's first
//! compare-and-swap was the one that succeeded, so a run that shows nothing fails.
//!
//! The stack and parking pushes defend twice: the push makes its link from an address, and whatever follows the link
//! makes it again. Either alone passes the race tests, so the "stale link" tests below write the stale pointer by hand,
//! where only the second defence can help. That one is the defence the language's rules cover.
//!
//! A pointer that was made again from an address can reach any exposed node there, so Miri would not report its misuse.
//! Where a test needs Miri to tell the old job from the new one, the old pointer must be an original one: of the jobs of
//! a lane reap, only the one pushed last keeps it (the reversal makes the others again).

use crate::{
    GkParkingStack, GkPoolBox, GkTreiberMpmc, GkTreiberMpmcConfig, GkTreiberPool, GkTreiberPoolConfig, GkTreiberPtr,
    GkTreiberStackIterator, TreiberNode, TreiberQueue, TreiberStackIterator,
};

use std::{
    cell::RefCell,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicPtr, AtomicUsize, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

// ==== The pause ====

/// Where the code under test can be stopped: after a push wrote its link and before its compare-and-swap, or between
/// the slot's load and its claim.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Point {
    StackPush,
    ParkingPush,
    MpmcPush,
    MpmcGiveBack,
    MpmcSlotClaim,
    PoolGiveBack,
}

/// What a thread that is to be stopped has set for itself.
struct Stop {
    point: Point,
    /// How often this thread came to `point`: once, if its first compare-and-swap succeeded.
    visits: usize,
    /// Taken by the first visit, which reports on the first channel and waits for the second.
    channels: Option<(Sender<()>, Receiver<()>)>,
}

thread_local! {
    static STOP: RefCell<Option<Stop>> = const { RefCell::new(None) };
}

/// Called by the code under test at `point`. Does nothing on a thread that did not ask to be stopped there.
pub(crate) fn pause(point: Point) {
    let channels = STOP.with(|stop| {
        let mut stop = stop.borrow_mut();
        let stop = stop.as_mut().filter(|stop| stop.point == point)?;
        stop.visits += 1;
        stop.channels.take()
    });
    if let Some((reached, resume)) = channels {
        reached.send(()).unwrap();
        resume.recv().unwrap();
    }
}

/// A thread that stops at its first visit of a [`Point`].
struct Stopped<R> {
    reached: Receiver<()>,
    resume: Sender<()>,
    thread: JoinHandle<(R, usize)>,
}

impl<R: Send + 'static> Stopped<R> {
    /// Runs `f` on a new thread, which stops at `point`.
    fn spawn(point: Point, f: impl FnOnce() -> R + Send + 'static) -> Self {
        let (reached_sender, reached) = mpsc::channel();
        let (resume, resume_receiver) = mpsc::channel();
        let thread = thread::spawn(move || {
            STOP.with(|stop| *stop.borrow_mut() = Some(Stop { point, visits: 0, channels: Some((reached_sender, resume_receiver)) }));
            let result = f();
            (result, STOP.with(|stop| stop.borrow().as_ref().unwrap().visits))
        });
        Self { reached, resume, thread }
    }

    /// Waits until the thread stands at its point. Panics if it ended without coming there.
    fn wait(&self) {
        self.reached.recv().expect("the thread never reached its pause");
    }

    /// Lets the thread go on, and returns what `f` returned. Panics unless the compare-and-swap after the pause was the
    /// one that succeeded: after a failed one the code loads the head again, and the test would show nothing.
    fn resume(self) -> R {
        self.resume.send(()).unwrap();
        let (result, visits) = self.thread.join().unwrap();
        assert_eq!(visits, 1, "the paused compare-and-swap failed and was tried again, so this run shows nothing");
        result
    }
}

// ==== Nodes ====

// Miri keeps freed addresses by alignment and size, and looks among them for one of the allocating thread. An alignment
// that nothing else in the test process uses keeps other threads' blocks out of that search, so the freed node's
// address is the one handed out. The tests also free each such node on the thread that then allocates.

#[repr(align(32))]
struct Job {
    next: AtomicPtr<Job>,
    id: u64,
}

impl TreiberNode for Job {
    type Value = u64;

    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    fn value(&self) -> &u64 {
        &self.id
    }
}

fn job(id: u64) -> NonNull<Job> {
    NonNull::from(Box::leak(Box::new(Job { next: AtomicPtr::default(), id })))
}

/// Allocates with `new` until a node is at `address`, which must be the address of a node of that type this thread
/// freed. Which freed block an allocation gets is the allocator's choice. The others are freed again.
fn at_address<N>(address: usize, new: impl Fn() -> NonNull<N>) -> NonNull<N> {
    let mut others = Vec::new();
    let found = (0..64).find_map(|_| {
        let candidate = new();
        if candidate.as_ptr().addr() == address {
            return Some(candidate);
        }
        others.push(candidate);
        None
    });
    for other in others {
        // Safety: allocated above with `Box`, and known to nobody else.
        drop(unsafe { Box::from_raw(other.as_ptr()) });
    }
    found.expect("the address was never reused, so this run shows nothing")
}

/// A new job at `address` (see [`at_address`]).
fn job_at(address: usize, id: u64) -> NonNull<Job> {
    at_address(address, || job(id))
}

/// Frees a job and returns its id.
fn run(job: NonNull<Job>) -> u64 {
    // Safety: the tests hand in jobs they own, allocated by `job`.
    unsafe { Box::from_raw(job.as_ptr()) }.id
}

/// A job pointer that may move to the thread that pushes it.
struct Owned(NonNull<Job>);

// Safety: the job is a plain heap value that only the receiving thread uses.
unsafe impl Send for Owned {}

// ==== The plain stack ====

/// How the chain is walked after the race.
#[derive(Clone, Copy)]
enum Walk {
    /// `iterator()`: `reverse_in_place`, then the iterator.
    Reversed,
    /// `reversed_iterator()`: the iterator alone follows the link.
    Iterator,
    /// The iterator is dropped with every node in it: its drop follows the link.
    IteratorDrop,
    /// A loop that loads `next` itself, as the API allows.
    ByHand,
}

/// A push writes the head (job 0) into its link and stops. Job 0 is reaped and freed, and job 2 is allocated at its
/// address and pushed. The stopped compare-and-swap then succeeds over job 2, with a link copied from the pointer to
/// job 0. Returns the ids the walk reaches.
fn stack_push_over_a_reused_head(walk: Walk) -> Vec<u64> {
    let stack: Arc<AtomicPtr<Job>> = Arc::new(GkTreiberPtr::new());
    let first = job(0);
    let address = first.as_ptr().addr();
    stack.push_to_stack(first.as_ptr());

    let (pusher, late) = (stack.clone(), Owned(job(1)));
    let stopped = Stopped::spawn(Point::StackPush, move || {
        let late = late;
        pusher.push_to_stack(late.0.as_ptr());
    });
    stopped.wait();
    let reaped: Vec<u64> = stack.reap_all().iterator().map(|job| run(NonNull::new(job).unwrap())).collect();
    assert_eq!(reaped, [0]);
    stack.push_to_stack(job_at(address, 2).as_ptr());
    stopped.resume();

    let chain = stack.reap_all();
    match walk {
        Walk::Reversed => chain.iterator().map(|job| run(NonNull::new(job).unwrap())).collect(),
        Walk::Iterator => chain.reversed_iterator().map(|job| run(NonNull::new(job).unwrap())).collect(),
        Walk::IteratorDrop => {
            drop(chain.reversed_iterator());
            Vec::new()
        }
        Walk::ByHand => {
            let (mut ids, mut node) = (Vec::new(), chain.into_inner());
            while let Some(job) = NonNull::new(node) {
                // Safety: the reaped chain is ours.
                node = unsafe { job.as_ref() }.next.load(Ordering::Relaxed);
                ids.push(run(job));
            }
            ids
        }
    }
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stack_push_over_a_head_at_a_reused_address_can_be_reversed() {
    assert_eq!(stack_push_over_a_reused_head(Walk::Reversed), [2, 1]);
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stack_push_over_a_head_at_a_reused_address_can_be_iterated() {
    assert_eq!(stack_push_over_a_reused_head(Walk::Iterator), [1, 2]);
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stack_push_over_a_head_at_a_reused_address_can_be_dropped_in_an_iterator() {
    assert!(stack_push_over_a_reused_head(Walk::IteratorDrop).is_empty());
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stack_push_over_a_head_at_a_reused_address_can_be_walked_by_hand() {
    assert_eq!(stack_push_over_a_reused_head(Walk::ByHand), [1, 2]);
}

/// The same race through [`TreiberQueue::push`], which the count does not change.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_queue_push_over_a_head_at_a_reused_address_leaves_a_usable_link() {
    let queue = Arc::new(TreiberQueue::<Job>::new(8));
    let first = job(0);
    let address = first.as_ptr().addr();
    assert!(queue.push(first.as_ptr()));

    let (pusher, late) = (queue.clone(), Owned(job(1)));
    let stopped = Stopped::spawn(Point::StackPush, move || {
        let late = late;
        assert!(pusher.push(late.0.as_ptr()));
    });
    stopped.wait();
    let reaped: Vec<u64> = queue.reap_all().iterator().map(|job| run(NonNull::new(job).unwrap())).collect();
    assert_eq!(reaped, [0]);
    assert!(queue.push(job_at(address, 2).as_ptr()));
    stopped.resume();

    let ids: Vec<u64> = queue.reap_all().iterator().map(|job| run(NonNull::new(job).unwrap())).collect();
    assert_eq!(ids, [2, 1]);
}

// ==== The parking stack ====

/// How the parking stack's chain is used after the race.
#[derive(Clone, Copy)]
enum Parked {
    /// `reap`, `reverse_in_place`, then the iterator: the consumer loop of the documentation.
    Reaped,
    /// `reap`, then a loop that loads `next` itself.
    ByHand,
    /// The stack is dropped with the chain in it.
    Dropped,
}

/// Counts the jobs freed by `drop_node`, for the test that drops the stack.
static DROPPED: AtomicUsize = AtomicUsize::new(0);

#[repr(align(32))]
struct Counted {
    next: AtomicPtr<Counted>,
    id: u64,
}

impl TreiberNode for Counted {
    type Value = u64;

    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    fn value(&self) -> &u64 {
        &self.id
    }

    unsafe fn drop_node(ptr: *mut Self) {
        DROPPED.fetch_add(1, Ordering::Relaxed);
        // Safety: forwarded from this function's contract; the nodes come from `counted`.
        drop(unsafe { Box::from_raw(ptr) });
    }
}

fn counted(id: u64) -> NonNull<Counted> {
    NonNull::from(Box::leak(Box::new(Counted { next: AtomicPtr::default(), id })))
}

struct OwnedCounted(NonNull<Counted>);

// Safety: the node is a plain heap value that only the receiving thread uses.
unsafe impl Send for OwnedCounted {}

/// The race of [`stack_push_over_a_reused_head`] on a [`GkParkingStack`]: two producers and the consumer.
fn parking_push_over_a_reused_head(then: Parked) -> Vec<u64> {
    let stack = Arc::new(GkParkingStack::<Counted>::new());
    let first = counted(0);
    let address = first.as_ptr().addr();
    // Safety (every push below): a fresh node, in no other stack, not touched again by the pusher.
    assert!(unsafe { stack.push(first) }, "the stack starts parked");

    let (pusher, late) = (stack.clone(), OwnedCounted(counted(1)));
    let stopped = Stopped::spawn(Point::ParkingPush, move || {
        let late = late;
        unsafe { pusher.push(late.0) }
    });
    stopped.wait();
    let reaped = stack.reap().unwrap();
    // Safety: the reaped node is ours, and the only one.
    assert_eq!(unsafe { Box::from_raw(reaped.as_ptr()) }.id, 0);
    let reused = at_address(address, || counted(2));
    assert!(!unsafe { stack.push(reused) }, "the consumer is awake");
    assert!(!stopped.resume(), "the consumer is awake");

    match then {
        Parked::Reaped => {
            let (oldest, _, count) = Counted::reverse_in_place(stack.reap().unwrap().as_ptr());
            assert_eq!(count, 2);
            // Safety: the reaped chain is ours.
            unsafe { TreiberStackIterator::from_head(oldest) }.map(|node| unsafe { Box::from_raw(node) }.id).collect()
        }
        Parked::ByHand => {
            let (mut ids, mut node) = (Vec::new(), stack.reap().unwrap().as_ptr());
            while !node.is_null() {
                // Safety: the reaped chain is ours.
                let owned = unsafe { Box::from_raw(node) };
                node = owned.next.load(Ordering::Relaxed);
                ids.push(owned.id);
            }
            ids
        }
        Parked::Dropped => {
            let before = DROPPED.load(Ordering::Relaxed);
            drop(Arc::into_inner(stack).unwrap());
            assert_eq!(DROPPED.load(Ordering::Relaxed) - before, 2);
            Vec::new()
        }
    }
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_parking_push_over_a_head_at_a_reused_address_can_be_reaped() {
    assert_eq!(parking_push_over_a_reused_head(Parked::Reaped), [2, 1]);
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_parking_push_over_a_head_at_a_reused_address_can_be_walked_by_hand() {
    assert_eq!(parking_push_over_a_reused_head(Parked::ByHand), [1, 2]);
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_parking_push_over_a_head_at_a_reused_address_can_be_dropped_with_the_stack() {
    assert!(parking_push_over_a_reused_head(Parked::Dropped).is_empty());
}

// ==== The job queue ====

/// Takes one job from the queue and runs it.
fn reap_one(queue: &GkTreiberMpmc<Job>) -> u64 {
    let mut chain = queue.try_reap().expect("a job is queued");
    run(chain.next().unwrap())
}

/// Takes every job the queue hands out, a chain at a time.
fn reap_all(queue: &GkTreiberMpmc<Job>) -> Vec<u64> {
    let mut ids = Vec::new();
    while let Some(chain) = queue.try_reap() {
        ids.extend(chain.map(run));
    }
    ids
}

/// The lane's owner writes the lane's head (job 0) into its job's link and stops. A worker reaps job 0, runs and frees
/// it. Job 11 is allocated at its address, and reaches lane 0 through a stolen chain that is dropped while its slot is
/// taken (`give_back`). The owner's compare-and-swap then succeeds over job 11, and the next reap must follow the link.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_lane_push_over_a_given_back_job_at_a_reused_address_leaves_a_usable_link() {
    let config = GkTreiberMpmcConfig::DEFAULT.with_max_lanes(2).with_max_chains(1).with_rescue_after(Duration::ZERO);
    let queue = GkTreiberMpmc::<Job>::with_config(config).unwrap();
    let mut owner = queue.lane().unwrap();
    let mut other = queue.lane().unwrap();
    assert_eq!((owner.index(), other.index()), (0, 1));
    let first = job(0);
    let address = first.as_ptr().addr();
    // Safety (every push below): a fresh job, in no other queue, not touched again by the pusher.
    unsafe { owner.push(first) };

    let late = Owned(job(1));
    let stopped = Stopped::spawn(Point::MpmcPush, move || {
        let late = late;
        unsafe { owner.push(late.0) };
        owner
    });
    stopped.wait();
    assert_eq!(reap_one(&queue), 0);

    // Lane 1 gets three jobs, the middle one at the freed address. Its reap keeps job 10 and shares 11 and 12 in the
    // only slot.
    let reused = job_at(address, 11);
    unsafe {
        other.push(job(10));
        other.push(reused);
        other.push(job(12));
    }
    let mut sharing = queue.try_reap().unwrap();
    assert!(sharing.published());
    assert_eq!(run(sharing.next().unwrap()), 10);
    // A second worker steals job 11 from the slot and is dropped before it runs it. The slot still holds job 12, so the
    // job goes back on lane 0, where the stopped push expects that address.
    let stolen = queue.try_reap().unwrap();
    assert!(!stolen.published());
    drop(stolen);
    assert!(queue.has_work(), "the stolen job was not given back to a lane");

    let owner = stopped.resume();
    assert_eq!(run(sharing.next().unwrap()), 12);
    assert_eq!(sharing.next(), None);
    drop(sharing);
    assert_eq!(reap_all(&queue), [11, 1]);
    drop((owner, other));
}

/// A worker drops a chain it could not share, writes the lane's head (job 2) into the link of the job it gives back
/// (job 1) and stops. Another worker reaps job 2, runs and frees it, and the producer pushes job 3, allocated at its
/// address. The stopped compare-and-swap then succeeds over job 3, and the next reap must follow the link.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_give_back_over_a_pushed_job_at_a_reused_address_leaves_a_usable_link() {
    let config = GkTreiberMpmcConfig::DEFAULT.with_max_lanes(1).with_max_chains(0);
    let queue = GkTreiberMpmc::<Job>::with_config(config).unwrap();
    let mut lane = queue.lane().unwrap();
    // Safety (every push below): a fresh job, in no other queue, not touched again by the pusher.
    unsafe {
        lane.push(job(0));
        lane.push(job(1));
    }

    let (reaped_sender, reaped) = mpsc::channel();
    let (pushed, pushed_receiver) = mpsc::channel();
    let worker = queue.clone();
    let stopped = Stopped::spawn(Point::MpmcGiveBack, move || {
        // Keeps job 0 and, with no slots, job 1 to itself.
        let mut chain = worker.try_reap().unwrap();
        let first = Owned(chain.next().unwrap());
        reaped_sender.send(()).unwrap();
        pushed_receiver.recv().unwrap();
        drop(chain);
        first
    });
    reaped.recv().unwrap();
    let head = job(2);
    let address = head.as_ptr().addr();
    unsafe { lane.push(head) };
    pushed.send(()).unwrap();
    stopped.wait();

    assert_eq!(reap_one(&queue), 2);
    unsafe { lane.push(job_at(address, 3)) };
    assert_eq!(run(stopped.resume().0), 0);
    assert_eq!(reap_all(&queue), [3, 1]);
}

/// A worker loads job 1 from the only chain slot and stops before its claim. The chain's owner takes job 1, runs and
/// frees it. The producer pushes two more jobs, the second (job 3) allocated at job 1's address, and the next reap
/// shares it in the same slot. The stopped claim then succeeds, and must hand out the job it claimed, not the one it
/// loaded.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_slot_claim_of_a_job_at_a_reused_address_uses_the_claimed_pointer() {
    let config = GkTreiberMpmcConfig::DEFAULT.with_max_lanes(1).with_max_chains(1).with_rescue_after(Duration::ZERO);
    let queue = GkTreiberMpmc::<Job>::with_config(config).unwrap();
    let mut lane = queue.lane().unwrap();
    let shared = job(1);
    let address = shared.as_ptr().addr();
    // Safety (every push below): a fresh job, in no other queue, not touched again by the pusher.
    unsafe {
        lane.push(job(0));
        lane.push(shared);
    }
    // Keeps job 0 and shares job 1 in the only slot.
    let mut owner = queue.try_reap().unwrap();
    assert!(owner.published());
    assert_eq!(run(owner.next().unwrap()), 0);

    let worker = queue.clone();
    // The lane is empty, so the worker takes from the slot.
    let stopped = Stopped::spawn(Point::MpmcSlotClaim, move || reap_one(&worker));
    stopped.wait();
    assert_eq!(run(owner.next().unwrap()), 1);
    drop(owner);
    let reused = job_at(address, 3);
    unsafe {
        lane.push(job(2));
        lane.push(reused);
    }
    let mut second = queue.try_reap().unwrap();
    assert!(second.published());
    assert_eq!(run(second.next().unwrap()), 2);

    assert_eq!(stopped.resume(), 3);
    assert_eq!(second.next(), None);
}

// ==== Stale links that no push made again ====

/// A chain `3 -> 2 -> 1` for `push_chain(first, last)`, in which the link of node 2 is a copy of the pointer to a node
/// that was freed, with node 1 now at that address: what a racing push left behind before the pushes made their own
/// links from addresses. `expose` stands for the push that made node 1 a head.
fn chain_with_a_stale_link<N>(
    new: impl Fn(u64) -> NonNull<N>,
    link: impl Fn(NonNull<N>, *mut N),
    expose: impl FnOnce(NonNull<N>),
) -> [NonNull<N>; 2] {
    let freed = new(0);
    // Safety: allocated with `Box` just above, and known to nobody else.
    drop(unsafe { Box::from_raw(freed.as_ptr()) });
    let last = at_address(freed.as_ptr().addr(), || new(1));
    expose(last);
    let (middle, first) = (new(2), new(3));
    link(middle, freed.as_ptr());
    link(first, middle.as_ptr());
    [first, last]
}

/// A plain stack holding [`chain_with_a_stale_link`].
fn stack_with_a_stale_link() -> AtomicPtr<Job> {
    let stack: AtomicPtr<Job> = GkTreiberPtr::new();
    let [first, last] = chain_with_a_stale_link(
        job,
        // Safety: the nodes are ours.
        |node, next| unsafe { node.as_ref() }.next.store(next, Ordering::Relaxed),
        |node| {
            // A push and a reap: the node was a head, so it is exposed.
            stack.push_to_stack(node.as_ptr());
            assert_eq!(stack.reap_all().into_inner(), node.as_ptr());
        },
    );
    stack.push_chain(first.as_ptr(), last.as_ptr());
    stack
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stale_link_to_a_reused_address_is_made_again_by_the_reversal() {
    let ids: Vec<u64> = stack_with_a_stale_link().reap_all().iterator().map(|job| run(NonNull::new(job).unwrap())).collect();
    assert_eq!(ids, [1, 2, 3]);
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stale_link_to_a_reused_address_is_made_again_by_the_iterator() {
    let ids: Vec<u64> = stack_with_a_stale_link().reap_all().reversed_iterator().map(|job| run(NonNull::new(job).unwrap())).collect();
    assert_eq!(ids, [3, 2, 1]);
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stale_link_to_a_reused_address_is_made_again_by_the_iterators_drop() {
    // Leak checking shows that all three nodes were reached and freed.
    drop(stack_with_a_stale_link().reap_all().reversed_iterator());
}

#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_stale_link_to_a_reused_address_is_made_again_by_the_parking_stacks_drop() {
    let stack = GkParkingStack::<Counted>::new();
    let [first, last] = chain_with_a_stale_link(
        counted,
        // Safety: the nodes are ours.
        |node, next| unsafe { node.as_ref() }.next.store(next, Ordering::Relaxed),
        |node| {
            // Safety: a fresh node, in no other stack.
            assert!(unsafe { stack.push(node) });
            assert_eq!(stack.reap(), Some(node));
        },
    );
    // Safety: the chain is ours and in no stack.
    assert!(!unsafe { stack.push_chain(first, last) });
    let before = DROPPED.load(Ordering::Relaxed);
    drop(stack);
    assert_eq!(DROPPED.load(Ordering::Relaxed) - before, 3);
}

// ==== A chain's owner that comes back to a slot holding a later chain ====

/// A chain's owner loads its next job (job 1) from the slot and stops before its claim. Another worker takes job 1 from
/// the slot, runs and frees it, which ends that chain. The producer pushes two more jobs, the second (job 3) allocated
/// at job 1's address, and the next reap shares it in the same slot, as a later chain. The owner's claim then succeeds,
/// finds another chain's generation and puts the job back: it must put back the pointer it claimed, not the one it
/// loaded, for the next taker to use.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_slot_claim_of_a_later_chain_at_a_reused_address_puts_the_claimed_pointer_back() {
    let config = GkTreiberMpmcConfig::DEFAULT.with_max_lanes(1).with_max_chains(1).with_rescue_after(Duration::ZERO);
    let queue = GkTreiberMpmc::<Job>::with_config(config).unwrap();
    let mut lane = queue.lane().unwrap();
    let shared = job(1);
    let address = shared.as_ptr().addr();
    // Safety (every push below): a fresh job, in no other queue, not touched again by the pusher.
    unsafe {
        lane.push(job(0));
        lane.push(shared);
    }

    let worker = queue.clone();
    let stopped = Stopped::spawn(Point::MpmcSlotClaim, move || {
        // Keeps job 0, shares job 1, and comes back for it.
        let mut chain = worker.try_reap().unwrap();
        assert!(chain.published());
        let first = Owned(chain.next().unwrap());
        assert_eq!(chain.next(), None, "the chain's jobs were taken by another worker");
        first
    });
    stopped.wait();
    // The lane is empty, so this takes job 1 from the slot, which is then free.
    assert_eq!(reap_one(&queue), 1);
    assert_eq!(queue.shared_chains(), 0);
    let reused = job_at(address, 3);
    unsafe {
        lane.push(job(2));
        lane.push(reused);
    }
    let mut later = queue.try_reap().unwrap();
    assert!(later.published());
    assert_eq!(run(later.next().unwrap()), 2);

    assert_eq!(run(stopped.resume().0), 0);
    assert_eq!(run(later.next().unwrap()), 3);
    assert_eq!(later.next(), None);
}

// ==== The node pool ====

/// The value of a pool node, aligned as the jobs above, so a chunk of one block has a size and alignment of its own.
#[repr(align(32))]
#[derive(Debug)]
struct Slot(u64);

/// Where a box's value lives.
fn place(node: &GkPoolBox<Slot>) -> usize {
    (&**node as *const Slot).addr()
}

/// Box A is dropped and its block becomes the inbox head. The return of box B loads A, writes it into B's link and
/// stops. The owner's `shrink` takes the inbox and frees A's chunk; the owner grows a chunk at A's address and drops a
/// box of it (C), which becomes the head. The stopped compare-and-swap then succeeds over C, with a link copied from
/// the pointer to the freed A. The owner's next two allocations take B and then follow its link to C, and write
/// through it: the link must be made again from its address.
#[test]
#[ignore = "needs Miri with forced address reuse; run by `just miri`"]
fn a_pool_return_over_a_block_at_a_reused_address_leaves_a_usable_link() {
    // Every chunk holds one block.
    let config = GkTreiberPoolConfig::DEFAULT.with_slab_nodes(0).with_grow_nodes(1);
    let mut pool = GkTreiberPool::<Slot>::with_config(config).unwrap();
    let a = pool.alloc(Slot(0)).unwrap();
    let b = pool.alloc(Slot(1)).unwrap();
    let (address, returned) = (place(&a), place(&b));
    // Dropped, not freed: the block goes to the inbox and becomes its head.
    drop(a);

    let stopped = Stopped::spawn(Point::PoolGiveBack, move || drop(b));
    stopped.wait();
    assert_eq!(pool.shrink(), 1, "A's chunk was not freed");
    // Which freed block an allocation gets is the allocator's choice: grow until a chunk is at A's address, and keep
    // the others until the end.
    let mut others = Vec::new();
    let reused = loop {
        let candidate = pool.alloc(Slot(2)).unwrap();
        if place(&candidate) == address {
            break candidate;
        }
        others.push(candidate);
        assert!(others.len() < 64, "the address was never reused, so this run shows nothing");
    };
    drop(reused);
    stopped.resume();

    let first = pool.alloc(Slot(3)).unwrap();
    let second = pool.alloc(Slot(4)).unwrap();
    assert_eq!((place(&first), place(&second)), (returned, address));
    assert_eq!((first.0, second.0), (3, 4));
    drop((first, second, others, pool));
}
