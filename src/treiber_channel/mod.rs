//! Many-producer, one-consumer channel built from per-thread Treiber stacks.
//!
//! Every producing thread owns a [`GkSender`] and with it a thread channel of three stacks:
//!
//! - `local`: empty nodes the owner can fill. Only the owner touches it, so it is a plain chain, no atomics.
//! - `inbox`: empty nodes coming home from the receiver.
//! - `outbox`: filled nodes submitted to the receiver. The owner pushes, the receiver takes the whole chain.
//!
//! A sender takes a node from `local`, else one it never used, else takes the whole `inbox` into `local`, else grows.
//! Each thread channel starts with one slab of [`GkTreiberChannelConfig::slab_nodes`] nodes, so a warm sender never
//! allocates. A node is first written when it is first used, so a sender that sends little touches little of its slab.
//! An unbounded sender that runs out grows by a whole chunk of [`GkTreiberChannelConfig::grow_nodes`] nodes in one
//! allocation, never one node at a time. Like a `Vec`, it keeps what it grew into (no allocate / free churn under
//! bursts) until it is dropped, or until [`GkSender::shrink`] frees the chunks whose nodes are all at home.
//!
//! # Ownership of the payload
//!
//! [`GkReceiver::recv`] moves the payload out of its node and returns it: the receiver owns the value and drops it on
//! its own thread. The emptied node goes home at once, without waiting for the value. The receiver collects emptied
//! nodes per producer and sends them home with one compare-and-swap per batch (at most
//! [`GkTreiberChannelConfig::return_batch`] nodes, and always before it runs out of jobs), so the sender finds empty
//! nodes in its inbox, ready for the next job.
//!
//! # Waking the receiver
//!
//! The [`GkReceiver`] polls the outboxes, with `Backoff::spin` between polls
//! ([`GkTreiberChannelConfig::spin_polls`]), before it sleeps through its [`GkWaker`] (`std::thread::park` by default;
//! a thread pool or runtime can supply its own, and [`GkTaskWaker`](crate::GkTaskWaker) receives from async code with
//! [`GkReceiver::recv_async`]). A sleeping receiver publishes its waker; the first producer to claim it calls
//! `unpark`, so a sleeping receiver is woken once, not once per send. After the unpark, also one that panics, the waker
//! is home again for the next sleep.
//!
//! `unpark` is user code and may take any time. Until it returns, the waker is in use and can't be prepared for another
//! sleep. [`GkReceiver::poll_recv`] does not wait for that: it publishes a clone of the task's own waker instead, in a
//! task cell. The producer that claims it swaps it for a cell of its own, so the receiver always has one for its next
//! sleep, and wakes the task directly. Every sender and the receiver have one cell from the start, so neither sleeping
//! nor waking allocates. The blocking receives need the waker's `park`. While they can't have it they keep looking for
//! jobs, the disconnect and their deadline. The private `wake_slot` module holds the ownership rules and the proof.
//!
//! Whether the receiver sleeps is kept in the outboxes themselves, as in [`GkParkingStack`](crate::GkParkingStack): an
//! outbox head is a parked marker, null or the newest job (or the closed marker, see "Closing"). A send is one
//! `Release` compare-and-swap. Besides the head it reads only the `closed` flag, which changes once. Only the send that
//! replaces the parked marker runs a `SeqCst` fence and tries to claim the waker. Before sleeping, the receiver
//! publishes the waker, runs a `SeqCst` fence and marks every empty outbox parked, and stays awake if one holds jobs.
//! Either the producer's claim sees the waker or the receiver's marking sees the job. A dropping sender does the same
//! with the sender count instead of an outbox.
//!
//! The markers stay when the receiver wakes up, so an idle sender's outbox stays parked and costs the next sleep
//! nothing; only outboxes that received jobs since the last sleep are marked again. A sender's first push after a sleep
//! therefore runs the fence and finds the waker already claimed or never published, at most once per sleep. A new
//! sender's outbox starts parked, so a receiver that sleeps before it has seen the sender is still woken.
//!
//! The receiver works in laps over its senders: it takes one sender's outbox with one atomic swap (an empty outbox
//! costs only a load), reverses the chain (FIFO per producer), hands it out to the end and moves on to the next sender.
//! Chains are never joined, so nothing is walked to find a tail, and every sender gets one turn per lap. It parks only
//! after a whole lap found nothing.
//!
//! # Closing
//!
//! The receiver's drop closes the channel with one swap per list: the registry's head, then each outbox's head, becomes
//! a closed marker that is never replaced, and the same swap takes what the list held. A send or a new sender publishes
//! with a compare-and-swap of the same head, so it is either before the swap, and the receiver's drop handles it, or
//! after it, and then it is refused. So once a send that returned `Ok` and the receiver's drop have both returned, the
//! value was received or dropped, even while its sender lives, and a refused value is handed back untouched. This needs
//! no fence, and costs a send no atomic operation: it tests the head it has loaded for the marker, with the same test
//! that finds the parked one. The `closed` flag only refuses work early.
//!
//! The values are dropped on the thread that drops the receiver, never by a send or by a sender's drop. Their `Drop` may
//! use the channel: sends and new senders are refused, and senders may be dropped. If it panics, the rest of that chain
//! (one sender's values that were taken together) is leaked, with the memory of its thread channel: those values are
//! never dropped. Every outbox is still closed and the other chains are still dropped, and then the first panic goes on.
//! (If the thread was already unwinding, that aborts the process, as any panic that leaves a `Drop` does then.)
//!
//! A channel whose receiver was never taken drops its values with its last handle, which may be a sender, and there a
//! panic leaks all that is left. A receiver that is leaked ([`std::mem::forget`]) never closes its channel.
//!
//! # Lifetime of a thread channel
//!
//! A thread channel is freed by whoever accounts for the last of: the owning sender (dropped), the receiver's
//! registration (retired) and every node still away from home. The hot path pays no counter for this: dropping the
//! sender swaps the inbox head to a sentinel and adds `nodes away + 1` to `pending`; a batch of nodes or the receiver
//! that arrives later sees the sentinel and subtracts its share. The side that brings `pending` to zero frees the slab
//! and the channel.
//!
//! # Allocation
//!
//! Every allocation goes through the channel's [`GkChannelMemory`] (the heap by default, or a region you map yourself
//! through [`GkTreiberChannel::with_memory`] and [`GkRegionMemory`](crate::GkRegionMemory)). Only four things allocate:
//! creating the channel (its shared state), creating a sender (its thread channel, slab and task cell), taking the
//! receiver (its waker and task cell), and an unbounded send whose sender has no empty node left. Warm sends and
//! receives never allocate, and no error path does, except that a call that fails half-way gives back what it had. When
//! the memory is exhausted, creating fails with `OUT_OF_MEMORY` and an unbounded send returns `Full`.
//!
//! # One producer
//!
//! [`GkTreiberChannelConfig::single_producer`] makes a 1:1 channel: one sender for the channel's whole life, polled
//! directly by the receiver.
//!
//! Order is FIFO per producer and unspecified between producers.
//!
//! # No ordering
//!
//! [`GkTreiberChannelConfig::lifo`] skips the reverse: each taken outbox is handed out as it is, newest first, so the
//! receiver never walks a chain before handing it out. Use it when order does not matter and throughput does. A `lifo`
//! receiver that finds itself caught up with the producers (short chains) paces its next take with a bounded spin so
//! batches build up instead of a cache-line tug of war.

// ==== Import Definition ====

pub mod channel_memory;
pub mod channel_waker;
pub mod mpmc;
#[cfg(all(test, not(gk_loom)))]
mod registry_tests;
#[cfg(all(test, not(gk_loom)))]
mod retain_tests;
mod wake_slot;

use crate::treiber_stack::TreiberNode;
use channel_memory::{GkChannelMemory, GkHeapMemory};
use channel_waker::{GkAsyncWaker, GkThreadWaker, GkWaker};
use crossbeam_utils::{Backoff, CachePadded};
use wake_slot::{GkTaskCell, GkWakeSlot};

use std::{
    alloc::Layout,
    any::Any,
    fmt,
    future::Future,
    marker::PhantomData,
    mem::MaybeUninit,
    ops::Deref,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    ptr::{self, NonNull},
    // Links inside chains, and the owner's chunk list. They synchronise nothing (always `Relaxed`), so they stay `std`
    // atomics in the loom models too.
    sync::atomic::{AtomicPtr as Link, Ordering},
    task::{Context, Poll},
    time::{Duration, Instant},
};

// Everything threads synchronise through. The loom models (tests/loom_channel.rs) run this very code.
#[cfg(gk_loom)]
use loom::sync::atomic::{AtomicBool, AtomicIsize, AtomicPtr, AtomicUsize, fence};
#[cfg(not(gk_loom))]
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicPtr, AtomicUsize, fence};

// ==== Constants ====

/// Default for [`GkTreiberChannelConfig::slab_nodes`].
pub const GK_SLAB_NODES: usize = 4096;
/// Default for [`GkTreiberChannelConfig::grow_nodes`].
pub const GK_GROW_NODES: usize = 4096;
/// Default for [`GkTreiberChannelConfig::spin_polls`].
pub const GK_SPIN_POLLS: usize = 16;
/// Default for [`GkTreiberChannelConfig::return_batch`].
pub const GK_RETURN_BATCH: usize = 64;
/// A `lifo` receiver that drained a chain shorter than this is caught up with its producers and paces its next take
/// (see [`GkTreiberChannelConfig::lifo`]).
pub const GK_LIFO_SHORT_CHAIN: usize = 64;

// ==== Error Definition ====

/// Why a channel call failed.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkTreiberChannelError(u8);

impl GkTreiberChannelError {
    /// The receiver is gone.
    pub const CLOSED: Self = Self(2);
    /// The single receiver was already taken.
    pub const RECEIVER_TAKEN: Self = Self(3);
    /// Every sender is gone and nothing is left to receive.
    pub const DISCONNECTED: Self = Self(4);
    /// `recv_timeout` found nothing in time.
    pub const TIMEOUT: Self = Self(5);
    /// [`GkTreiberChannel::with_config`] was given a configuration it cannot use.
    pub const INVALID_CONFIG: Self = Self(6);
    /// The channel's [`GkChannelMemory`] had no room left.
    pub const OUT_OF_MEMORY: Self = Self(7);
    /// A `single_producer` channel already handed out its sender.
    pub const SENDER_TAKEN: Self = Self(8);
    /// Every lane of a [`GkTreiberMpmc`](crate::GkTreiberMpmc) is held by a producer.
    pub const TOO_MANY_LANES: Self = Self(9);

    /// The numeric code of the error.
    #[inline(always)]
    pub const fn code(self) -> u8 {
        self.0
    }

    const fn name(self) -> &'static str {
        // BRANCH: one arm per named constant
        match self.0 {
            2 => "the receiver is gone",
            3 => "the receiver was already taken",
            4 => "all senders are gone and the channel is empty",
            5 => "timed out waiting for a job",
            6 => "invalid treiber channel configuration",
            7 => "the channel memory is exhausted",
            8 => "the single sender was already taken",
            9 => "every lane is taken",
            _ => "unknown treiber channel error",
        }
    }
}

impl fmt::Debug for GkTreiberChannelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GkTreiberChannelError({}: {})", self.0, self.name())
    }
}

impl fmt::Display for GkTreiberChannelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl std::error::Error for GkTreiberChannelError {}

/// Why [`GkSender::try_send`] did not send; the value is handed back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GkTrySendError<T> {
    /// A bounded channel whose sender has every node in flight.
    Full(T),
    /// The receiver is gone.
    Closed(T),
}

impl<T> fmt::Debug for GkTrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full(_) => "GkTrySendError::Full(..)",
            Self::Closed(_) => "GkTrySendError::Closed(..)",
        })
    }
}

// ==== Config Definition ====

/// Settings of one channel, fixed when it is created. Every field defaults to the matching `GK_*` constant.
///
/// ```
/// use adaptif_gatotkaca_utils::{GkTreiberChannel, GkTreiberChannelConfig};
///
/// let config = GkTreiberChannelConfig::DEFAULT
///     .with_slab_nodes(256)
///     .with_bounded(true);
/// let channel = GkTreiberChannel::<u64>::with_config(config).unwrap();
/// # drop(channel);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GkTreiberChannelConfig {
    /// Nodes allocated up front, in one slab, for every sender. In a bounded channel this is the most jobs a sender
    /// can have sent and not yet received. Must be at least 1 when `bounded`.
    pub slab_nodes: usize,
    /// Nodes an unbounded sender adds, in one allocation, each time it runs out. It keeps them until it is dropped or
    /// [`GkSender::shrink`] is called. Must be at least 1 when not `bounded`.
    pub grow_nodes: usize,
    /// How many times the receiver polls, waiting with `Backoff::spin` (1, 2, 4 ... up to 64 spin hints) between
    /// polls, before it parks the thread. A producer that is about to send is then answered without a park and an
    /// unpark. 0 parks right away.
    pub spin_polls: usize,
    /// Most emptied nodes the receiver holds for one producer before it sends them home in one batch. Larger batches
    /// cost fewer atomic operations; smaller ones hand nodes back sooner. Must be at least 1.
    pub return_batch: usize,
    /// Senders never allocate beyond their slab: [`GkSender::send`] waits and [`GkSender::try_send`] returns `Full`.
    pub bounded: bool,
    /// One sender for the channel's whole life (a 1:1 channel): the second `sender()` fails with `SENDER_TAKEN`, and the
    /// receiver polls that sender's outbox directly instead of walking its list of senders.
    pub single_producer: bool,
    /// Skip the reverse that makes order FIFO per producer: each sender's taken chain is handed out as it is, newest
    /// first. For work that needs no ordering.
    ///
    /// Without the reverse the receiver is faster than a producer, so it would catch up and take tiny chains in
    /// lock-step with it, each take moving the outbox cache line between cores. A `lifo` receiver therefore paces
    /// itself: after draining a chain shorter than [`GK_LIFO_SHORT_CHAIN`] it waits with `Backoff::spin` (growing to
    /// 64 spin hints, under a microsecond) before the next take, so a batch builds up; a long chain or an idle lap
    /// resets the wait. Idle and lightly loaded receivers never wait, so latency stays as in FIFO. Pays off with two
    /// or more producers; with one producer FIFO is still faster (the reverse keeps the receiver behind the producer
    /// for free).
    pub lifo: bool,
}

impl GkTreiberChannelConfig {
    /// Every field at its `GK_*` default, unbounded.
    pub const DEFAULT: Self = Self {
        slab_nodes: GK_SLAB_NODES,
        grow_nodes: GK_GROW_NODES,
        spin_polls: GK_SPIN_POLLS,
        return_batch: GK_RETURN_BATCH,
        bounded: false,
        single_producer: false,
        lifo: false,
    };

    /// Sets [`slab_nodes`](Self::slab_nodes).
    pub const fn with_slab_nodes(mut self, slab_nodes: usize) -> Self {
        self.slab_nodes = slab_nodes;
        self
    }

    /// Sets [`grow_nodes`](Self::grow_nodes).
    pub const fn with_grow_nodes(mut self, grow_nodes: usize) -> Self {
        self.grow_nodes = grow_nodes;
        self
    }

    /// Sets [`spin_polls`](Self::spin_polls).
    pub const fn with_spin_polls(mut self, spin_polls: usize) -> Self {
        self.spin_polls = spin_polls;
        self
    }

    /// Sets [`return_batch`](Self::return_batch).
    pub const fn with_return_batch(mut self, return_batch: usize) -> Self {
        self.return_batch = return_batch;
        self
    }

    /// Sets [`bounded`](Self::bounded).
    pub const fn with_bounded(mut self, bounded: bool) -> Self {
        self.bounded = bounded;
        self
    }

    /// Sets [`single_producer`](Self::single_producer).
    pub const fn with_single_producer(mut self, single_producer: bool) -> Self {
        self.single_producer = single_producer;
        self
    }

    /// Sets [`lifo`](Self::lifo).
    pub const fn with_lifo(mut self, lifo: bool) -> Self {
        self.lifo = lifo;
        self
    }

    /// Checks the rules listed on the fields.
    pub const fn validate(&self) -> Result<(), GkTreiberChannelError> {
        // BRANCH: a bounded sender without a slab, or an unbounded one that cannot grow, could never send; an empty batch
        // is meaningless
        if (self.bounded && self.slab_nodes == 0) || (!self.bounded && self.grow_nodes == 0) || self.return_batch == 0 {
            return Err(GkTreiberChannelError::INVALID_CONFIG);
        }
        Ok(())
    }
}

impl Default for GkTreiberChannelConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

// ==== Memory Helpers ====

/// Moves `value` into memory from `memory`. `None` (and `value` dropped) if the memory is exhausted; never panics.
/// `X` is never zero-sized: the memory is not asked for zero bytes.
#[inline]
fn alloc_value<X, M: GkChannelMemory>(memory: &M, value: X) -> Option<*mut X> {
    const { assert!(size_of::<X>() != 0, "the channel's memory is never asked for zero bytes") };
    let ptr = memory.allocate(Layout::new::<X>())?.as_ptr().cast::<X>();
    // Safety: fresh memory for one `X`.
    unsafe { ptr.write(value) };
    Some(ptr)
}

/// Drops the value at `ptr` and gives its memory back.
///
/// # Safety
/// `ptr` must hold a live value and not be used again. Its memory must come from a clone of `memory` with the layout of
/// `X` ([`alloc_value`] does that), or, for a zero-sized `X`, be any aligned address: no memory is given back then.
#[inline]
unsafe fn free_value<X, M: GkChannelMemory>(memory: &M, ptr: *mut X) {
    // Safety: forwarded from this function's contract.
    unsafe {
        ptr::drop_in_place(ptr);
        // BRANCH: a zero-sized value took no memory (see `receiver_with_waker`)
        if size_of::<X>() != 0 {
            memory.deallocate(NonNull::new_unchecked(ptr.cast()), Layout::new::<X>());
        }
    }
}

// ==== Other Helpers ====

/// One step of a wait for another thread: spins at first, then yields.
#[inline]
fn snooze(_backoff: &Backoff) {
    #[cfg(not(gk_loom))]
    _backoff.snooze();
    // Loom must be told that only another thread can make progress.
    #[cfg(gk_loom)]
    loom::thread::yield_now();
}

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

/// Runs steps of a `Drop` that call user code and keeps the first panic for the end, so a panic skips none of the
/// steps after it. What the panicking step itself had left to do is skipped.
#[derive(Default)]
struct GkFirstPanic(Option<Box<dyn Any + Send>>);

impl GkFirstPanic {
    fn run(&mut self, step: impl FnOnce()) {
        // `AssertUnwindSafe`: every step leaves the channel's own state consistent before it calls user code.
        // BRANCH: the step panicked
        if let Err(panic) = panic::catch_unwind(AssertUnwindSafe(step)) {
            // BRANCH: keep the first and drop a later one; if its payload's drop panics as well, that payload is leaked
            if self.0.is_none() {
                self.0 = Some(panic);
            } else if let Err(again) = panic::catch_unwind(AssertUnwindSafe(|| drop(panic))) {
                std::mem::forget(again);
            }
        }
    }

    /// Goes on with the first panic, if there was one.
    fn resume(self) {
        if let Some(panic) = self.0 {
            panic::resume_unwind(panic);
        }
    }
}

// ==== Node Definition ====

/// One job slot: a link and the payload, nothing else (a `u64` job is 16 bytes, eight to a 128-byte line). Lives in
/// a thread channel's slab or in one of the chunks it grew into; freed with the channel. The node does not record its
/// producer: the receiver takes a whole chain from one outbox at a time and knows whose it is.
struct GkJobNode<T, M: GkChannelMemory> {
    next: Link<GkJobNode<T, M>>,
    /// Initialised from the send until the receiver moves it out; uninitialised everywhere else.
    payload: MaybeUninit<T>,
}

/// Header of a block of `len` nodes an unbounded sender grew into; the nodes follow it in the same allocation.
struct GkChunk {
    next: *mut GkChunk,
    len: usize,
    /// Scratch for [`GkSender::shrink`]: nodes of this chunk found at home.
    home: usize,
}

/// Layout of a chunk of `len` nodes, and the offset of its first node.
fn chunk_layout<T, M: GkChannelMemory>(len: usize) -> Option<(Layout, usize)> {
    let (layout, offset) = Layout::new::<GkChunk>().extend(Layout::array::<GkJobNode<T, M>>(len).ok()?).ok()?;
    Some((layout.pad_to_align(), offset))
}

/// First node of `chunk`.
#[inline(always)]
fn chunk_nodes<T, M: GkChannelMemory>(chunk: *mut GkChunk) -> *mut GkJobNode<T, M> {
    let (_, offset) = chunk_layout::<T, M>(0).expect("an empty chunk has a layout");
    chunk.cast::<u8>().wrapping_add(offset).cast()
}

impl<T, M: GkChannelMemory> TreiberNode for GkJobNode<T, M> {
    type Value = MaybeUninit<T>;

    #[inline(always)]
    fn next(&self) -> &Link<Self> {
        &self.next
    }

    fn value(&self) -> &MaybeUninit<T> {
        &self.payload
    }

    /// Never called: the channel walks its job chains itself and never leaves one in a stack iterator.
    unsafe fn drop_node(_ptr: *mut Self) {}
}

/// The inbox head once the owner is gone. Never a valid node: nodes are aligned and this is 1.
#[inline(always)]
fn orphan<T, M: GkChannelMemory>() -> *mut GkJobNode<T, M> {
    ptr::without_provenance_mut(1)
}

/// The outbox head while the receiver sleeps, or has slept since the owner last pushed: the next push must wake it. A
/// state, not a node (never dereferenced, never linked): nodes are aligned and this is 1. See "Waking the receiver" in
/// the module docs.
#[inline(always)]
fn parked<T, M: GkChannelMemory>() -> *mut GkJobNode<T, M> {
    ptr::without_provenance_mut(1)
}

/// The head of an outbox, or of the registry, once the receiver is gone. It never changes again, and nothing can be
/// pushed. A state like [`parked`]: nodes and thread channels are aligned and this is 3. See "Closing" in the module
/// docs.
#[inline(always)]
fn closed<N>() -> *mut N {
    ptr::without_provenance_mut(3)
}

/// True if an outbox head is a state (parked or closed), not a job or null: the states are odd, so one test of the
/// value already loaded finds both.
#[inline(always)]
fn is_state<N>(head: *mut N) -> bool {
    head.addr() & 1 != 0
}

/// Pushes a filled node onto an outbox and publishes it with a `Release` compare-and-swap. Returns the head it
/// replaced, or `closed()` if the receiver is gone: then nothing was published and the caller keeps the node. If the
/// result is `parked()`, the receiver may be asleep, and the caller must wake it ([`GkWakeSlot::wake`]).
///
/// The states share the head with the jobs, so the push needs no second look at shared state, and no `SeqCst`.
///
/// # Safety
/// `node` must be valid, owned by the caller and in no stack; `outbox` must belong to the caller's thread channel.
#[inline(always)]
unsafe fn submit<T, M: GkChannelMemory>(outbox: &AtomicPtr<GkJobNode<T, M>>, node: *mut GkJobNode<T, M>) -> *mut GkJobNode<T, M> {
    let mut head = outbox.load(Ordering::Relaxed);
    loop {
        let link = if is_state(head) {
            // BRANCH: the receiver took its last chain. Relaxed is enough to know: the marker is never replaced, and
            // the node was not published.
            if head == closed() {
                return head;
            }
            // The parked marker is a state, not a node: the chain ends at null.
            ptr::null_mut()
        } else {
            head
        };
        // Safety: the node is ours until the CAS publishes it.
        unsafe { (*node).next.store(link, Ordering::Relaxed) };
        // Release: the receiver's Acquire swap sees the payload and the link (every push is a read-modify-write of the
        // head, so all of them are in one release sequence).
        match outbox.compare_exchange_weak(head, node, Ordering::Release, Ordering::Relaxed) {
            // BRANCH: published
            Ok(_) => return head,
            // BRANCH: the receiver took the chain, or marked or closed the outbox meanwhile (only it competes with the
            // owner)
            Err(current) => head = current,
        }
    }
}

/// Takes every job in an outbox, newest first, and leaves it null; null if there is none. A parked marker stays: the
/// outbox holds no job, and its owner's next push still wakes the receiver.
///
/// # Safety
/// Only the live receiver may take an outbox. (Its drop, and a channel whose receiver was never taken, close the
/// outboxes instead: see [`retire`].)
#[inline(always)]
unsafe fn take_outbox<T, M: GkChannelMemory>(outbox: &AtomicPtr<GkJobNode<T, M>>) -> *mut GkJobNode<T, M> {
    let head = outbox.load(Ordering::Relaxed);
    // BRANCH: nothing submitted, which costs a load and leaves the line with its owner
    if head.is_null() || head == parked() {
        return ptr::null_mut();
    }
    // Acquire pairs with the pushes' Release compare-and-swap.
    let taken = outbox.swap(ptr::null_mut(), Ordering::Acquire);
    // Only the receiver marks an outbox, and it is not marking while it takes.
    debug_assert!(!is_state(taken), "an outbox was marked or closed while it was taken");
    taken
}

/// Sends `count` empty nodes of `channel`, linked `first -> ... -> last`, home with one compare-and-swap.
///
/// # Safety
/// The chain must be valid, owned by the caller, belong to `channel` and hold no initialised payload. `count >= 1`.
unsafe fn return_chain<T, M: GkChannelMemory>(
    channel: *const GkThreadChannel<T, M>,
    first: *mut GkJobNode<T, M>,
    last: *mut GkJobNode<T, M>,
    count: usize,
) {
    // Safety: a thread channel outlives every node away from home (see `pending`).
    let inbox = unsafe { &(*channel).inbox };
    let backoff = Backoff::new();
    let mut head = inbox.load(Ordering::Relaxed);
    loop {
        // BRANCH: the owner is gone, so there is no inbox to return to
        if head == orphan() {
            // Safety: forwarded from this function's contract.
            unsafe { return_orphaned(channel, first, count) };
            return;
        }
        // Safety: the chain is ours until the CAS publishes it.
        unsafe { (*last).next.store(head, Ordering::Relaxed) };
        // Release: the sender's Acquire swap must see the nodes' links (and that the payloads were moved out).
        match inbox.compare_exchange_weak(head, first, Ordering::Release, Ordering::Relaxed) {
            // BRANCH: published
            Ok(_) => return,
            // BRANCH: lost a race with the sender taking its inbox, retry on the new head
            Err(current) => {
                head = current;
                backoff.spin();
            }
        }
    }
}

/// Nodes came home after their owner was dropped: free the heap ones and release their counts.
///
/// # Safety
/// Same as [`return_chain`].
#[cold]
unsafe fn return_orphaned<T, M: GkChannelMemory>(channel: *const GkThreadChannel<T, M>, _first: *mut GkJobNode<T, M>, count: usize) {
    // Every node lives in the slab or a chunk, both freed with the channel: only the counts are released.
    // Safety: the nodes held `count` counts; the channel is alive until they are released.
    unsafe { release(channel, count as isize) };
}

// ==== Thread Channel Definition ====

/// The outbox head, the owner-gone flag and the registry link share a cache line: the receiver reads all three
/// when it visits a sender, and writes the link only when a sender joins or leaves its list.
struct GkOutbox<T, M: GkChannelMemory> {
    /// Submitted nodes: the owner pushes, the receiver takes the chain. Or a state: `parked()` or `closed()`.
    head: AtomicPtr<GkJobNode<T, M>>,
    /// Set by the owner's drop, after its last push.
    gone: AtomicBool,
    /// Link in the registry stack, then in the receiver's private list.
    registry_next: Link<GkThreadChannel<T, M>>,
}

/// The shared stacks of one producing thread (`local` lives in its [`GkSender`]).
struct GkThreadChannel<T, M: GkChannelMemory> {
    /// Empty nodes coming home from the receiver; `orphan()` once the owner is gone.
    inbox: CachePadded<AtomicPtr<GkJobNode<T, M>>>,
    outbox: CachePadded<GkOutbox<T, M>>,
    /// Counts still owed after the owner is gone; see the module docs.
    pending: AtomicIsize,
    /// The slab (`slab_len` nodes), freed with the channel.
    slab: *mut GkJobNode<T, M>,
    slab_len: usize,
    /// Chunks the owner grew into, freed with the channel. Only the owner changes the list (on growth and `shrink`).
    chunks: Link<GkChunk>,
    /// Where the channel, its slab and its heap nodes were allocated. Kept here so whoever frees the channel (any
    /// thread, after the receiver and the sender are gone) can give the memory back.
    memory: M,
}

impl<T, M: GkChannelMemory> TreiberNode for GkThreadChannel<T, M> {
    type Value = ();

    #[inline(always)]
    fn next(&self) -> &Link<Self> {
        &self.outbox.registry_next
    }

    fn value(&self) -> &() {
        &()
    }

    /// Channels are never freed by an iterator; the owner and `pending` decide.
    unsafe fn drop_node(_ptr: *mut Self) {}
}

/// Gives back `count` counts of `pending`; the caller that reaches zero frees the channel.
///
/// # Safety
/// `channel` must be valid and the caller must hold `count` of the counts that `pending` is waiting for.
unsafe fn release<T, M: GkChannelMemory>(channel: *const GkThreadChannel<T, M>, count: isize) {
    // Safety: the channel is valid while the caller holds a count.
    // AcqRel: the thread that frees must see every other thread's last use of the channel.
    let before = unsafe { (*channel).pending.fetch_sub(count, Ordering::AcqRel) };
    // BRANCH: these were the last counts
    if before == count {
        // Safety: nobody else can reach the channel any more.
        unsafe { free_channel(channel) };
    }
}

/// Allocates a thread channel with a slab of `slab_len` nodes, which are still uninitialised. `None`, with nothing
/// allocated, if the memory is exhausted.
fn alloc_channel<T, M: GkChannelMemory>(memory: &M, slab_len: usize) -> Option<*mut GkThreadChannel<T, M>> {
    // The receiver's visit to a sender reads one cache line: the outbox head, the flag and the link.
    const { assert!(size_of::<GkOutbox<T, M>>() <= 64) };
    let slab = alloc_slab::<T, M>(memory, slab_len)?;
    let channel = GkThreadChannel {
        inbox: CachePadded::new(AtomicPtr::new(ptr::null_mut())),
        // Parked from the start: the receiver may be asleep before it has ever seen this sender, so the first push must
        // wake it.
        outbox: CachePadded::new(GkOutbox {
            head: AtomicPtr::new(parked()),
            gone: AtomicBool::new(false),
            registry_next: Link::new(ptr::null_mut()),
        }),
        pending: AtomicIsize::new(0),
        slab,
        slab_len,
        chunks: Link::new(ptr::null_mut()),
        memory: memory.clone(),
    };
    let channel = alloc_value(memory, channel);
    // BRANCH: no room for the channel; give the slab back
    if channel.is_none() {
        // Safety: the slab was just allocated with this length and holds nothing.
        unsafe { free_slab(memory, slab, slab_len) };
    }
    channel
}

/// Frees the slab and the channel.
///
/// # Safety
/// No node of the channel may be in use and no pointer to it may be used afterwards.
unsafe fn free_channel<T, M: GkChannelMemory>(channel: *const GkThreadChannel<T, M>) {
    // Safety: `slab` and `channel` come from `alloc_channel` and are freed once.
    unsafe {
        let memory = (*channel).memory.clone();
        let mut chunk = (*channel).chunks.load(Ordering::Relaxed);
        // BRANCH: one iteration per chunk the owner grew into
        while !chunk.is_null() {
            let (next, len) = ((*chunk).next, (*chunk).len);
            free_chunk::<T, M>(&memory, chunk, len);
            chunk = next;
        }
        free_slab(&memory, (*channel).slab, (*channel).slab_len);
        free_value(&memory, channel as *mut GkThreadChannel<T, M>);
    }
}

/// Memory for `len` nodes, uninitialised; a dangling pointer for none. `None` if the memory is exhausted.
fn alloc_slab<T, M: GkChannelMemory>(memory: &M, len: usize) -> Option<*mut GkJobNode<T, M>> {
    let layout = Layout::array::<GkJobNode<T, M>>(len).ok()?;
    // BRANCH: an empty slab takes no memory
    if layout.size() == 0 {
        return Some(NonNull::dangling().as_ptr());
    }
    Some(memory.allocate(layout)?.as_ptr().cast())
}

/// Gives a chunk back (its nodes hold no payload, so nothing is dropped).
///
/// # Safety
/// `chunk` must come from [`GkSender::grow`] on a clone of `memory` with `len` nodes, and not be used again.
unsafe fn free_chunk<T, M: GkChannelMemory>(memory: &M, chunk: *mut GkChunk, len: usize) {
    let (layout, _) = chunk_layout::<T, M>(len).expect("chunk layout was valid when allocated");
    // Safety: forwarded from this function's contract.
    unsafe { memory.deallocate(NonNull::new_unchecked(chunk.cast()), layout) };
}

/// Gives a slab back (its nodes hold no payload, so nothing is dropped).
///
/// # Safety
/// `slab` must come from [`alloc_slab`] on a clone of `memory` with the same `len`, and not be used again.
unsafe fn free_slab<T, M: GkChannelMemory>(memory: &M, slab: *mut GkJobNode<T, M>, len: usize) {
    let layout = Layout::array::<GkJobNode<T, M>>(len).expect("slab layout was valid when allocated");
    // BRANCH: an empty slab took no memory
    if layout.size() != 0 {
        // Safety: forwarded from this function's contract.
        unsafe { memory.deallocate(NonNull::new_unchecked(slab.cast()), layout) };
    }
}

/// Drops the payloads of a chain taken from `channel`'s outbox (it may be null) and sends the nodes home in one batch.
/// If a payload's `Drop` panics, the rest of the chain and the thread channel are leaked: its nodes never go home.
///
/// # Safety
/// `channel` must be valid, and the chain must be its own, owned by the caller, and hold payloads.
unsafe fn drop_jobs<T, M: GkChannelMemory>(channel: *const GkThreadChannel<T, M>, first: *mut GkJobNode<T, M>) {
    // BRANCH: nothing submitted
    if first.is_null() {
        return;
    }
    let (mut node, mut last, mut count) = (first, first, 0usize);
    while !node.is_null() {
        // Safety: nodes of a taken chain are valid, owned by this loop, and hold a payload.
        unsafe {
            let next = (*node).next.load(Ordering::Relaxed);
            ptr::drop_in_place((*node).payload.as_mut_ptr());
            last = node;
            node = next;
        }
        count += 1;
    }
    // Safety: the chain is ours, empty now, and all of `channel`.
    unsafe { return_chain(channel, first, last, count) };
}

/// Counts a private chain of empty nodes.
///
/// # Safety
/// The chain must be null-terminated, valid and owned by the caller.
unsafe fn count_chain<T, M: GkChannelMemory>(mut node: *mut GkJobNode<T, M>) -> usize {
    let mut count = 0;
    while !node.is_null() {
        // Safety: forwarded from this function's contract.
        node = unsafe { (*node).next.load(Ordering::Relaxed) };
        count += 1;
    }
    count
}

// ==== Shared State Definition ====

/// State shared by the receiver and every sender. Allocated in the channel's memory and counted by [`GkSharedRef`].
struct GkShared<T, W: GkWaker, M: GkChannelMemory> {
    /// What the receiver sleeps with, and who may use it.
    wake: CachePadded<GkWakeSlot<W>>,
    /// Thread channels that have not been seen by the receiver yet; `closed()` once the receiver is gone.
    registry: CachePadded<AtomicPtr<GkThreadChannel<T, M>>>,
    /// Handles to this state: channel factories, senders and the receiver.
    refs: AtomicUsize,
    /// Live senders; the receiver reports `DISCONNECTED` when it reaches zero and the chains are empty.
    senders: AtomicUsize,
    /// Set first when the receiver is dropped. A hint (`Relaxed`) that refuses work early. What decides is the
    /// `closed()` marker in the registry and in each outbox.
    closed: AtomicBool,
    /// Set by `receiver()`; there is one receiver.
    receiver_taken: AtomicBool,
    /// Set by the first `sender()` of a `single_producer` channel.
    sender_taken: AtomicBool,
    config: GkTreiberChannelConfig,
    memory: M,
}

impl<T, W: GkWaker, M: GkChannelMemory> GkShared<T, W, M> {
    /// Adds `channel` to the registry. Returns false if the receiver is gone: nothing can reach `channel` then.
    ///
    /// # Safety
    /// `channel` must be valid, owned by the caller and in no list. Once registered, it stays valid until the
    /// registration is released ([`release`]).
    unsafe fn register(&self, channel: *mut GkThreadChannel<T, M>) -> bool {
        // A link of the registry is good for its address only: `take_registry` makes the pointer again from that.
        let _ = channel.expose_provenance();
        let backoff = Backoff::new();
        let mut head = self.registry.load(Ordering::Relaxed);
        // BRANCH: until registered, or the receiver took the registry for the last time. Relaxed is enough to know: the
        // marker is never replaced, and the channel was not published.
        while head != closed() {
            // Safety: the channel is ours until the CAS publishes it.
            unsafe { (*channel).outbox.deref().registry_next.store(head, Ordering::Relaxed) };
            #[cfg(all(test, not(gk_loom)))]
            registry_tests::before_registry_claim();
            // Release publishes the initialised channel to the receiver's Acquire swap.
            match self.registry.compare_exchange_weak(head, channel, Ordering::Release, Ordering::Relaxed) {
                Ok(_) => return true,
                // BRANCH: lost a race with another new sender, or with the receiver
                Err(current) => {
                    head = current;
                    backoff.spin();
                }
            }
        }
        false
    }

    /// Takes the newly registered thread channels, newest first, and leaves `replacement` (null or `closed()`).
    ///
    /// It makes every link of the taken list again from its address. A sender writes its link before its
    /// compare-and-swap, which compares addresses only: in between, the head it saw may be retired and freed, and a new
    /// channel at the same address become the head. The link then has the right address, but its pointer belongs to the
    /// freed allocation, and using it is undefined behaviour. The sender can't correct it, as the link is public once the
    /// swap succeeds. (The head itself comes out of the atomic with the pointer that was last stored, which is good.)
    #[inline]
    fn take_registry(&self, replacement: *mut GkThreadChannel<T, M>) -> *mut GkThreadChannel<T, M> {
        // Acquire pairs with the Release in `register`. Every registration is a read-modify-write of the head, so this
        // sees all the channels, not only the newest.
        let taken = self.registry.swap(replacement, Ordering::Acquire);
        let mut channel = taken;
        // BRANCH: one iteration per taken channel; none if the registry was empty or closed
        while !channel.is_null() && channel != closed() {
            // Safety: a taken channel is valid, and its link is the taker's now.
            let link = unsafe { &(*channel).outbox.deref().registry_next };
            // The address is of a live channel (or zero), and `register` exposed that channel's pointer.
            let next = ptr::with_exposed_provenance_mut(link.load(Ordering::Relaxed).addr());
            link.store(next, Ordering::Relaxed);
            channel = next;
        }
        taken
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> Drop for GkShared<T, W, M> {
    fn drop(&mut self) {
        let hook = self.wake.hook();
        // BRANCH: the receiver was taken
        if !hook.is_null() {
            // Safety: nothing else can reach the shared state any more; `receiver_with_waker` allocated the hook with the
            // waker's layout (or, for a zero-sized waker, took no memory).
            unsafe { free_value(&self.memory, hook) };
        }
        // The receiver's drop retires every channel and closes the registry. This is for a channel whose receiver was
        // never taken. Every sender is gone, so nobody else uses the registry.
        let mut channel = self.take_registry(closed());
        // BRANCH: one iteration per channel that the receiver never saw
        while !channel.is_null() && channel != closed() {
            // Safety: each registered channel is retired exactly once; read the link before releasing it.
            let next = unsafe { (*channel).outbox.deref().registry_next.load(Ordering::Relaxed) };
            unsafe { retire(channel) };
            channel = next;
        }
    }
}

/// A counted handle to the shared state, like `Arc` but allocated in, and freed to, the channel's memory.
struct GkSharedRef<T, W: GkWaker, M: GkChannelMemory> {
    ptr: NonNull<GkShared<T, W, M>>,
}

impl<T, W: GkWaker, M: GkChannelMemory> GkSharedRef<T, W, M> {
    /// Allocates the shared state with one handle (this one). `None` if the memory is exhausted.
    fn new(shared: GkShared<T, W, M>) -> Option<Self> {
        let memory = shared.memory.clone();
        let ptr = alloc_value(&memory, shared)?;
        // Safety: `alloc_value` never returns null.
        Some(Self { ptr: unsafe { NonNull::new_unchecked(ptr) } })
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> Clone for GkSharedRef<T, W, M> {
    #[inline]
    fn clone(&self) -> Self {
        // Relaxed: a new handle is made from a live one, which keeps the state alive.
        retained(self.refs.fetch_add(1, Ordering::Relaxed));
        Self { ptr: self.ptr }
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> Deref for GkSharedRef<T, W, M> {
    type Target = GkShared<T, W, M>;

    #[inline(always)]
    fn deref(&self) -> &GkShared<T, W, M> {
        // Safety: the state lives while a handle exists.
        unsafe { self.ptr.as_ref() }
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> Drop for GkSharedRef<T, W, M> {
    fn drop(&mut self) {
        // Release: our uses of the state happen before whoever frees it.
        // BRANCH: other handles remain
        if self.refs.fetch_sub(1, Ordering::Release) != 1 {
            return;
        }
        fence(Ordering::Acquire);
        // Safety: this was the last handle; the memory clone outlives the free.
        unsafe {
            let memory = self.ptr.as_ref().memory.clone();
            free_value(&memory, self.ptr.as_ptr());
        }
    }
}

/// The receiver is done with a thread channel: closes its outbox, drops what is left in it and releases the
/// registration. If a payload's `Drop` panics, the outbox is closed already and the registration is never released.
///
/// One swap takes the last chain and closes the outbox. Each push is before the swap, and its value is dropped here, or
/// after it, and then it is refused and its value handed back ([`submit`]). Nothing can be pushed and left behind.
///
/// # Safety
/// `channel` must be valid and registered, its list must be owned by the caller, and it must not be retired twice. The
/// receiver must be dropping, or must never have existed.
unsafe fn retire<T, M: GkChannelMemory>(channel: *const GkThreadChannel<T, M>) {
    // Safety: forwarded from this function's contract. The channel is valid until `release`, also if a payload's drop
    // drops its sender: the registration still holds a count.
    unsafe {
        // Acquire pairs with the pushes' Release compare-and-swap. Nothing is published, so there is no Release half.
        let outbox = &(*channel).outbox;
        let taken = outbox.head.swap(closed(), Ordering::Acquire);
        debug_assert!(taken != closed(), "a channel was retired twice");
        // BRANCH: a parked outbox holds no job
        drop_jobs(channel, if taken == parked() { ptr::null_mut() } else { taken });
        release(channel, 1);
    }
}

// ==== Channel Definition ====

/// Creates senders and the receiver of one channel.
///
/// - `W`: how the receiver sleeps and is woken ([`GkThreadWaker`] by default; see [`GkWaker`]).
/// - `M`: where the channel allocates ([`GkHeapMemory`] by default; see [`GkChannelMemory`] and
///   [`with_memory`](Self::with_memory)).
pub struct GkTreiberChannel<T, W: GkWaker = GkThreadWaker, M: GkChannelMemory = GkHeapMemory> {
    shared: GkSharedRef<T, W, M>,
}

// Safety: the factory only hands out senders and the receiver; the shared state is atomics, `W` and `M` are `Send + Sync`,
// and so is the task waker in a published cell.
unsafe impl<T: Send, W: GkWaker, M: GkChannelMemory> Send for GkTreiberChannel<T, W, M> {}
unsafe impl<T: Send, W: GkWaker, M: GkChannelMemory> Sync for GkTreiberChannel<T, W, M> {}

impl<T, W: GkWaker, M: GkChannelMemory> Clone for GkTreiberChannel<T, W, M> {
    fn clone(&self) -> Self {
        Self { shared: self.shared.clone() }
    }
}

impl<T: Send, W: GkWaker, M: GkChannelMemory + Default> Default for GkTreiberChannel<T, W, M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Send, W: GkWaker, M: GkChannelMemory + Default> GkTreiberChannel<T, W, M> {
    /// Creates an unbounded channel with the default configuration.
    pub fn new() -> Self {
        Self::with_memory(GkTreiberChannelConfig::DEFAULT, M::default()).expect("default memory allocates")
    }

    /// Creates a bounded channel with the default configuration: every sender owns exactly
    /// [`slab_nodes`](GkTreiberChannelConfig::slab_nodes) nodes and never allocates more. When all of them hold jobs the
    /// receiver has not taken yet, [`GkSender::send`] waits (spinning, then yielding) and [`GkSender::try_send`] returns
    /// `Full`. The bound is per sender, so the channel holds at most `senders * slab_nodes` jobs.
    pub fn new_bounded() -> Self {
        Self::with_memory(GkTreiberChannelConfig::DEFAULT.with_bounded(true), M::default()).expect("default memory allocates")
    }

    /// Creates a channel with `config`. Fails with `INVALID_CONFIG` (allocating nothing) if
    /// [`GkTreiberChannelConfig::validate`] rejects it.
    pub fn with_config(config: GkTreiberChannelConfig) -> Result<Self, GkTreiberChannelError> {
        Self::with_memory(config, M::default())
    }
}

impl<T: Send, W: GkWaker, M: GkChannelMemory> GkTreiberChannel<T, W, M> {
    /// Creates a channel whose every allocation (shared state, thread channels, slabs, heap nodes, task cells, the
    /// receiver's waker) comes from `memory`. Fails with `INVALID_CONFIG` if `config` is rejected and with `OUT_OF_MEMORY` if `memory` has
    /// no room; neither error allocates.
    pub fn with_memory(config: GkTreiberChannelConfig, memory: M) -> Result<Self, GkTreiberChannelError> {
        config.validate()?;
        let shared = GkSharedRef::new(GkShared {
            wake: CachePadded::new(GkWakeSlot::new()),
            registry: CachePadded::new(AtomicPtr::new(ptr::null_mut())),
            refs: AtomicUsize::new(1),
            senders: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            receiver_taken: AtomicBool::new(false),
            sender_taken: AtomicBool::new(false),
            config,
            memory,
        })
        .ok_or(GkTreiberChannelError::OUT_OF_MEMORY)?;
        Ok(Self { shared })
    }

    /// The configuration the channel was created with.
    pub fn config(&self) -> GkTreiberChannelConfig {
        self.shared.config
    }

    /// The memory the channel allocates from.
    pub fn memory(&self) -> &M {
        &self.shared.memory
    }

    /// Creates the sender of the calling thread: allocates its thread channel (one slab) and task cell, and registers
    /// it. Fails with `CLOSED` if the receiver is gone, `SENDER_TAKEN` on the second call of a `single_producer`
    /// channel, and `OUT_OF_MEMORY` if the memory has no room (nothing stays allocated).
    ///
    /// A sender is meant to be used by one thread at a time; it can be moved to another thread.
    pub fn sender(&self) -> Result<GkSender<T, W, M>, GkTreiberChannelError> {
        // BRANCH: no point registering with a receiver that is gone
        if self.shared.closed.load(Ordering::Relaxed) {
            return Err(GkTreiberChannelError::CLOSED);
        }
        let config = self.shared.config;
        // BRANCH: a single-producer channel has exactly one sender for its whole life
        if config.single_producer && self.shared.sender_taken.swap(true, Ordering::AcqRel) {
            return Err(GkTreiberChannelError::SENDER_TAKEN);
        }
        let sender = self.new_sender();
        // BRANCH: let a later call try again
        if sender.is_err() && config.single_producer {
            self.shared.sender_taken.store(false, Ordering::Release);
        }
        sender
    }

    /// Allocates and registers a sender; an error leaves nothing behind.
    fn new_sender(&self) -> Result<GkSender<T, W, M>, GkTreiberChannelError> {
        let GkTreiberChannelConfig { slab_nodes: nodes, grow_nodes, bounded, .. } = self.shared.config;
        let memory = &self.shared.memory;
        let channel = alloc_channel(memory, nodes).ok_or(GkTreiberChannelError::OUT_OF_MEMORY)?;
        let Some(cell) = alloc_value(memory, GkTaskCell::new()) else {
            // Safety: the channel was just allocated, and nothing else knows it.
            unsafe { free_channel(channel) };
            return Err(GkTreiberChannelError::OUT_OF_MEMORY);
        };
        // Counted first, so a receiver that knows the channel does not see a disconnect.
        self.shared.senders.fetch_add(1, Ordering::Relaxed);
        // Safety: the channel is initialised and ours; it stays valid until its counts are released.
        // BRANCH: the receiver was dropped meanwhile, and will not look at the registry again
        if !unsafe { self.shared.register(channel) } {
            self.shared.senders.fetch_sub(1, Ordering::Relaxed);
            // Safety: neither was published; the nodes hold no payload.
            unsafe {
                free_value(memory, cell);
                free_channel(channel);
            }
            return Err(GkTreiberChannelError::CLOSED);
        }
        Ok(GkSender {
            channel,
            local: ptr::null_mut(),
            // Safety: the channel was just allocated and is ours. With `nodes == 0` the slab pointer is dangling and is
            // never read (`fresh_left == 0`).
            fresh: unsafe { (*channel).slab },
            fresh_left: nodes,
            // Safety: `alloc_value` never returns null.
            cell: unsafe { NonNull::new_unchecked(cell) },
            allocated: nodes,
            grow_nodes,
            bounded,
            shared: self.shared.clone(),
            _not_sync: PhantomData,
        })
    }

    /// Takes the single receiver, with a default waker. See [`receiver_with_waker`](Self::receiver_with_waker).
    pub fn receiver(&self) -> Result<GkReceiver<T, W, M>, GkTreiberChannelError>
    where
        W: Default,
    {
        self.receiver_with_waker(W::default())
    }

    /// Takes the single receiver, which sleeps and is woken with `waker`. Fails with `RECEIVER_TAKEN` if it was taken
    /// already, and with `OUT_OF_MEMORY` if the memory has no room for the waker and the receiver's task cell (the
    /// receiver can be taken again).
    pub fn receiver_with_waker(&self, waker: W) -> Result<GkReceiver<T, W, M>, GkTreiberChannelError> {
        // BRANCH: only one receiver may exist
        if self.shared.receiver_taken.swap(true, Ordering::AcqRel) {
            return Err(GkTreiberChannelError::RECEIVER_TAKEN);
        }
        // Everything the receiver sleeps with, for its whole life, so sleeping never allocates. The waker moves into its
        // block only once there is one: after a failure it is dropped as this call returns, when everything is undone, so
        // a drop that panics leaves nothing behind.
        let memory = &self.shared.memory;
        let cell = alloc_value(memory, GkTaskCell::new());
        let hook = cell.and_then(|_| match Layout::new::<W>() {
            // BRANCH: a zero-sized waker takes no memory, and the memory is never asked for zero bytes; any aligned
            // address holds it. `free_value` skips the memory for it in the same way.
            layout if layout.size() == 0 => Some(NonNull::<W>::dangling().cast()),
            layout => memory.allocate(layout),
        });
        let (Some(cell), Some(hook)) = (cell, hook) else {
            if let Some(cell) = cell {
                // Safety: the cell was just allocated and nothing else knows it.
                unsafe { free_value(memory, cell) };
            }
            self.shared.receiver_taken.store(false, Ordering::Release);
            return Err(GkTreiberChannelError::OUT_OF_MEMORY);
        };
        let hook = hook.as_ptr().cast::<W>();
        // Safety: fresh memory for one `W`. The hook is then freed only when the shared state is dropped.
        unsafe {
            hook.write(waker);
            self.shared.wake.set_hook(hook);
        }
        let config = self.shared.config;
        Ok(GkReceiver {
            head: ptr::null_mut(),
            cursor: ptr::null_mut(),
            cursor_prev: ptr::null_mut(),
            returns: GkReturnBatch::EMPTY,
            channels: ptr::null_mut(),
            single: config.single_producer,
            lifo: config.lifo,
            chain_len: 0,
            pace: Backoff::new(),
            cell: NonNull::new(cell),
            published: false,
            return_batch: config.return_batch,
            spin_polls: config.spin_polls,
            shared: self.shared.clone(),
            _not_sync: PhantomData,
        })
    }
}

// ==== Sender Definition ====

/// The producing end owned by one thread. Dropping it ends the thread channel; jobs still in flight are delivered.
pub struct GkSender<T, W: GkWaker = GkThreadWaker, M: GkChannelMemory = GkHeapMemory> {
    channel: *const GkThreadChannel<T, M>,
    /// Empty nodes ready to fill; only this sender touches them.
    local: *mut GkJobNode<T, M>,
    /// Nodes this sender never used: `fresh_left` of them, from `fresh` on, in the slab or in the chunk grown last.
    /// Their memory is untouched until they are handed out, one at a time, before the inbox is looked at.
    fresh: *mut GkJobNode<T, M>,
    fresh_left: usize,
    /// This sender's own task cell, swapped for the receiver's when it wakes a task (see [`wake_slot`]).
    cell: NonNull<GkTaskCell>,
    /// Nodes this thread channel owns (slab + chunks), at home or away.
    allocated: usize,
    /// Copied from the config so the send path does not reach into the shared state for them.
    grow_nodes: usize,
    bounded: bool,
    shared: GkSharedRef<T, W, M>,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

// Safety: the sender can move to another thread as a whole (the local chain moves with it, and so does the task cell, which
// holds at most a `Waker`, which is `Send`); `Cell` in the marker keeps it !Sync.
unsafe impl<T: Send, W: GkWaker, M: GkChannelMemory> Send for GkSender<T, W, M> {}

impl<T: Send, W: GkWaker, M: GkChannelMemory> GkSender<T, W, M> {
    /// Submits `value` to the receiver. Hands the value back if the receiver is gone; what `Ok` means is described at
    /// [`try_send`](Self::try_send). On a bounded channel it first waits for an empty node if every node of this sender
    /// holds a job the receiver has not taken yet.
    pub fn send(&mut self, mut value: T) -> Result<(), T> {
        // BRANCH: one try is the common case; the backoff is only built when the bounded channel is full
        match self.try_send(value) {
            Ok(()) => return Ok(()),
            Err(GkTrySendError::Closed(back)) => return Err(back),
            Err(GkTrySendError::Full(back)) => value = back,
        }
        let backoff = Backoff::new();
        loop {
            snooze(&backoff);
            match self.try_send(value) {
                // BRANCH: an empty node came home
                Ok(()) => return Ok(()),
                // BRANCH: the receiver is gone
                Err(GkTrySendError::Closed(back)) => return Err(back),
                // BRANCH: still full; wait for the receiver to take a job
                Err(GkTrySendError::Full(back)) => value = back,
            }
        }
    }

    /// Submits `value` without waiting. Fails with `Full` on a bounded channel whose nodes are all in flight, or when the
    /// channel's memory has no room for another node, and with `Closed` if the receiver is gone.
    ///
    /// `Ok` means that the receiver takes the value or, if it is being dropped, drops it: once this call and the
    /// receiver's drop have both returned, the value was received or dropped, even while this sender lives. (`Ok` does
    /// not mean that the value was received, and a value's `Drop` that panics leaks others, see "Closing" in the
    /// [module docs](crate::treiber_channel).) An error hands the value back, and the channel never drops it. A value
    /// that is sent while no receiver was ever taken waits for one, or for the last handle of the channel to be
    /// dropped.
    ///
    /// The send that finds the receiver asleep wakes it ([`GkWaker::unpark`], or the task's waker), on this thread. If
    /// that panics, the panic leaves this call, but the value was sent, and the channel goes on working.
    #[inline(always)]
    pub fn try_send(&mut self, value: T) -> Result<(), GkTrySendError<T>> {
        // BRANCH: the receiver is gone. This only saves work: a receiver dropped after this look closes the outbox, and
        // `submit` finds that out.
        if self.shared.closed.load(Ordering::Relaxed) {
            return Err(GkTrySendError::Closed(value));
        }
        let node = self.local;
        // BRANCH: a node that came home is the common case; then one never used; else the inbox, or grow
        let node = if !node.is_null() {
            // Safety: local nodes are valid and owned by this sender.
            self.local = unsafe { (*node).next.load(Ordering::Relaxed) };
            node
        } else if let Some(node) = self.take_fresh() {
            node
        } else {
            match self.take_node_slow() {
                Some(node) => node,
                // BRANCH: a bounded channel with no empty node
                None => return Err(GkTrySendError::Full(value)),
            }
        };
        // Safety: the node is ours and its payload is uninitialised; the channel lives at least as long as this sender.
        let replaced = unsafe {
            (*node).payload.write(value);
            let outbox = &(*self.channel).outbox;
            submit(&outbox.head, node)
        };
        // BRANCH: the push replaced the parked marker, once per sleep of the receiver, or it was refused
        if is_state(replaced) {
            return self.submitted_to_state(replaced, node);
        }
        Ok(())
    }

    /// The rest of a send whose outbox was in `state`: parked (`node` was pushed, and the receiver may be asleep) or
    /// closed (it was not, and stays ours).
    #[cold]
    fn submitted_to_state(&mut self, state: *mut GkJobNode<T, M>, node: *mut GkJobNode<T, M>) -> Result<(), GkTrySendError<T>> {
        // BRANCH: the receiver is gone, so take the value back out and keep the node
        if state == closed() {
            // Safety: the node was not published. It is ours and holds the payload, which is read once here; its place
            // is uninitialised from now on, as in every local node.
            let value = unsafe {
                (*node).next.store(self.local, Ordering::Relaxed);
                (*node).payload.assume_init_read()
            };
            self.local = node;
            return Err(GkTrySendError::Closed(value));
        }
        // Safety: the cell is this sender's own.
        unsafe { self.shared.wake.wake(&mut self.cell) };
        Ok(())
    }

    /// Number of nodes this thread channel owns (the slab plus the chunks it grew into).
    pub fn allocated(&self) -> usize {
        self.allocated
    }

    /// A node this sender never used, if one is left. Its link is written here; its payload stays uninitialised.
    #[inline(always)]
    fn take_fresh(&mut self) -> Option<*mut GkJobNode<T, M>> {
        // BRANCH: the slab and the last chunk are used up
        if self.fresh_left == 0 {
            return None;
        }
        let node = self.fresh;
        // Safety: `fresh_left` nodes from `fresh` on lie in one block of this thread channel and were never handed
        // out, so the node is ours and `add(1)` stays in the block or one past its end.
        unsafe {
            (&raw mut (*node).next).write(Link::new(ptr::null_mut()));
            self.fresh = node.add(1);
        }
        self.fresh_left -= 1;
        Some(node)
    }

    /// `local` and the fresh nodes are used up: take the whole inbox, else grow (unbounded only).
    #[inline(never)]
    fn take_node_slow(&mut self) -> Option<*mut GkJobNode<T, M>> {
        self.refill_local();
        let node = self.local;
        // BRANCH: empty nodes came home
        if !node.is_null() {
            // Safety: local nodes are valid and owned by this sender.
            self.local = unsafe { (*node).next.load(Ordering::Relaxed) };
            return Some(node);
        }
        // BRANCH: a bounded channel never allocates
        if self.bounded {
            return None;
        }
        // BRANCH: the memory is exhausted; like a full bounded channel, wait for a node to come home
        self.grow()?;
        self.take_fresh()
    }

    /// Adds a chunk of `grow_nodes` nodes (one allocation), which become the fresh nodes, or returns `None` if the
    /// memory is exhausted. Called only when `local`, the fresh nodes and the inbox are empty, so no fresh node is lost.
    #[cold]
    fn grow(&mut self) -> Option<()> {
        let len = self.grow_nodes;
        let (layout, _) = chunk_layout::<T, M>(len)?;
        let chunk = self.shared.memory.allocate(layout)?.as_ptr().cast::<GkChunk>();
        // Safety: the channel lives at least as long as this sender, and only the owner changes its chunk list.
        let chunks = unsafe { &(*self.channel).chunks };
        // Safety: fresh memory for the header and `len` nodes.
        unsafe { chunk.write(GkChunk { next: chunks.load(Ordering::Relaxed), len, home: 0 }) };
        chunks.store(chunk, Ordering::Relaxed);
        self.allocated += len;
        // The nodes stay unwritten until `take_fresh` hands them out.
        self.fresh = chunk_nodes::<T, M>(chunk);
        self.fresh_left = len;
        Some(())
    }

    /// Frees the chunks this sender grew into whose nodes are all at home (not sent, or sent and received), and
    /// returns how many nodes that freed. The slab is never freed. Costs a walk of the nodes at home; call it when a
    /// burst is over, not on the hot path.
    pub fn shrink(&mut self) -> usize {
        // Safety: the channel lives at least as long as this sender, and only the owner changes its chunk list.
        let chunks = unsafe { &(*self.channel).chunks };
        let first = chunks.load(Ordering::Relaxed);
        // BRANCH: nothing was grown
        if first.is_null() {
            return 0;
        }
        // Every node at home goes to `local`, so the count per chunk below is complete.
        // Safety: the channel lives at least as long as this sender; the swapped chain is ours.
        let returned = unsafe { (*self.channel).inbox.swap(ptr::null_mut(), Ordering::Acquire) };
        let mut node = returned;
        while !node.is_null() {
            // Safety: the swapped chain is ours.
            let next = unsafe { (*node).next.load(Ordering::Relaxed) };
            unsafe { (*node).next.store(self.local, Ordering::Relaxed) };
            self.local = node;
            node = next;
        }
        // Safety (this block): the chunk list and the local chain belong to this sender.
        unsafe {
            let mut chunk = first;
            while !chunk.is_null() {
                (*chunk).home = 0;
                chunk = (*chunk).next;
            }
            // The nodes never used are at home too. They are in one block: a chunk, or the slab (which is never freed).
            // `fresh` is looked up only while `fresh_left > 0`: one past the end of a block may be the first address of
            // another.
            let fresh_chunk = if self.fresh_left == 0 { ptr::null_mut() } else { Self::chunk_of(first, ptr::null_mut(), self.fresh) };
            // BRANCH: the fresh nodes are in a chunk
            if !fresh_chunk.is_null() {
                (*fresh_chunk).home += self.fresh_left;
            }
            let mut hint = ptr::null_mut();
            let mut node = self.local;
            while !node.is_null() {
                hint = Self::chunk_of(first, hint, node);
                // BRANCH: slab nodes belong to no chunk
                if !hint.is_null() {
                    (*hint).home += 1;
                }
                node = (*node).next.load(Ordering::Relaxed);
            }
            // Keep only the nodes of chunks that stay.
            let (mut kept, mut node) = (ptr::null_mut(), self.local);
            hint = ptr::null_mut();
            while !node.is_null() {
                let next = (*node).next.load(Ordering::Relaxed);
                hint = Self::chunk_of(first, hint, node);
                // BRANCH: drop nodes of chunks that are entirely at home
                if hint.is_null() || (*hint).home != (*hint).len {
                    (*node).next.store(kept, Ordering::Relaxed);
                    kept = node;
                }
                node = next;
            }
            self.local = kept;
            // The loop below frees the chunk of the fresh nodes if all its nodes are at home.
            let fresh_freed = !fresh_chunk.is_null() && (*fresh_chunk).home == (*fresh_chunk).len;
            // Unlink and free the chunks that are entirely at home.
            let (mut freed, mut link, mut chunk) = (0, chunks.as_ptr(), first);
            while !chunk.is_null() {
                let next = (*chunk).next;
                // BRANCH: free a chunk with every node at home, keep the others
                if (*chunk).home == (*chunk).len {
                    *link = next;
                    freed += (*chunk).len;
                    free_chunk::<T, M>(&self.shared.memory, chunk, (*chunk).len);
                } else {
                    link = &raw mut (*chunk).next;
                }
                chunk = next;
            }
            // BRANCH: the chunk of the fresh nodes was freed, so `fresh` points into freed memory
            if fresh_freed {
                self.fresh_left = 0;
            }
            self.allocated -= freed;
            freed
        }
    }

    /// The chunk `node` belongs to (null for a slab node), trying `hint` first: neighbours in the list are usually
    /// neighbours in memory.
    ///
    /// # Safety
    /// `first` must be the sender's chunk list and `hint` null or one of its chunks.
    unsafe fn chunk_of(first: *mut GkChunk, hint: *mut GkChunk, node: *mut GkJobNode<T, M>) -> *mut GkChunk {
        let contains = |chunk: *mut GkChunk| {
            let start = chunk_nodes::<T, M>(chunk);
            // Safety: forwarded from this function's contract.
            let end = start.wrapping_add(unsafe { (*chunk).len });
            start <= node && node < end
        };
        // BRANCH: same chunk as the previous node is the common case
        if !hint.is_null() && contains(hint) {
            return hint;
        }
        let mut chunk = first;
        while !chunk.is_null() {
            if contains(chunk) {
                return chunk;
            }
            // Safety: forwarded from this function's contract.
            chunk = unsafe { (*chunk).next };
        }
        ptr::null_mut()
    }

    /// Moves the inbox into `local` (which is empty). Order does not matter, so the swapped chain simply becomes `local`.
    #[inline]
    fn refill_local(&mut self) {
        // Safety: the channel lives at least as long as this sender.
        let inbox = unsafe { &(*self.channel).inbox };
        // BRANCH: an empty inbox is only read, so the receiver keeps the cache line
        if inbox.load(Ordering::Relaxed).is_null() {
            return;
        }
        // Acquire pairs with the receiver's Release CAS in `return_chain`.
        self.local = inbox.swap(ptr::null_mut(), Ordering::Acquire);
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> Drop for GkSender<T, W, M> {
    fn drop(&mut self) {
        let channel = self.channel;
        // Count the nodes that are home (they are freed with the channel, slab and chunks alike); the fresh ones are home too.
        // Safety: the local chain is ours.
        let mut home = unsafe { count_chain(self.local) } + self.fresh_left;
        // Closing the inbox: from now on a returning batch sees `orphan()` and releases counts instead.
        // Safety: the channel is valid; this sender is its owner, so the swapped chain is ours.
        home += unsafe { count_chain((*channel).inbox.swap(orphan(), Ordering::AcqRel)) };
        // Release: a receiver that sees the flag also sees every push before it. What is left in the outbox is the
        // receiver's, also if it is being dropped: it knows this channel until it has taken the last jobs.
        // Safety: the channel is valid.
        let outbox = unsafe { &(*channel).outbox };
        outbox.gone.store(true, Ordering::Release);
        // Nodes away from home each owe one count, and so does the receiver's registration.
        let owed = (self.allocated - home) as isize + 1;
        // Safety: the channel is valid until the count reaches zero.
        let now = unsafe { (*channel).pending.fetch_add(owed, Ordering::AcqRel) } + owed;
        // BRANCH: everything was already returned
        if now == 0 {
            // Safety: nothing else can reach the channel.
            unsafe { free_channel(channel) };
        }
        // Let the receiver notice the disconnect. Release: whoever sees zero also sees every sender's last push. The
        // fence in `wake` orders this against the receiver's last look before it sleeps.
        self.shared.senders.fetch_sub(1, Ordering::Release);
        // The wake-up may panic; give the cell back first.
        let mut panics = GkFirstPanic::default();
        // Safety: the cell is this sender's own.
        panics.run(|| unsafe { self.shared.wake.wake(&mut self.cell) });
        // Safety: the cell in our hands came from `alloc_value` (every cell of the channel did), nobody else can reach
        // it, and it is not used again.
        unsafe { free_value(&self.shared.memory, self.cell.as_ptr()) };
        panics.resume();
    }
}

// ==== Receiver Definition ====

/// The emptied part of the current chain, waiting to go home together. A chain is one producer's nodes, already linked
/// in pop order, so the batch is just a slice of it: `first` up to the node popped last, `count` nodes. Nothing is
/// written to a node until the batch goes home, when the last node's `next` is pointed at the inbox.
struct GkReturnBatch<T, M: GkChannelMemory> {
    /// The producer the current chain came from.
    channel: *const GkThreadChannel<T, M>,
    /// First node popped since the last return; the receiver's `head` is the node after the batch.
    first: *mut GkJobNode<T, M>,
    count: usize,
}

impl<T, M: GkChannelMemory> GkReturnBatch<T, M> {
    const EMPTY: Self = Self { channel: ptr::null(), first: ptr::null_mut(), count: 0 };
}

/// The consuming end. Takes jobs from every thread channel; there is one per channel.
///
/// Blocking receive ([`recv`](Self::recv), [`recv_timeout`](Self::recv_timeout)) sleeps with the waker `W`. With a
/// [`GkAsyncWaker`] such as [`GkTaskWaker`](crate::GkTaskWaker), [`poll_recv`](Self::poll_recv) and
/// [`recv_async`](Self::recv_async) receive from async code on any executor.
///
/// Dropping it closes the channel, for good, and drops every value that was sent and not received. Sends that overlap
/// the drop either have their value dropped by it or hand it back (see "Closing" in the [module docs](self)).
pub struct GkReceiver<T, W: GkWaker = GkThreadWaker, M: GkChannelMemory = GkHeapMemory> {
    /// The jobs of the one outbox taken last, not handed out yet: `head` is next. A poll runs only once it is empty.
    head: *mut GkJobNode<T, M>,
    /// Where the lap over the senders stands: the next sender to poll (null at the end of the list) and the one before
    /// it (null at the front), needed to unlink a retired sender.
    cursor: *mut GkThreadChannel<T, M>,
    cursor_prev: *mut GkThreadChannel<T, M>,
    /// Emptied nodes on their way home. Never holds anything while `head` is null, so an idle receiver strands no node.
    returns: GkReturnBatch<T, M>,
    /// Thread channels seen so far, linked through `registry_next` (no allocation to track them). In a
    /// `single_producer` channel it holds at most the one sender's channel, polled without walking or re-checking the
    /// registry.
    channels: *mut GkThreadChannel<T, M>,
    /// The channel is `single_producer`.
    single: bool,
    /// The channel is `lifo`: chains are handed out as taken, without the reverse.
    lifo: bool,
    /// Jobs handed out from the chain taken last.
    chain_len: usize,
    /// `lifo` only: grows while the chains stay short (the receiver is caught up with the producers) and paces the next
    /// take so a batch can build up; reset by a long chain or an idle lap.
    pace: Backoff,
    /// The receiver's own task cell; `None` only while it is published (see [`wake_slot`]).
    cell: Option<NonNull<GkTaskCell>>,
    /// Something is published in the wake slot: `poll_recv` returned `Pending`, or a waker's `park` panicked. Taken
    /// back by the next receive that may sleep, and by the drop.
    published: bool,
    return_batch: usize,
    spin_polls: usize,
    shared: GkSharedRef<T, W, M>,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

// Safety: the receiver moves as a whole; the raw pointers are thread channels, nodes and a task cell (as for the sender)
// that it owns or that are safe to use from any thread.
unsafe impl<T: Send, W: GkWaker, M: GkChannelMemory> Send for GkReceiver<T, W, M> {}

impl<T: Send, W: GkWaker, M: GkChannelMemory> GkReceiver<T, W, M> {
    /// Waits for the next job and takes ownership of its value. Fails with `DISCONNECTED` once every sender is gone
    /// and nothing is left.
    ///
    /// It sleeps with [`GkWaker::park`]. While a sender is still inside [`GkWaker::unpark`] from an earlier sleep, the
    /// waker can't be prepared for a new one: until it returns, or panics, this call looks for jobs and the disconnect
    /// in a loop (spinning, then yielding) instead of sleeping.
    pub fn recv(&mut self) -> Result<T, GkTreiberChannelError> {
        self.recv_until(None)
    }

    /// Like [`recv`](Self::recv) but gives up with `TIMEOUT` after `timeout`, also while it can't sleep. (A custom
    /// [`GkWaker::park`] must keep to the timeout it is given.) A timeout too long for the clock to add
    /// (`Duration::MAX`) waits without a limit.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<T, GkTreiberChannelError> {
        // A timeout the clock cannot add is no deadline at all.
        self.recv_until(Instant::now().checked_add(timeout))
    }

    /// The next job's value if one is ready.
    #[inline]
    pub fn try_recv(&mut self) -> Option<T> {
        // BRANCH: take from the current chain first, then look for the next sender with jobs
        if let Some(value) = self.pop() {
            return Some(value);
        }
        // BRANCH: a lap found nothing
        if !self.poll() {
            return None;
        }
        self.pop()
    }

    fn recv_until(&mut self, deadline: Option<Instant>) -> Result<T, GkTreiberChannelError> {
        self.unpublish();
        let hook_wait = Backoff::new();
        loop {
            // BRANCH: a job is ready
            if let Some(value) = self.pop() {
                return Ok(value);
            }
            // BRANCH: the outboxes had new jobs
            if self.poll() {
                continue;
            }
            // BRANCH: no senders left; the poll below sees everything they pushed before dropping
            if self.shared.senders.load(Ordering::Acquire) == 0 {
                // BRANCH: one more lap; a job means more may follow, so go round again
                if self.poll() {
                    continue;
                }
                return Err(GkTreiberChannelError::DISCONNECTED);
            }
            // Spin first: a producer that is about to send is answered without the cost of a sleep and a wakeup.
            // BRANCH: one look per iteration; `Backoff::spin` waits longer after each look (up to 64 spin hints)
            let backoff = Backoff::new();
            let mut found = false;
            for _ in 0..self.spin_polls {
                backoff.spin();
                if self.poll() {
                    found = true;
                    break;
                }
            }
            // BRANCH: the spin found jobs
            if found {
                continue;
            }
            // BRANCH: out of time (only `recv_timeout` has a deadline)
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(GkTreiberChannelError::TIMEOUT);
            }
            // Park: publish the waker, then mark the outboxes, so a producer either sees the waker or we see its job.
            // BRANCH: a producer is still inside `unpark`, so the waker can't be prepared and we can't park; look at
            // everything again
            if !self.shared.wake.announce_hook(W::prepare) {
                snooze(&hook_wait);
                continue;
            }
            self.published = true;
            hook_wait.reset();
            // BRANCH: a job or a disconnect arrived while announcing
            if self.mark_parked() || self.shared.senders.load(Ordering::Acquire) == 0 {
                self.unpublish();
                continue;
            }
            let timeout = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            // Safety: the hook lives as long as the shared state, and nobody changes it until we announce it again. A
            // producer may be calling `unpark` on it at the same time, which `&self` allows. If `park` panics, the next
            // receive, or the drop, takes the publication back.
            unsafe { (*self.shared.wake.hook()).park(timeout) };
            self.unpublish();
        }
    }
}

impl<T: Send, W: GkAsyncWaker, M: GkChannelMemory> GkReceiver<T, W, M> {
    /// Async receive: the next value, `Pending` (waking the task of `cx` when a sender pushes) if there is none yet, or
    /// `DISCONNECTED` once every sender is gone and nothing is left.
    ///
    /// Never blocks the thread and never waits for a sender's wake-up, whatever the senders are doing. A sender may still
    /// be waking the task of an earlier poll, inside [`GkWaker::unpark`], for any time, or it may have panicked there. This
    /// call returns all the same, and the next send wakes the task of `cx`, not an earlier one. While that `unpark` is
    /// still running, the channel can't call [`GkAsyncWaker::register`], so it keeps a clone of the task's waker and
    /// the next sender wakes the task directly, without `unpark`. Neither way allocates (apart from what cloning a
    /// [`Waker`](std::task::Waker) does).
    ///
    /// The one wait left is the memory's own. A poll can give the memory of a dropped sender back, through
    /// [`GkChannelMemory::deallocate`]. [`GkRegionMemory`](crate::GkRegionMemory) takes the region's spin lock for that,
    /// and a sender holds the same lock, for a few instructions, while it is created, grows or is dropped: if it is
    /// descheduled just there, the poll spins until it runs again. The heap memory has no such lock of its own.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, GkTreiberChannelError>> {
        self.unpublish();
        loop {
            // BRANCH: a job is ready
            if let Some(value) = self.pop() {
                return Poll::Ready(Ok(value));
            }
            // BRANCH: the outboxes had new jobs
            if self.poll() {
                continue;
            }
            // BRANCH: no senders left
            if self.shared.senders.load(Ordering::Acquire) == 0 {
                // BRANCH: one more lap; a job means more may follow, so go round again
                if self.poll() {
                    continue;
                }
                return Poll::Ready(Err(GkTreiberChannelError::DISCONNECTED));
            }
            // Register the task, publish, mark the outboxes: a producer either sees the waker or we see its job.
            // BRANCH: a producer is still inside `unpark` and may use the hook for any time, so publish the task itself
            if !self.shared.wake.announce_hook(|hook| hook.register(cx.waker())) {
                // Safety: nothing is published, so the cell is the receiver's own.
                unsafe { self.shared.wake.announce_task(&mut self.cell, cx.waker()) };
            }
            self.published = true;
            // BRANCH: a job or a disconnect arrived while registering
            if self.mark_parked() || self.shared.senders.load(Ordering::Acquire) == 0 {
                self.unpublish();
                continue;
            }
            return Poll::Pending;
        }
    }

    /// Async receive as a future: `receiver.recv_async().await`.
    pub fn recv_async(&mut self) -> GkRecvFuture<'_, T, W, M> {
        GkRecvFuture { receiver: self }
    }
}

/// The future of [`GkReceiver::recv_async`].
pub struct GkRecvFuture<'a, T, W: GkAsyncWaker, M: GkChannelMemory> {
    receiver: &'a mut GkReceiver<T, W, M>,
}

impl<T: Send, W: GkAsyncWaker, M: GkChannelMemory> Future for GkRecvFuture<'_, T, W, M> {
    type Output = Result<T, GkTreiberChannelError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().receiver.poll_recv(cx)
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> GkReceiver<T, W, M> {
    /// Takes back what is published, if a sender has not claimed it. If one has, its wake-up already happened (or is in
    /// flight).
    #[inline(always)]
    fn unpublish(&mut self) {
        // BRANCH: after a sleep that was announced
        if self.published {
            self.retract();
        }
    }

    #[cold]
    fn retract(&mut self) {
        self.published = false;
        // Safety: `cell` is the one the task was announced with, if it was. Dropping the returned task runs user code,
        // after everything here is done.
        drop(unsafe { self.shared.wake.retract(&mut self.cell) });
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> GkReceiver<T, W, M> {
    /// Moves the next value out of its node. The node goes home with its batch: every `return_batch` pops, and when the
    /// chain runs out, so an idle receiver holds no node. Order within a batch is whatever the chain's is.
    #[inline(always)]
    fn pop(&mut self) -> Option<T> {
        let node = self.head;
        // BRANCH: nothing pending
        if node.is_null() {
            return None;
        }
        // Safety: chain nodes are valid, owned by this receiver and hold a payload, which is read once here.
        let (next, value) = unsafe { ((*node).next.load(Ordering::Relaxed), ptr::read((*node).payload.as_ptr())) };
        self.head = next;
        self.chain_len += 1;
        self.returns.count += 1;
        // BRANCH: a full batch, or the chain ran out; send `first ..= node` home
        if self.returns.count >= self.return_batch || next.is_null() {
            self.flush_returns(node);
            self.returns.first = next;
        }
        Some(value)
    }

    /// Sends the return batch, `first ..= last`, home with one compare-and-swap. `last` is the node popped last; its
    /// `next` (already read) is repointed at the inbox.
    #[inline]
    fn flush_returns(&mut self, last: *mut GkJobNode<T, M>) {
        let batch = &self.returns;
        // Safety: the batch is a valid chain of empty nodes of `batch.channel`, owned by this receiver.
        unsafe { return_chain(batch.channel, batch.first, last, batch.count) };
        self.returns.count = 0;
    }

    /// Makes the next sender's jobs the current chain, one sender per call, in laps over the senders. Called only when
    /// the current chain is empty. Takes one outbox with one swap (an empty one costs a load), reverses it unless
    /// `lifo` (FIFO per producer), and moves on to the next sender. At the end of the list it starts a new lap and picks
    /// up newly registered senders. Returns false only after a whole lap, done within this call, found nothing, so a
    /// false is a full look at every outbox (the parking handshake relies on it). Releases the thread channels whose
    /// owner is gone.
    fn poll(&mut self) -> bool {
        debug_assert!(self.head.is_null());
        // BRANCH: lifo paces itself: a short chain means the receiver is caught up and would take tiny chains in
        // lock-step with a producer (each take moves the outbox line between cores); wait a little, growing up to
        // `Backoff`'s spin limit, so the producers get ahead. A long chain or an idle lap resets the wait.
        if self.lifo {
            let len = core::mem::take(&mut self.chain_len);
            if len == 0 || len >= GK_LIFO_SHORT_CHAIN {
                self.pace.reset();
            } else {
                self.pace.spin();
            }
        }
        let mut lapped = false;
        loop {
            // BRANCH: end of the list; start a new lap, or stop after one whole lap found nothing
            if self.cursor.is_null() {
                if lapped {
                    return false;
                }
                lapped = true;
                // BRANCH: a single-producer channel stops looking at the registry once it has its one sender
                if !(self.single && !self.channels.is_null()) {
                    self.absorb_registry();
                }
                self.cursor = self.channels;
                self.cursor_prev = ptr::null_mut();
                // BRANCH: no senders at all
                if self.cursor.is_null() {
                    return false;
                }
            }
            let channel = self.cursor;
            // Safety: registered channels are valid until their registration is released below.
            let (next, taken, retired) = unsafe {
                let next = (*channel).outbox.deref().registry_next.load(Ordering::Relaxed);
                let outbox = &(*channel).outbox;
                let mut taken = take_outbox(&outbox.head);
                // Only an empty outbox needs the owner check (same cache line as the head). If the owner is gone, its
                // last push happened before the flag, so one more reap takes everything that will ever come.
                // BRANCH: the owner is gone and the outbox is empty for good
                let retired = taken.is_null() && outbox.gone.load(Ordering::Acquire);
                if retired {
                    taken = take_outbox(&outbox.head);
                }
                (next, taken, retired)
            };
            if retired {
                // BRANCH: unlink the channel from the private list
                if self.cursor_prev.is_null() {
                    self.channels = next;
                } else {
                    // Safety: `cursor_prev` is registered and owned by this list.
                    unsafe { (*self.cursor_prev).outbox.deref().registry_next.store(next, Ordering::Relaxed) };
                }
                // Safety: released once; the jobs just taken keep the channel alive through `pending`.
                unsafe { release(channel, 1) };
            } else {
                self.cursor_prev = channel;
            }
            self.cursor = next;
            // BRANCH: this sender had jobs; they become the current chain
            if !taken.is_null() {
                // BRANCH: lifo hands the chain out as it is (newest first); otherwise reverse it to oldest first
                self.head = if self.lifo { taken } else { crate::treiber_stack::reverse_chain(taken).0 };
                // The return batch starts at the chain's head (nothing is pending from the previous chain).
                self.returns = GkReturnBatch { channel, first: self.head, count: 0 };
                return true;
            }
        }
    }

    /// Marks every empty outbox parked, before sleeping: the next push into it wakes the receiver. Call after publishing
    /// the waker (which ends with a `SeqCst` fence), right after a `poll` that found nothing. Returns true if an outbox
    /// holds jobs: the receiver must not sleep. An outbox that is still parked from an earlier sleep is left as it is
    /// (its owner has not pushed since), so idle senders cost nothing here; only those that pushed since the last sleep
    /// take a CAS.
    #[cold]
    fn mark_parked(&mut self) -> bool {
        // The lap is over (a false `poll`), so the private list can change at its front.
        debug_assert!(self.head.is_null() && self.cursor.is_null());
        // Senders registered after the fence start parked; those registered before it are absorbed here.
        self.absorb_registry();
        let mut channel = self.channels;
        // BRANCH: one iteration per known sender
        while !channel.is_null() {
            // Safety: registered channels are valid until the receiver releases them, which only `poll` does.
            let outbox = unsafe { &(*channel).outbox };
            let head = &outbox.head;
            let current = head.load(Ordering::Relaxed);
            // Relaxed: the fences order the marking against the pushes (see `wake_slot`).
            // BRANCH: an empty outbox, marked unless a push lands first; a parked one is skipped; jobs stop the sleep
            if current.is_null() {
                if head.compare_exchange(ptr::null_mut(), parked(), Ordering::Relaxed, Ordering::Relaxed).is_err() {
                    return true;
                }
            } else if current != parked() {
                return true;
            }
            // Safety: as above.
            channel = unsafe { (*channel).outbox.deref().registry_next.load(Ordering::Relaxed) };
        }
        false
    }

    /// Moves newly registered thread channels to the front of the private list.
    #[inline]
    fn absorb_registry(&mut self) {
        // BRANCH: nothing new is the common case, and costs one load
        if !self.shared.registry.load(Ordering::Relaxed).is_null() {
            self.absorb(ptr::null_mut());
        }
    }

    /// Takes the registry, leaves `replacement` there, and moves what it held to the front of the private list.
    fn absorb(&mut self, replacement: *mut GkThreadChannel<T, M>) {
        let fresh = self.shared.take_registry(replacement);
        // BRANCH: only the receiver's drop takes it without looking first
        if fresh.is_null() {
            return;
        }
        let mut last = fresh;
        // Safety: the taken chain is non-empty, valid and owned by this receiver now.
        unsafe {
            loop {
                let next = (*last).outbox.deref().registry_next.load(Ordering::Relaxed);
                // BRANCH: walk to the end of the fresh chain
                if next.is_null() {
                    break;
                }
                last = next;
            }
            (*last).outbox.deref().registry_next.store(self.channels, Ordering::Relaxed);
        }
        self.channels = fresh;
    }
}

impl<T, W: GkWaker, M: GkChannelMemory> Drop for GkReceiver<T, W, M> {
    /// Drops every value that was sent and not received. From then on sends hand their values back. If a value's `Drop`
    /// panics, the rest of its chain is leaked, every outbox is still closed and the other chains are still dropped.
    /// Then the first panic goes on.
    fn drop(&mut self) {
        // One step per chain: only this drop ever takes a job again, so a panic must not skip the other outboxes.
        let mut panics = GkFirstPanic::default();
        // Senders refuse new jobs from now on, also in the code of a value's `Drop` below. Relaxed: only a hint for
        // other threads; closing the registry and the outboxes decides.
        self.shared.closed.store(true, Ordering::Relaxed);
        // A task left published by `poll_recv` must not be woken for a receiver that is gone.
        panics.run(|| self.unpublish());
        // Values taken but not handed out are dropped here; their nodes go home (the last pop flushes the batch).
        panics.run(|| while self.pop().is_some() {});
        // Close the registry: a new sender is either in the list now or refused. Then retire every thread channel.
        self.absorb(closed());
        let mut channel = std::mem::replace(&mut self.channels, ptr::null_mut());
        while !channel.is_null() {
            // Safety: each registered channel is retired exactly once, by the receiver; read the link before releasing it.
            let next = unsafe { (*channel).outbox.deref().registry_next.load(Ordering::Relaxed) };
            panics.run(|| unsafe { retire(channel) });
            channel = next;
        }
        if let Some(cell) = self.cell.take() {
            // Safety: nothing is published, so the cell is the receiver's own. It came from `alloc_value` (every cell of
            // the channel did), nobody else can reach it, and it is not used again.
            unsafe { free_value(&self.shared.memory, cell.as_ptr()) };
        }
        panics.resume();
    }
}
