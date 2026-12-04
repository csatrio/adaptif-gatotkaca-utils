//! A pool of nodes that one thread allocates from and any thread gives back to.
//!
//! [`GkTreiberPool`] is owned by one thread at a time. It hands out [`GkPoolBox`]es, owning pointers like `Box`, from
//! a private list with no atomic operation. A box dropped on any thread sends its node home with one compare-and-swap
//! onto the pool's inbox; [`GkTreiberPool::free`] on the owner's thread puts it straight back on the private list. When
//! the private list runs out, the owner takes the whole inbox with one swap. The pool starts with one block of
//! [`GkTreiberPoolConfig::slab_nodes`] nodes and, unless `bounded`, grows by blocks of
//! [`GkTreiberPoolConfig::grow_nodes`]; [`GkTreiberPool::shrink`] frees the grown blocks whose nodes are all at home.
//!
//! This is the thread channel's inbox protocol of [`GkTreiberChannel`](crate::GkTreiberChannel), made generic. Boxes
//! may outlive the pool: once the owner is gone, each box still out holds one count of the pool's state, and whoever
//! gives the last one back frees the blocks.
//!
//! For intrusive queues, [`GkPoolBox::into_raw`] turns a box into the node pointer that [`GkTreiberMpmc`], the parking
//! stacks and the plain stacks take, and [`GkPoolBox::from_raw`] turns the pointer they hand back into a box again. A
//! node type's [`TreiberNode::drop_node`] is then `drop(GkPoolBox::from_raw(..))`.
//!
//! [`GkTreiberMpmc`]: crate::GkTreiberMpmc
//! [`TreiberNode::drop_node`]: crate::TreiberNode::drop_node

// ==== Import Definition ====

use super::{
    GkTreiberChannelError, alloc_value,
    channel_memory::{GkChannelMemory, GkHeapMemory},
    free_value,
};
use crate::treiber_stack::{expose, remade};
use crossbeam_utils::{Backoff, CachePadded};

use std::{
    alloc::Layout,
    cell::Cell,
    fmt,
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit, offset_of},
    ops::{Deref, DerefMut},
    ptr::{self, NonNull},
    // Links inside chains synchronise nothing (always `Relaxed`), so they stay `std` atomics in the loom models too.
    sync::atomic::{AtomicPtr as Link, Ordering},
};

// The inbox and the counts: everything threads synchronise through. The loom models (tests/loom_pool.rs) run this code.
#[cfg(gk_loom)]
use loom::sync::atomic::{AtomicIsize, AtomicPtr};
#[cfg(not(gk_loom))]
use std::sync::atomic::{AtomicIsize, AtomicPtr};

// ==== Constants ====

/// Default for [`GkTreiberPoolConfig::slab_nodes`].
pub const GK_POOL_SLAB_NODES: usize = 1024;
/// Default for [`GkTreiberPoolConfig::grow_nodes`].
pub const GK_POOL_GROW_NODES: usize = 1024;

// ==== Config Definition ====

/// Settings of one pool, fixed when it is created.
///
/// ```
/// use adaptif_gatotkaca_utils::GkTreiberPoolConfig;
///
/// let config = GkTreiberPoolConfig::DEFAULT.with_slab_nodes(256).with_bounded(true);
/// assert!(config.validate().is_ok());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GkTreiberPoolConfig {
    /// Nodes in the first block, allocated with the pool. In a bounded pool this is the most nodes out at once.
    /// Must be at least 1 when `bounded`.
    pub slab_nodes: usize,
    /// Nodes an unbounded pool adds, in one allocation, each time it runs out. Must be at least 1 when not `bounded`.
    pub grow_nodes: usize,
    /// Never allocate beyond the first block: `alloc` hands the value back when every node is out.
    pub bounded: bool,
}

impl GkTreiberPoolConfig {
    /// Every field at its `GK_POOL_*` default, unbounded.
    pub const DEFAULT: Self = Self { slab_nodes: GK_POOL_SLAB_NODES, grow_nodes: GK_POOL_GROW_NODES, bounded: false };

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

    /// Sets [`bounded`](Self::bounded).
    pub const fn with_bounded(mut self, bounded: bool) -> Self {
        self.bounded = bounded;
        self
    }

    /// Checks the rules listed on the fields.
    pub const fn validate(&self) -> Result<(), GkTreiberChannelError> {
        // BRANCH: a bounded pool without a slab, or an unbounded one that cannot grow, could never allocate
        if (self.bounded && self.slab_nodes == 0) || (!self.bounded && self.grow_nodes == 0) {
            return Err(GkTreiberChannelError::INVALID_CONFIG);
        }
        Ok(())
    }
}

impl Default for GkTreiberPoolConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

// ==== Block Definition ====

/// A node's place. `repr(C)`: `value` is at a fixed offset, so a pointer to the value finds its block.
#[repr(C)]
struct GkPoolBlock<N> {
    /// Link in the owner's private list and in the inbox. Not used while the node is out. A `std` atomic, `Relaxed`.
    link: Link<GkPoolBlock<N>>,
    /// The pool this block goes home to. Null: a block of its own from the heap (`GkPoolBox::new`).
    home: *const GkPoolHome<N>,
    /// Initialised from `alloc` until the box is dropped or emptied.
    value: MaybeUninit<N>,
}

/// The block whose value `node` points to.
///
/// # Safety
/// `node` must point to the `value` of a [`GkPoolBlock`], with a pointer that may reach the whole block (one made from
/// the block's own pointer, as `alloc` and `GkPoolBox::new` do, or made again from its exposed address).
#[inline(always)]
unsafe fn block_of<N>(node: NonNull<N>) -> *mut GkPoolBlock<N> {
    // Safety: forwarded from this function's contract: the header lies inside the same allocation, before the value.
    unsafe { node.as_ptr().byte_sub(offset_of!(GkPoolBlock<N>, value)).cast() }
}

/// The value of `block`, as a pointer made from the block's own, so [`block_of`] can step back from it.
#[inline(always)]
fn value_of<N>(block: *mut GkPoolBlock<N>) -> NonNull<N> {
    // Safety: a place projection of a valid block pointer, never null.
    unsafe { NonNull::new_unchecked((&raw mut (*block).value).cast::<N>()) }
}

/// What a returning block needs of its pool. `repr(C)` and first in `GkPoolShared`, so one pointer serves as both.
#[repr(C)]
struct GkPoolHome<N> {
    /// Blocks coming home from other threads, newest first; `orphan()` once the owner is gone.
    inbox: CachePadded<AtomicPtr<GkPoolBlock<N>>>,
    /// Counts still owed after the owner is gone: one per block out. Whoever brings it to zero frees everything.
    pending: AtomicIsize,
    /// Frees the blocks and this state into the memory they came from (which only this function knows the type of).
    free_all: unsafe fn(*const GkPoolHome<N>),
}

/// The state a pool shares with its blocks. Only its owner changes `chunks`; any thread frees it all (`free_all`).
#[repr(C)]
struct GkPoolShared<N, M: GkChannelMemory> {
    home: GkPoolHome<N>,
    slab: *mut GkPoolBlock<N>,
    slab_len: usize,
    /// Blocks grown into, newest first. Only the owner changes it, through a raw place, never through `&mut`.
    chunks: *mut GkPoolChunk,
    memory: M,
}

/// Header of a grown block; `len` `GkPoolBlock<N>` follow it in the same allocation (see [`chunk_layout`]).
struct GkPoolChunk {
    next: *mut GkPoolChunk,
    len: usize,
    /// Scratch for [`GkTreiberPool::shrink`]: blocks of this chunk found at home.
    home: usize,
}

/// The inbox head once the owner is gone. Never a valid block: blocks are aligned to at least 2 (they hold a pointer)
/// and this is 1.
#[inline(always)]
fn orphan<N>() -> *mut GkPoolBlock<N> {
    ptr::without_provenance_mut(1)
}

/// Layout of a chunk of `len` blocks, and the offset of its first block. `None` if it overflows.
fn chunk_layout<N>(len: usize) -> Option<(Layout, usize)> {
    let (layout, offset) = Layout::new::<GkPoolChunk>().extend(Layout::array::<GkPoolBlock<N>>(len).ok()?).ok()?;
    Some((layout.pad_to_align(), offset))
}

/// First block of `chunk`.
#[inline(always)]
fn chunk_blocks<N>(chunk: *mut GkPoolChunk) -> *mut GkPoolBlock<N> {
    let (_, offset) = chunk_layout::<N>(0).expect("an empty chunk has a layout");
    chunk.cast::<u8>().wrapping_add(offset).cast()
}

/// The chunk `block` belongs to (null for a slab block), trying `hint` first: neighbours in a list are usually
/// neighbours in memory.
///
/// # Safety
/// `first` must be a pool's chunk list and `hint` null or one of its chunks.
unsafe fn chunk_of<N>(first: *mut GkPoolChunk, hint: *mut GkPoolChunk, block: *mut GkPoolBlock<N>) -> *mut GkPoolChunk {
    let contains = |chunk: *mut GkPoolChunk| {
        let start = chunk_blocks::<N>(chunk);
        // Safety: forwarded from this function's contract.
        let end = start.wrapping_add(unsafe { (*chunk).len });
        start <= block && block < end
    };
    // BRANCH: same chunk as the previous block is the common case
    if !hint.is_null() && contains(hint) {
        return hint;
    }
    let mut chunk = first;
    // BRANCH: one iteration per chunk until the one holding the block
    while !chunk.is_null() {
        if contains(chunk) {
            return chunk;
        }
        // Safety: forwarded from this function's contract.
        chunk = unsafe { (*chunk).next };
    }
    ptr::null_mut()
}

/// Counts a chain of blocks at home, making each link again before it follows it (see invariant 5 at [`give_back`]).
///
/// # Safety
/// The chain must be null-terminated, valid and owned by the caller.
unsafe fn count_chain<N>(mut block: *mut GkPoolBlock<N>) -> usize {
    let mut count = 0;
    // BRANCH: one iteration per block
    while !block.is_null() {
        // Safety: forwarded from this function's contract.
        block = remade(unsafe { (*block).link.load(Ordering::Relaxed) });
        count += 1;
    }
    count
}

/// Memory for `len` blocks, uninitialised; a dangling pointer for none. `None` if the memory is exhausted.
fn alloc_slab<N, M: GkChannelMemory>(memory: &M, len: usize) -> Option<*mut GkPoolBlock<N>> {
    let layout = Layout::array::<GkPoolBlock<N>>(len).ok()?;
    // BRANCH: an empty slab takes no memory
    if layout.size() == 0 {
        return Some(NonNull::dangling().as_ptr());
    }
    Some(memory.allocate(layout)?.as_ptr().cast())
}

/// Gives a slab back. Its blocks hold no value, so nothing is dropped.
///
/// # Safety
/// `slab` must come from [`alloc_slab`] on a clone of `memory` with the same `len`, and not be used again.
unsafe fn free_slab<N, M: GkChannelMemory>(memory: &M, slab: *mut GkPoolBlock<N>, len: usize) {
    let layout = Layout::array::<GkPoolBlock<N>>(len).expect("slab layout was valid when allocated");
    // BRANCH: an empty slab took no memory
    if layout.size() != 0 {
        // Safety: forwarded from this function's contract.
        unsafe { memory.deallocate(NonNull::new_unchecked(slab.cast()), layout) };
    }
}

/// Gives a chunk back. Its blocks hold no value, so nothing is dropped.
///
/// # Safety
/// `chunk` must come from [`GkTreiberPool::grow`] on a clone of `memory` with `len` blocks, and not be used again.
unsafe fn free_chunk<N, M: GkChannelMemory>(memory: &M, chunk: *mut GkPoolChunk, len: usize) {
    let (layout, _) = chunk_layout::<N>(len).expect("chunk layout was valid when allocated");
    // Safety: forwarded from this function's contract.
    unsafe { memory.deallocate(NonNull::new_unchecked(chunk.cast()), layout) };
}

/// Frees every chunk, the slab and the shared state into the memory they came from. Drops no value: a block at home
/// holds none, and no block is out.
///
/// # Safety
/// `home` must be the `home` of a live `GkPoolShared<N, M>` that nothing else uses or will use: the owner is gone and
/// every block came back (or the owner's drop found none out).
unsafe fn free_all<N, M: GkChannelMemory>(home: *const GkPoolHome<N>) {
    // `home` is the first field (`repr(C)`, checked in `with_memory`), and the pointer reaches the whole state.
    let shared = home.cast::<GkPoolShared<N, M>>().cast_mut();
    // Safety: forwarded from this function's contract; every block of the chunks and the slab was allocated by this
    // pool's memory and is freed once. The memory handle lives in what is freed, so a clone does the freeing.
    unsafe {
        let memory = (*shared).memory.clone();
        let mut chunk = (*shared).chunks;
        // BRANCH: one iteration per chunk the owner grew into
        while !chunk.is_null() {
            let (next, len) = ((*chunk).next, (*chunk).len);
            free_chunk::<N, M>(&memory, chunk, len);
            chunk = next;
        }
        free_slab(&memory, (*shared).slab, (*shared).slab_len);
        free_value(&memory, shared);
    }
}

/// Gives a block back to its home (G1 to G3 of the design): frees a heap block, pushes onto the inbox while the owner
/// lives, or releases one count once it is gone. The block's value is already dropped or moved out.
///
/// A link written here may hold the right address with the pointer of a freed chunk: between the load of the head and
/// the compare-and-swap the head can be taken, its chunk freed by `shrink`, a new chunk allocated at the same address
/// and one of its blocks given back, so the compare-and-swap succeeds. Hence the block that becomes the head is
/// exposed here, and whoever follows a link of a chain that came through the inbox makes it again (`remade`).
///
/// # Safety
/// The caller owns `block`, a block of a pool or of [`GkPoolBox::new`], with no value, and does not use it again.
unsafe fn give_back<N>(block: *mut GkPoolBlock<N>) {
    // Safety: the caller owns the block and nothing else reaches it. `home` is alive: the block is out, so either the
    // owner lives or the block holds a count of `pending`. Up to the compare-and-swap the block is ours; after it, or
    // after the `fetch_sub`, neither the block nor the home is touched again, because the owner may reuse the one and
    // any thread may free the other.
    unsafe {
        let home = (*block).home;
        // BRANCH: a block of its own from the heap
        if home.is_null() {
            std::alloc::dealloc(block.cast(), Layout::new::<GkPoolBlock<N>>());
            return;
        }
        expose(block);
        let inbox = &(*home).inbox;
        let backoff = Backoff::new();
        // Relaxed: the head is only compared, or found to be `orphan()`, which is final.
        let mut head = inbox.load(Ordering::Relaxed);
        loop {
            // BRANCH: the owner is gone, so there is no inbox to return to
            if head == orphan() {
                // AcqRel: the thread that frees must see every other thread's last use of the home, and the owner's
                // last write to `chunks` (its drop's AcqRel `fetch_add`).
                // BRANCH: this was the last count
                if (*home).pending.fetch_sub(1, Ordering::AcqRel) == 1 {
                    ((*home).free_all)(home);
                }
                return;
            }
            (*block).link.store(head, Ordering::Relaxed);
            #[cfg(all(test, miri, not(gk_loom)))]
            crate::reused_address_tests::pause(crate::reused_address_tests::Point::PoolGiveBack);
            // Release: the owner's Acquire swap sees the link and that the value is gone (every return is a
            // read-modify-write of the head, so one swap sees all of them).
            match inbox.compare_exchange_weak(head, block, Ordering::Release, Ordering::Relaxed) {
                // BRANCH: published
                Ok(_) => return,
                // BRANCH: lost a race with another return or the owner's swap; retry on the new head
                Err(current) => {
                    head = current;
                    backoff.spin();
                }
            }
        }
    }
}

// ==== Box Definition ====

/// A node of a pool, owned like a `Box`: dropping it drops the value and sends the node home, from any thread.
/// It may outlive its pool: the pool's memory is freed when the owner and every node are gone.
///
/// ```
/// use adaptif_gatotkaca_utils::{GkPoolBox, GkTreiberPool};
/// use std::thread;
///
/// let mut pool = GkTreiberPool::<String>::new();
/// let node = pool.alloc("hi".to_string()).unwrap();
/// // Dropped on another thread: the node goes home with one compare-and-swap.
/// thread::spawn(move || assert_eq!(*node, "hi")).join().unwrap();
/// let node = pool.alloc("again".to_string()).unwrap();
/// pool.free(node); // on the owner's thread: no atomic operation
/// let lonely = GkPoolBox::new(1u64); // no pool: its own heap block
/// assert_eq!(GkPoolBox::into_inner(lonely), 1);
/// ```
pub struct GkPoolBox<N> {
    /// The block's value, through a pointer that reaches the whole block.
    node: NonNull<N>,
    _owns: PhantomData<N>,
}

// Safety: the box owns its value like a `Box`; sending the node home is safe from any thread.
unsafe impl<N: Send> Send for GkPoolBox<N> {}
// Safety: `&GkPoolBox<N>` only gives out `&N`.
unsafe impl<N: Sync> Sync for GkPoolBox<N> {}

impl<N> GkPoolBox<N> {
    /// A node of its own from the global heap, for when there is no pool. Aborts like `Box::new` if the heap is
    /// exhausted (`handle_alloc_error`).
    pub fn new(value: N) -> Self {
        let block =
            Box::into_raw(Box::new(GkPoolBlock { link: Link::new(ptr::null_mut()), home: ptr::null(), value: MaybeUninit::new(value) }));
        Self { node: value_of(block), _owns: PhantomData }
    }

    /// The node as a pointer, for an intrusive queue. The value stays alive and the node stays out.
    pub fn into_raw(this: Self) -> NonNull<N> {
        ManuallyDrop::new(this).node
    }

    /// Takes back a node that [`into_raw`](Self::into_raw) gave out.
    ///
    /// # Safety
    /// `node` must come from `into_raw`, or be a copy of such a pointer that this crate's stacks and queues handed
    /// back, and must be turned into a box once. A pointer made from a reference to the node (`NonNull::from(&*b)`)
    /// is not enough: it may only reach the value, and the pool's header lies before it.
    pub unsafe fn from_raw(node: NonNull<N>) -> Self {
        Self { node, _owns: PhantomData }
    }

    /// Takes the value out and sends the node home.
    pub fn into_inner(this: Self) -> N {
        let this = ManuallyDrop::new(this);
        // Safety: the box owns an initialised value, read once here; the box is not dropped.
        let value = unsafe { this.node.as_ptr().read() };
        // Safety: the pointer came from `alloc` or `GkPoolBox::new` (the caller's promise), which made it from the
        // block's own pointer, so stepping back to the header stays inside the block's allocation. The value was moved
        // out, and the box is gone.
        unsafe { give_back(block_of(this.node)) };
        value
    }
}

impl<N> Deref for GkPoolBox<N> {
    type Target = N;

    #[inline(always)]
    fn deref(&self) -> &N {
        // Safety: the box owns an initialised value.
        unsafe { self.node.as_ref() }
    }
}

impl<N> DerefMut for GkPoolBox<N> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut N {
        // Safety: the box owns an initialised value, and `&mut self` is the only access.
        unsafe { self.node.as_mut() }
    }
}

/// Sends a block home when dropped, so a panicking value `Drop` still gives the block back.
struct GkGiveBackGuard<N>(*mut GkPoolBlock<N>);

impl<N> Drop for GkGiveBackGuard<N> {
    fn drop(&mut self) {
        // Safety: the guard owns the block, whose value was dropped (or its drop panicked, after which it counts as
        // dropped); nothing uses the block after this.
        unsafe { give_back(self.0) };
    }
}

impl<N> Drop for GkPoolBox<N> {
    fn drop(&mut self) {
        // Safety: the pointer came from `alloc` or `GkPoolBox::new` (the caller's promise), which made it from the
        // block's own pointer, so stepping back to the header stays inside the block's allocation.
        let guard = GkGiveBackGuard(unsafe { block_of(self.node) });
        // Safety: the box owns an initialised value, dropped once; the guard gives the block back also if this panics.
        unsafe { ptr::drop_in_place(self.node.as_ptr()) };
        drop(guard);
    }
}

impl<N: fmt::Debug> fmt::Debug for GkPoolBox<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

// ==== Pool Definition ====

/// The owner of a pool. `Send` (it can move to another thread), not `Sync`: one thread allocates at a time.
///
/// ```
/// use adaptif_gatotkaca_utils::{GkTreiberPool, GkTreiberPoolConfig};
///
/// let config = GkTreiberPoolConfig::DEFAULT.with_slab_nodes(2).with_bounded(true);
/// let mut pool = GkTreiberPool::<u64>::with_config(config).unwrap();
/// let first = pool.alloc(1).unwrap();
/// let _second = pool.alloc(2).unwrap();
/// assert_eq!(pool.alloc(3).unwrap_err(), 3); // every node is out
/// drop(first);
/// assert_eq!(*pool.alloc(3).unwrap(), 3);
/// ```
pub struct GkTreiberPool<N, M: GkChannelMemory = GkHeapMemory> {
    shared: NonNull<GkPoolShared<N, M>>,
    /// Blocks at home that were used before; only the owner touches them. Their links are made again when followed.
    local: *mut GkPoolBlock<N>,
    /// Blocks never used: `fresh_left` of them from `fresh` on, in the slab or the chunk grown last.
    fresh: *mut GkPoolBlock<N>,
    fresh_left: usize,
    allocated: usize,
    config: GkTreiberPoolConfig,
    _not_sync: PhantomData<Cell<()>>,
    _owns: PhantomData<N>,
}

// Safety: the pool can move to another thread as a whole (its private lists move with it); the values it hands out are
// `N`, so `N: Send`. `Cell` in the marker keeps it !Sync.
unsafe impl<N: Send, M: GkChannelMemory> Send for GkTreiberPool<N, M> {}

impl<N, M: GkChannelMemory + Default> GkTreiberPool<N, M> {
    /// Creates a pool with [`GkTreiberPoolConfig::DEFAULT`]. Panics only if the default memory is exhausted.
    pub fn new() -> Self {
        Self::with_memory(GkTreiberPoolConfig::DEFAULT, M::default()).expect("default memory allocates")
    }

    /// Creates a pool with `config` in the default memory: `INVALID_CONFIG` if [`GkTreiberPoolConfig::validate`]
    /// rejects it, `OUT_OF_MEMORY` if the memory has no room (nothing stays allocated).
    pub fn with_config(config: GkTreiberPoolConfig) -> Result<Self, GkTreiberChannelError> {
        Self::with_memory(config, M::default())
    }
}

impl<N, M: GkChannelMemory + Default> Default for GkTreiberPool<N, M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<N, M: GkChannelMemory> GkTreiberPool<N, M> {
    /// Creates a pool with `config` whose blocks come from `memory`.
    /// INVALID_CONFIG, or OUT_OF_MEMORY with nothing left allocated.
    pub fn with_memory(config: GkTreiberPoolConfig, memory: M) -> Result<Self, GkTreiberChannelError> {
        // A pointer to the shared state is a pointer to its home, and back (`free_all`).
        const { assert!(offset_of!(GkPoolShared<N, M>, home) == 0) };
        config.validate()?;
        let slab = alloc_slab::<N, M>(&memory, config.slab_nodes).ok_or(GkTreiberChannelError::OUT_OF_MEMORY)?;
        let shared = GkPoolShared {
            home: GkPoolHome {
                inbox: CachePadded::new(AtomicPtr::new(ptr::null_mut())),
                pending: AtomicIsize::new(0),
                free_all: free_all::<N, M>,
            },
            slab,
            slab_len: config.slab_nodes,
            chunks: ptr::null_mut(),
            memory: memory.clone(),
        };
        let Some(shared) = alloc_value(&memory, shared) else {
            // Safety: the slab was just allocated with this length and holds nothing.
            unsafe { free_slab(&memory, slab, config.slab_nodes) };
            return Err(GkTreiberChannelError::OUT_OF_MEMORY);
        };
        Ok(Self {
            // Safety: `alloc_value` never returns null.
            shared: unsafe { NonNull::new_unchecked(shared) },
            local: ptr::null_mut(),
            fresh: slab,
            fresh_left: config.slab_nodes,
            allocated: config.slab_nodes,
            config,
            _not_sync: PhantomData,
            _owns: PhantomData,
        })
    }

    /// The configuration the pool was created with.
    pub fn config(&self) -> GkTreiberPoolConfig {
        self.config
    }

    /// The memory the pool allocates from.
    pub fn memory(&self) -> &M {
        // Safety: the shared state lives while the owner does; nobody changes `memory`.
        unsafe { &(*self.shared.as_ptr()).memory }
    }

    /// The home every block of this pool records.
    #[inline(always)]
    fn home(&self) -> *const GkPoolHome<N> {
        self.shared.as_ptr().cast_const().cast()
    }

    /// Moves `value` into a node. Hands it back if the pool is bounded and every node is out, or if the memory has
    /// no room for another block. No atomic operation unless the private list is empty.
    #[inline]
    pub fn alloc(&mut self, value: N) -> Result<GkPoolBox<N>, N> {
        // BRANCH: A1, a block used before is the common case; then A2, a fresh one; then the inbox or growth
        let block = if let Some(block) = self.take_local() {
            block
        } else if self.fresh_left != 0 {
            self.take_fresh()
        } else {
            match self.take_slow() {
                Some(block) => block,
                // BRANCH: bounded and every node out, or no memory for another block
                None => return Err(value),
            }
        };
        // A5. Safety: the block is ours and holds no value.
        unsafe { (&raw mut (*block).value).cast::<N>().write(value) };
        Ok(GkPoolBox { node: value_of(block), _owns: PhantomData })
    }

    /// A1: the head of the private list, whose link is made again before it is followed (a chain that came through
    /// the inbox has links that are good for their address only).
    #[inline(always)]
    fn take_local(&mut self) -> Option<*mut GkPoolBlock<N>> {
        let block = self.local;
        // BRANCH: the private list is empty
        if block.is_null() {
            return None;
        }
        // Safety: blocks of the private list are valid and the owner's.
        self.local = remade(unsafe { (*block).link.load(Ordering::Relaxed) });
        Some(block)
    }

    /// A2: the next fresh block. Its `home` is written now, when it is first used.
    ///
    /// The caller checked `fresh_left != 0`.
    #[inline(always)]
    fn take_fresh(&mut self) -> *mut GkPoolBlock<N> {
        let block = self.fresh;
        // Safety: `fresh_left != 0`, so `block` is a never-used block of the slab or the last chunk, which only the
        // owner reaches; `add(1)` is at most one past the end of that block's allocation.
        unsafe {
            (&raw mut (*block).link).write(Link::new(ptr::null_mut()));
            (&raw mut (*block).home).write(self.home());
            self.fresh = block.add(1);
        }
        self.fresh_left -= 1;
        block
    }

    /// A3 and A4: the private list and the fresh blocks are used up. Takes the inbox, else grows (unbounded only).
    #[inline(never)]
    fn take_slow(&mut self) -> Option<*mut GkPoolBlock<N>> {
        // Safety: the shared state lives while the owner does.
        let inbox = unsafe { &(*self.home()).inbox };
        // BRANCH: an empty inbox is only read, so the returning threads keep the cache line. Relaxed: a null is only
        // "do not swap".
        if !inbox.load(Ordering::Relaxed).is_null() {
            // Acquire pairs with the returns' Release compare-and-swap (G3).
            let taken = inbox.swap(ptr::null_mut(), Ordering::Acquire);
            // Only the owner takes the inbox or orphans it, so what it saw is still there.
            debug_assert!(!taken.is_null() && taken != orphan(), "the inbox was emptied by someone else");
            // The taken chain becomes the private list, and its head is taken as A1 takes one.
            self.local = taken;
            return self.take_local();
        }
        // BRANCH: a bounded pool never allocates
        if self.config.bounded {
            return None;
        }
        // BRANCH: the memory is exhausted
        self.grow()?;
        Some(self.take_fresh())
    }

    /// Adds a chunk of `grow_nodes` blocks (one allocation) whose blocks become the fresh ones. `None` if the memory is
    /// exhausted.
    #[cold]
    fn grow(&mut self) -> Option<()> {
        let len = self.config.grow_nodes;
        let (layout, _) = chunk_layout::<N>(len)?;
        let shared = self.shared.as_ptr();
        // Safety: the shared state lives while the owner does; nobody changes `memory`.
        let chunk = unsafe { (*shared).memory.allocate(layout)? }.as_ptr().cast::<GkPoolChunk>();
        // Safety: fresh memory for the header and `len` blocks; only the owner changes the chunk list, through a raw
        // place (returning threads hold references to the home only).
        unsafe {
            let chunks = &raw mut (*shared).chunks;
            chunk.write(GkPoolChunk { next: chunks.read(), len, home: 0 });
            chunks.write(chunk);
        }
        self.allocated += len;
        self.fresh = chunk_blocks(chunk);
        self.fresh_left = len;
        Some(())
    }

    /// Drops the value and takes the node back, without an atomic operation if it is one of this pool's. A box of
    /// another pool, or of the heap, goes to its own home, as if it were dropped.
    pub fn free(&mut self, node: GkPoolBox<N>) {
        let node = ManuallyDrop::new(node);
        // Safety: the pointer came from `alloc` or `GkPoolBox::new` (the caller's promise), which made it from the
        // block's own pointer, so stepping back to the header stays inside the block's allocation.
        let block = unsafe { block_of(node.node) };
        // Safety: the box owns the block; `home` was written when the block was handed out.
        // BRANCH: a box of another pool or of the heap
        if unsafe { (*block).home } != self.home() {
            drop(ManuallyDrop::into_inner(node));
            return;
        }

        /// Puts the block at the head of the private list, also if the value's `Drop` panics.
        struct PushLocal<'a, N> {
            local: &'a mut *mut GkPoolBlock<N>,
            block: *mut GkPoolBlock<N>,
        }

        impl<N> Drop for PushLocal<'_, N> {
            fn drop(&mut self) {
                // Safety: the block is this pool's and no longer holds a value; the private list is the owner's.
                unsafe { (*self.block).link.store(*self.local, Ordering::Relaxed) };
                *self.local = self.block;
            }
        }

        let guard = PushLocal { local: &mut self.local, block };
        // Safety: the box owns an initialised value, dropped once; the guard takes the block home also if this panics.
        unsafe { ptr::drop_in_place(node.node.as_ptr()) };
        drop(guard);
    }

    /// Nodes this pool owns (the first block plus what it grew into), at home or out.
    pub fn allocated(&self) -> usize {
        self.allocated
    }

    /// Frees the blocks it grew into whose nodes are all at home; returns how many nodes that freed. The first
    /// block is never freed. Walks the nodes at home: for the end of a burst, not for a hot path.
    pub fn shrink(&mut self) -> usize {
        let shared = self.shared.as_ptr();
        // Safety: the shared state lives while the owner does; only the owner changes `chunks`.
        let first = unsafe { (*shared).chunks };
        // BRANCH: nothing was grown
        if first.is_null() {
            return 0;
        }
        // Safety (this block): the shared state lives while the owner does; the chunk list, the private list and the
        // swapped chain belong to the owner. Every link of a block at home is made again before it is followed.
        unsafe {
            // Every block at home goes to `local`, so the count per chunk below is complete. Acquire pairs with the
            // returns' Release compare-and-swap (G3).
            let mut block = (*shared).home.inbox.swap(ptr::null_mut(), Ordering::Acquire);
            debug_assert!(block != orphan(), "the inbox was orphaned while its owner lives");
            // BRANCH: one iteration per block that came home
            while !block.is_null() {
                let next = remade((*block).link.load(Ordering::Relaxed));
                (*block).link.store(self.local, Ordering::Relaxed);
                self.local = block;
                block = next;
            }
            let mut chunk = first;
            // BRANCH: one iteration per chunk
            while !chunk.is_null() {
                (*chunk).home = 0;
                chunk = (*chunk).next;
            }
            // The fresh blocks are at home too, all in one chunk (or in the slab).
            let fresh_chunk = if self.fresh_left != 0 { chunk_of(first, ptr::null_mut(), self.fresh) } else { ptr::null_mut() };
            // BRANCH: fresh blocks of a chunk
            if !fresh_chunk.is_null() {
                (*fresh_chunk).home += self.fresh_left;
            }
            let mut hint = ptr::null_mut();
            let mut block = self.local;
            // BRANCH: one iteration per block of the private list
            while !block.is_null() {
                hint = chunk_of(first, hint, block);
                // BRANCH: slab blocks belong to no chunk
                if !hint.is_null() {
                    (*hint).home += 1;
                }
                block = remade((*block).link.load(Ordering::Relaxed));
            }
            // Keep only the blocks of chunks that stay.
            let (mut kept, mut block) = (ptr::null_mut(), self.local);
            hint = ptr::null_mut();
            // BRANCH: one iteration per block of the private list
            while !block.is_null() {
                let next = remade((*block).link.load(Ordering::Relaxed));
                hint = chunk_of(first, hint, block);
                // BRANCH: drop blocks of chunks that are entirely at home
                if hint.is_null() || (*hint).home != (*hint).len {
                    (*block).link.store(kept, Ordering::Relaxed);
                    kept = block;
                }
                block = next;
            }
            self.local = kept;
            // Unlink and free the chunks that are entirely at home.
            let (mut freed, mut link, mut chunk) = (0, &raw mut (*shared).chunks, first);
            // BRANCH: one iteration per chunk
            while !chunk.is_null() {
                let next = (*chunk).next;
                // BRANCH: free a chunk with every block at home, keep the others
                if (*chunk).home == (*chunk).len {
                    link.write(next);
                    freed += (*chunk).len;
                    // BRANCH: the fresh blocks were in it, so none are left
                    if chunk == fresh_chunk {
                        self.fresh = ptr::null_mut();
                        self.fresh_left = 0;
                    }
                    free_chunk::<N, M>(&(*shared).memory, chunk, (*chunk).len);
                } else {
                    link = &raw mut (*chunk).next;
                }
                chunk = next;
            }
            self.allocated -= freed;
            freed
        }
    }
}

impl<N, M: GkChannelMemory> Drop for GkTreiberPool<N, M> {
    fn drop(&mut self) {
        let home = self.home();
        // D1. Safety: the private list is the owner's.
        let mut at_home = self.fresh_left + unsafe { count_chain(self.local) };
        // D2. From now on a returning block sees `orphan()` and releases a count instead. AcqRel: Acquire pairs with
        // the returns' Release (the taken chain is ours, and no return still writes a block of it). The Release half
        // alone reaches no one, since returns read `orphan()` with `Relaxed`: the owner's last write to `chunks` reaches
        // whoever frees through D3's AcqRel `fetch_add`, which the freeing `fetch_sub` reads.
        // Safety: the shared state lives while the owner does; the swapped chain is ours.
        at_home += unsafe { count_chain((*home).inbox.swap(orphan(), Ordering::AcqRel)) };
        // D3. Blocks out each owe one count. A return that saw `orphan()` before this may have taken the count below
        // zero; this lands on the true remainder.
        let owed = (self.allocated - at_home) as isize;
        // AcqRel: the thread that frees must see every other thread's last use of the home.
        // Safety: the shared state lives until the count reaches zero.
        let now = unsafe { (*home).pending.fetch_add(owed, Ordering::AcqRel) } + owed;
        // D4. BRANCH: every block is home
        if now == 0 {
            // Safety: no block is out and the owner is gone, so nothing else can reach the state.
            unsafe { free_all::<N, M>(home) };
        }
    }
}

impl<N, M: GkChannelMemory> fmt::Debug for GkTreiberPool<N, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkTreiberPool").field("config", &self.config).field("allocated", &self.allocated).finish_non_exhaustive()
    }
}
