//! Low-level building blocks used by the adaptif-gatotkaca transport system.
//!
//! ```
//! use adaptif_gatotkaca_utils::FastU64Map;
//!
//! let mut map = FastU64Map::new();
//! map.insert(42, "answer");
//! assert_eq!(map.get(&42), Some(&"answer"));
//! ```
//!
//! - [`fast_hashmap`]: [`FastU64Map`], a `HashMap` keyed by `u64` that skips hashing.
//! - [`refcounted`]: [`GkRefCounted`], an `Arc`-like pointer with an intrusive reference count.
//! - [`treiber_stack`]: lock-free Treiber stack helpers and a bounded [`TreiberQueue`].
//! - [`treiber_parking`]: [`GkParkingStack`] and the bounded [`GkParkingQueue`], Treiber stacks whose head also says
//!   whether the consumer is asleep, so a producer wakes it once per sleep instead of once per push.
//! - [`treiber_channel::channel_waker`]: [`GkWaker`], how a channel's receiver sleeps and is woken (std threads by default, async
//!   tasks through [`GkTaskWaker`], or your own thread pool or runtime), and [`GkWaiter`] / [`GkWakeHandle`], how the sender
//!   of a job waits for its reply.
//! - [`treiber_channel::channel_memory`]: [`GkChannelMemory`], where a channel allocates (the heap by default, or a region you map
//!   yourself through [`GkRegionMemory`]).
//! - [`treiber_channel`]: [`GkTreiberChannel`], a many-producer single-consumer channel made of per-thread Treiber stacks.
//! - [`treiber_channel::mpmc`]: [`GkTreiberMpmc`], a many-producer many-consumer job queue for thread pools: one lane per
//!   producer, each worker reaps a whole lane of intrusive jobs at once, oldest first, and shares the rest so a blocked
//!   worker does not hold it.
//! - [`treiber_channel::pool`]: [`GkTreiberPool`], a pool of nodes one thread allocates from and any thread gives
//!   back to, and [`GkPoolBox`], the node it hands out.
//! - [`treiber_channel::oneshot`]: [`gk_oneshot`] and [`GkOneshotNode`], a oneshot whose node is the job itself: the
//!   sender of a job waits on the node it sent, on a thread, a green thread or an async task.
//! - [`dispatch`]: [`gk_dispatch!`], jobs of several kinds in one queue or field as an enum whose method runs each case
//!   directly: what this crate uses instead of trait objects.
//!
//! The crate's dependencies, [`crossbeam_utils`] and [`nohash_hasher`], are
//! re-exported at the root, so you can use them without depending on them yourself.

// Re-exported so dependents use the exact versions this crate's public types
// are built on, without adding their own dependency (or risking a mismatch).
pub use crossbeam_utils;
pub use nohash_hasher;

pub mod dispatch;
pub mod fast_hashmap;
pub mod refcounted;
pub mod treiber_channel;
pub mod treiber_parking;
pub mod treiber_stack;

pub use fast_hashmap::{FastU64Map, SqliteFastU64Map};
pub use refcounted::{GkIntrinsicRefCounted, GkRefCounted};
pub use treiber_channel::channel_memory::{GkChannelMemory, GkHeapMemory, GkRegionError, GkRegionMemory};
pub use treiber_channel::channel_waker::{
    GkAsyncWaker, GkTaskThreadWaiter, GkTaskWaker, GkThreadWaiter, GkThreadWakeHandle, GkThreadWaker, GkWaiter, GkWakeHandle, GkWaker,
};
pub use treiber_channel::mpmc::{
    GK_MPMC_MAX_CHAINS, GK_MPMC_MAX_LANES, GK_MPMC_RESCUE_AFTER, GkMpmcChain, GkMpmcLane, GkTreiberMpmc, GkTreiberMpmcConfig,
};
pub use treiber_channel::oneshot::{
    GkOneshotAbandoned, GkOneshotNode, GkOneshotPool, GkOneshotReceiver, GkOneshotSender, GkOneshotSlot, gk_oneshot, gk_oneshot_with,
};
pub use treiber_channel::pool::{GK_POOL_GROW_NODES, GK_POOL_SLAB_NODES, GkPoolBox, GkTreiberPool, GkTreiberPoolConfig};
pub use treiber_channel::{
    GK_GROW_NODES, GK_LIFO_SHORT_CHAIN, GK_RETURN_BATCH, GK_SLAB_NODES, GK_SPIN_POLLS, GkReceiver, GkRecvFuture, GkSender,
    GkTreiberChannel, GkTreiberChannelConfig, GkTreiberChannelError, GkTrySendError,
};
pub use treiber_parking::{GkParkingQueue, GkParkingStack, GkQueueFull};
pub use treiber_stack::{GkTreiberPtr, GkTreiberStackIterator, TreiberNode, TreiberQueue, TreiberStackIterator};

// Forced interleavings over a freed and reused address, which need pauses inside the pushes and the slot claim. Only
// Miri can see what they are about, and only it hands a freed address out again when told to, so they exist only there.
#[cfg(all(test, miri, not(gk_loom)))]
mod reused_address_tests;

// Compile and run the README examples as part of `cargo test`.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

// Compile and run the AGENTS.md examples too: coding agents copy them.
#[cfg(doctest)]
#[doc = include_str!("../AGENTS.md")]
struct AgentsDoctests;
