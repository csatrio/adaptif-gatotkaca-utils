//! How a [`GkReceiver`](crate::GkReceiver) sleeps and is woken.
//!
//! - [`GkWaker`]: the hook, a generic park / unpark pair. Implement it to fit a thread pool or a runtime.
//! - [`GkThreadWaker`]: the default, `std::thread::park` / `Thread::unpark`.
//! - [`GkAsyncWaker`] and [`GkTaskWaker`]: async receive through `std::task::Waker`
//!   ([`GkReceiver::poll_recv`](crate::GkReceiver::poll_recv), [`GkReceiver::recv_async`](crate::GkReceiver::recv_async)),
//!   which works with tokio, smol, async-std or any executor without depending on one.
//!
//! The receiver has one waker for its whole life (allocated with it), so sleeping never allocates. A sleeping receiver
//! is woken once, by the first sender that finds it asleep, not once per send.
//!
//! A sender may stay inside [`GkWaker::unpark`] for any time, and it may panic there. Neither stops
//! [`GkReceiver::poll_recv`](crate::GkReceiver::poll_recv); see [`GkAsyncWaker`].
//!
//! The same file holds how the sender of a job waits for its reply, through a oneshot
//! ([`GkOneshotSlot`](crate::GkOneshotSlot)):
//!
//! - [`GkWaiter`]: how one context waits (an OS thread, a green thread, a loop that runs other work meanwhile).
//! - [`GkWakeHandle`]: what wakes it, an owned handle used up by the wake-up.
//! - [`GkThreadWaiter`] (an OS thread), [`std::task::Waker`] as a handle (async tasks), and [`GkTaskThreadWaiter`] (a
//!   thread that waits with a `Waker`, so one oneshot type serves threads and tasks).
//!
//! Why a second abstraction beside [`GkWaker`]: a `GkWaker` is one object both sides use through a reference, for a
//! receiver that sleeps many times, and whoever wakes it holds it while `unpark` runs. A oneshot is waited on once, by
//! whoever sent the job, so the waiting side gives away an owned handle and keeps nothing shared.

// ==== Import Definition ====

use std::{
    fmt,
    marker::PhantomData,
    sync::Arc,
    task::{Wake, Waker},
    thread::{self, Thread},
    time::Duration,
};

// The waiters of a oneshot park and unpark through loom's threads in the models. (`GkThreadWaker` keeps `std`'s: the
// channel's models bring their own wakers.)
#[cfg(gk_loom)]
use loom::thread as wait_thread;
#[cfg(not(gk_loom))]
use std::thread as wait_thread;

// ==== Hook Definition ====

/// A generic park / unpark pair the receiver sleeps with.
///
/// The receiver calls [`prepare`](Self::prepare), publishes the waker, checks the channel once more, and then calls
/// [`park`](Self::park). The first sender that finds the waker published calls [`unpark`](Self::unpark), from its own
/// thread. `unpark` may run before, during or after `park`: an `unpark` that comes first must make the next `park`
/// return at once (as `std::thread::park` does with its token), or `park` must return on its own within a bounded
/// time.
///
/// The channel never calls `prepare` (or [`GkAsyncWaker::register`]) while a `park` or an `unpark` runs. So while a
/// sender is still inside `unpark` from an earlier sleep, a blocking receive can't sleep, and looks for jobs, the
/// disconnect and its deadline in a loop instead.
///
/// Each method may panic. The panic goes to its caller: the receive call, or the send (its value was sent) or the drop
/// of the sender that called `unpark`. Afterwards the channel works as before. But if `unpark` panics before it
/// woke the receiver, a `park` that depends on it may never return.
pub trait GkWaker: Send + Sync + 'static {
    /// Receiver side, before each park: capture what `unpark` needs (for example the current thread).
    fn prepare(&mut self);

    /// Receiver side: blocks until `unpark` is called or `timeout` passes. May return early for any reason; the
    /// receiver checks the channel again and parks again if it is still empty.
    fn park(&self, timeout: Option<Duration>);

    /// Sender side, any thread: wakes the receiver. At most one call runs at a time.
    fn unpark(&self);
}

/// A [`GkWaker`] that can also wake an async task, for [`GkReceiver::poll_recv`](crate::GkReceiver::poll_recv).
///
/// While a sender is still inside [`unpark`](GkWaker::unpark) from an earlier sleep, `poll_recv` can't call
/// [`register`](Self::register), and it does not wait until it can. The channel then keeps a clone of the task's waker
/// itself, and the next sender wakes that task directly: for such a sleep neither `register` nor `unpark` is called. So
/// don't count on `unpark` for anything but waking the registered task.
pub trait GkAsyncWaker: GkWaker {
    /// Receiver side, before returning `Pending`: remember the task to wake.
    fn register(&mut self, waker: &Waker);
}

// ==== Thread Waker Definition ====

/// The default [`GkWaker`]: `std::thread::park` and `Thread::unpark`. Follows the receiver if it moves threads.
#[derive(Debug)]
pub struct GkThreadWaker {
    thread: Thread,
}

impl Default for GkThreadWaker {
    fn default() -> Self {
        Self { thread: thread::current() }
    }
}

impl GkWaker for GkThreadWaker {
    #[inline]
    fn prepare(&mut self) {
        let me = thread::current();
        // BRANCH: refresh only if the receiver moved to another thread
        if self.thread.id() != me.id() {
            self.thread = me;
        }
    }

    #[inline]
    fn park(&self, timeout: Option<Duration>) {
        match timeout {
            // BRANCH: until unparked (a stored token returns at once)
            None => thread::park(),
            // BRANCH: bounded sleep
            Some(timeout) => thread::park_timeout(timeout),
        }
    }

    #[inline]
    fn unpark(&self) {
        self.thread.unpark();
    }
}

// ==== Task Waker Definition ====

/// A [`GkAsyncWaker`] for async receivers: `unpark` wakes the task that was registered last.
///
/// It also implements blocking [`park`](GkWaker::park), for a receiver that mixes `recv` and `poll_recv`: the thread
/// then sleeps in short steps of [`step`](Self::step) instead of being unparked.
#[derive(Debug)]
pub struct GkTaskWaker {
    waker: Option<Waker>,
    /// Longest blocking sleep in `park` (default 200 µs).
    pub step: Duration,
}

impl Default for GkTaskWaker {
    fn default() -> Self {
        Self { waker: None, step: Duration::from_micros(200) }
    }
}

impl GkWaker for GkTaskWaker {
    #[inline]
    fn prepare(&mut self) {}

    fn park(&self, timeout: Option<Duration>) {
        thread::sleep(timeout.map_or(self.step, |timeout| timeout.min(self.step)));
    }

    #[inline]
    fn unpark(&self) {
        // BRANCH: a task registered (always, when `poll_recv` published this waker)
        if let Some(waker) = &self.waker {
            waker.wake_by_ref();
        }
    }
}

impl GkAsyncWaker for GkTaskWaker {
    #[inline]
    fn register(&mut self, waker: &Waker) {
        // BRANCH: same task as last time is the common case, and costs no clone
        if !self.waker.as_ref().is_some_and(|known| known.will_wake(waker)) {
            self.waker = Some(waker.clone());
        }
    }
}

// ==== Oneshot Waiting Definition ====

/// What wakes one waiting context: an owned handle, sent to whoever will end the wait, and used up by the wake-up.
///
/// The other half of [`GkWaiter`]. A handle may be woken on any thread, at most once (waking takes it), or never:
/// it is then dropped, on any thread. Waking a context that no longer waits must be harmless.
pub trait GkWakeHandle: Send + 'static {
    /// Ends the wait of the context this handle was made for, now or the next time it waits. May panic; the panic
    /// goes to whoever completed the oneshot, after the value was delivered.
    fn wake(self);
}

/// How one execution context waits: an OS thread, a green thread, a loop that runs other work meanwhile.
///
/// The context that waits keeps the waiter and never shares it. Before it may sleep it asks for a handle, which the
/// oneshot hands to the other side; then it calls `wait`.
///
/// To implement it for a green-thread runtime: `handle` returns what makes the current green thread runnable
/// again (its id and a reference to the run queue), and `wait` switches to the scheduler until that happened.
pub trait GkWaiter {
    /// The handle that wakes this context.
    type Handle: GkWakeHandle;

    /// A handle for the wait that follows. Called on the waiting context, with nothing registered yet. May panic:
    /// the oneshot is then as before the call.
    fn handle(&mut self) -> Self::Handle;

    /// Suspends the context until a handle from [`handle`](Self::handle) was woken, or `timeout` passed. A wake-up
    /// that came before this call must end it at once (as `std::thread::park` does with its token), or the call
    /// must return by itself within a bounded time. It may return early for any reason: the oneshot looks again
    /// and, if nothing arrived, calls `wait` again with the same handle still registered.
    fn wait(&mut self, timeout: Option<Duration>);
}

/// [`GkWaiter`] for an OS thread: `std::thread::park`. Use it on the thread that waits.
#[derive(Clone, Copy, Debug, Default)]
pub struct GkThreadWaiter;

/// The handle of [`GkThreadWaiter`]: unparks the thread.
#[derive(Debug)]
pub struct GkThreadWakeHandle(wait_thread::Thread);

/// [`GkWaiter`] for an OS thread whose handle is a [`Waker`], so one oneshot type serves threads and async tasks.
/// It belongs to the thread that created it (it is not `Send`). Creating it allocates once; waiting does not.
pub struct GkTaskThreadWaiter {
    /// Unparks the thread that created this waiter.
    waker: Waker,
    /// The waker unparks the thread that created it, so the waiter stays on that thread.
    _not_send: PhantomData<*const ()>,
}

/// The `Waker` of [`GkTaskThreadWaiter`]: unparks one thread.
struct ThreadWake(wait_thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

impl GkTaskThreadWaiter {
    /// A waiter for the current thread.
    pub fn new() -> Self {
        Self { waker: Waker::from(Arc::new(ThreadWake(wait_thread::current()))), _not_send: PhantomData }
    }
}

impl Default for GkTaskThreadWaiter {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for GkTaskThreadWaiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkTaskThreadWaiter").finish_non_exhaustive()
    }
}

impl GkWakeHandle for GkThreadWakeHandle {
    #[inline]
    fn wake(self) {
        self.0.unpark();
    }
}

impl GkWakeHandle for Waker {
    /// Wakes the task (or whatever made the `Waker`).
    #[inline]
    fn wake(self) {
        Waker::wake(self);
    }
}

impl GkWaiter for GkThreadWaiter {
    type Handle = GkThreadWakeHandle;

    #[inline]
    fn handle(&mut self) -> GkThreadWakeHandle {
        GkThreadWakeHandle(wait_thread::current())
    }

    #[inline]
    fn wait(&mut self, timeout: Option<Duration>) {
        park(timeout);
    }
}

impl GkWaiter for GkTaskThreadWaiter {
    type Handle = Waker;

    #[inline]
    fn handle(&mut self) -> Waker {
        self.waker.clone()
    }

    #[inline]
    fn wait(&mut self, timeout: Option<Duration>) {
        park(timeout);
    }
}

/// Parks the current thread until it is unparked (a stored token returns at once) or `timeout` passed.
#[inline]
fn park(timeout: Option<Duration>) {
    match timeout {
        // BRANCH: until unparked
        None => wait_thread::park(),
        // BRANCH: bounded sleep
        #[cfg(not(gk_loom))]
        Some(timeout) => thread::park_timeout(timeout),
        // Loom has no clock: returning early is allowed, and loom must be told that another thread has to run.
        #[cfg(gk_loom)]
        Some(_) => loom::thread::yield_now(),
    }
}
