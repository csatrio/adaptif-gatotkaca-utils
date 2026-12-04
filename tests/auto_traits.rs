//! The auto traits of every public type, checked when this file is compiled. They are part of the API, and a private
//! field can change them without any public signature changing: 0.17.1 nearly shipped with `GkSender` and `GkReceiver`
//! no longer `UnwindSafe`. A change here is a decision to record in the changelog, never an edit to make a build pass.

use adaptif_gatotkaca_utils::*;

use std::{
    marker::PhantomData,
    panic::{RefUnwindSafe, UnwindSafe},
    sync::atomic::{AtomicPtr, AtomicU32, Ordering},
};

// Only named in the table below.
#[allow(dead_code)]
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

// Only named in the table below.
#[allow(dead_code)]
struct Counted(AtomicU32);

impl GkIntrinsicRefCounted for Counted {
    fn set_ref_count(&self, val: u32, ordering: Ordering) {
        self.0.store(val, ordering)
    }

    fn inc_ref_count(&self, ordering: Ordering) -> u32 {
        self.0.fetch_add(1, ordering)
    }

    fn dec_ref_count(&self, ordering: Ordering) -> u32 {
        self.0.fetch_sub(1, ordering)
    }

    fn get_ref_count(&self, ordering: Ordering) -> u32 {
        self.0.load(ordering)
    }
}

/// Whether `$type` implements `$bound`, as a constant: the inherent constant exists only with the bound, and hides the
/// trait's `false`.
macro_rules! implements {
    ($type:ty, $bound:path) => {{
        #[allow(dead_code)]
        struct Probe<X: ?Sized>(PhantomData<X>);
        #[allow(dead_code)]
        trait Not {
            const IS: bool = false;
        }
        impl<X: ?Sized> Not for Probe<X> {}
        #[allow(dead_code)]
        impl<X: ?Sized + $bound> Probe<X> {
            const IS: bool = true;
        }
        <Probe<$type>>::IS
    }};
}

/// Fails to compile unless `$type` is `Send`, `Sync`, `Unpin`, `UnwindSafe` and `RefUnwindSafe` exactly as listed.
macro_rules! auto_traits {
    ($($type:ty: [$send:literal, $sync:literal, $unpin:literal, $unwind:literal, $ref_unwind:literal];)*) => {
        $(const _: () = {
            assert!(implements!($type, Send) == $send, concat!("Send changed: ", stringify!($type)));
            assert!(implements!($type, Sync) == $sync, concat!("Sync changed: ", stringify!($type)));
            assert!(implements!($type, Unpin) == $unpin, concat!("Unpin changed: ", stringify!($type)));
            assert!(implements!($type, UnwindSafe) == $unwind, concat!("UnwindSafe changed: ", stringify!($type)));
            assert!(implements!($type, RefUnwindSafe) == $ref_unwind, concat!("RefUnwindSafe changed: ", stringify!($type)));
        };)*
    };
}

// The values of 0.17.0.           [Send,  Sync,  Unpin, UnwindSafe, RefUnwindSafe]
auto_traits! {
    FastU64Map<String>:            [true,  true,  true,  true,  true];
    GkRefCounted<Counted>:         [true,  true,  true,  true,  true];
    GkHeapMemory:                  [true,  true,  true,  true,  true];
    GkRegionMemory:                [true,  true,  true,  true,  true];
    GkRegionError:                 [true,  true,  true,  true,  true];
    GkThreadWaker:                 [true,  true,  true,  true,  true];
    GkTaskWaker:                   [true,  true,  true,  true,  true];
    GkTreiberChannelConfig:        [true,  true,  true,  true,  true];
    GkTreiberChannelError:         [true,  true,  true,  true,  true];
    GkTrySendError<String>:        [true,  true,  true,  true,  true];
    GkTreiberChannel<String>:      [true,  true,  true,  true,  true];
    GkSender<String>:              [true,  false, true,  true,  false];
    GkReceiver<String>:            [true,  false, true,  true,  false];
    GkTreiberChannel<String, GkTaskWaker, GkRegionMemory>: [true, true, true, true, true];
    GkSender<String, GkTaskWaker, GkRegionMemory>:         [true, false, true, true, false];
    GkReceiver<String, GkTaskWaker, GkRegionMemory>:       [true, false, true, true, false];
    GkRecvFuture<'static, String, GkTaskWaker, GkHeapMemory>: [true, false, true, false, false];
    GkTreiberMpmcConfig:           [true,  true,  true,  true,  true];
    GkTreiberMpmc<Job>:            [true,  true,  true,  true,  true];
    GkTreiberMpmc<Job, GkRegionMemory>: [true, true, true, true, true];
    GkMpmcLane<Job>:               [true,  false, true,  true,  false];
    GkMpmcChain<'static, Job>:     [false, false, true,  true,  true];
    GkParkingStack<Job>:           [true,  true,  true,  true,  true];
    GkParkingQueue<Job>:           [true,  true,  true,  true,  true];
    GkQueueFull:                   [true,  true,  true,  true,  true];
    TreiberQueue<Job>:             [true,  true,  true,  true,  true];
    TreiberStackIterator<Job>:     [true,  false, true,  true,  true];
}

// New in 0.18.0.                   [Send,  Sync,  Unpin, UnwindSafe, RefUnwindSafe]
auto_traits! {
    GkTreiberPoolConfig:           [true,  true,  true,  true,  true];
    GkTreiberPool<Job>:            [true,  false, true,  true,  false];
    GkTreiberPool<Job, GkRegionMemory>: [true, false, true, true, false];
    GkPoolBox<Job>:                [true,  true,  true,  true,  true];
    GkThreadWaiter:                [true,  true,  true,  true,  true];
    GkThreadWakeHandle:            [true,  true,  true,  true,  true];
    GkTaskThreadWaiter:            [false, false, true,  true,  true];
    GkOneshotSlot<String>:         [true,  true,  true,  true,  true];
    GkOneshotSlot<String, std::task::Waker>: [true, true, true, true, true];
    GkOneshotAbandoned<String, GkThreadWakeHandle>: [true, true, true, true, true];
    GkOneshotNode<String>:         [true,  true,  true,  false, false];
    GkOneshotSender<String>:       [true,  false, true,  true,  true];
    GkOneshotReceiver<String>:     [true,  false, true,  true,  true];
    GkOneshotSender<String, std::task::Waker, String>:   [true, false, true, true, true];
    GkOneshotReceiver<String, std::task::Waker, String>: [true, false, true, true, true];
}

/// What a user writes, and what stopped compiling when the two types lost `UnwindSafe`.
#[test]
fn a_sender_and_a_receiver_can_cross_catch_unwind() {
    let channel = GkTreiberChannel::<u64>::new();
    let mut receiver = channel.receiver().unwrap();
    let mut sender = channel.sender().unwrap();
    assert!(std::panic::catch_unwind(move || sender.send(1)).unwrap().is_ok());
    assert_eq!(std::panic::catch_unwind(move || receiver.recv()).unwrap().unwrap(), 1);
}

/// The same for the two ends of a oneshot.
#[test]
fn the_two_ends_of_a_oneshot_can_cross_catch_unwind() {
    let (tx, rx) = gk_oneshot::<u64, GkThreadWakeHandle>();
    assert!(std::panic::catch_unwind(move || tx.send(1)).unwrap().is_ok());
    assert_eq!(std::panic::catch_unwind(move || rx.recv(&mut GkThreadWaiter)).unwrap().unwrap(), 1);
}
