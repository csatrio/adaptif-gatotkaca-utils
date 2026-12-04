//! The handle-count limit of `GkSharedRef` and `GkMpmcRef`: where it lies, that passing it aborts, and that the
//! checked increments still count.

use super::{handle_limit_passed, retained};
use crate::{GkRegionMemory, GkThreadWaker, GkTreiberChannel, GkTreiberChannelConfig, GkTreiberMpmc, GkTreiberMpmcConfig, TreiberNode};

use std::{process::Command, ptr::NonNull, sync::atomic::AtomicPtr};

/// Set in the child process of `a_count_over_the_limit_aborts`.
const CHILD: &str = "GK_RETAIN_CHILD";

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

#[test]
fn a_count_at_the_limit_may_still_be_raised() {
    assert!(!handle_limit_passed(isize::MAX as usize));
    assert!(handle_limit_passed(isize::MAX as usize + 1));
    assert!(!handle_limit_passed(0));
    retained(1);
}

/// The child calls `retained` above the limit and would exit with 0 if that returned. The parent sees how it ended: an
/// abort is neither success nor libtest's failure code 101 (a panic).
#[test]
#[cfg_attr(miri, ignore = "starts a process")]
fn a_count_over_the_limit_aborts() {
    // BRANCH: the child process
    if std::env::var_os(CHILD).is_some() {
        retained(isize::MAX as usize + 1);
        std::process::exit(0);
    }
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "treiber_channel::retain_tests::a_count_over_the_limit_aborts", "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(text.contains("running 1 test"), "the child did not run this test (was it renamed or moved?):\n{text}");
    assert!(!out.status.success(), "the child survived a count over the limit:\n{text}");
    assert_ne!(out.status.code(), Some(101), "the child panicked instead of aborting:\n{text}");
}

#[test]
fn a_cloned_channel_and_queue_still_count_their_handles() {
    let mut buffer = vec![0u64; 64 * 1024];
    let base = NonNull::new(buffer.as_mut_ptr().cast::<u8>()).unwrap();
    // Safety: the buffer outlives the channel and the queue, and nothing else uses it.
    let region = unsafe { GkRegionMemory::new(base, buffer.len() * 8) }.unwrap();

    let config = GkTreiberChannelConfig::DEFAULT.with_slab_nodes(64).with_grow_nodes(64);
    let channel = GkTreiberChannel::<u64, GkThreadWaker, _>::with_memory(config, region).unwrap();
    let mut channels: Vec<_> = (0..3).map(|_| channel.clone()).collect();
    let queue = GkTreiberMpmc::<Job, _>::with_memory(GkTreiberMpmcConfig::DEFAULT.with_max_lanes(4).with_max_chains(8), region).unwrap();
    let mut queues: Vec<_> = (0..3).map(|_| queue.clone()).collect();
    let in_use = region.in_use();
    assert!(in_use > 0);

    // A count that is too low frees the state at one of these drops, while the last handles still use it.
    let last = (channels.pop(), queues.pop());
    drop((channel, channels, queue, queues));
    assert_eq!(region.in_use(), in_use, "a handle count is too low: the shared state was freed under a live handle");
    // A count that is too high never frees it.
    drop(last);
    assert_eq!(region.in_use(), 0, "a handle count is too high: the shared state was not freed");
}
