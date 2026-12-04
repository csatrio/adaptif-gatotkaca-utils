//! What a sender's nodes cost when they are not used (measurement, `--ignored`):
//! `cargo test --release --test bench_treiber_channel_nodes -- --ignored --nocapture --test-threads=1`
//!
//! - sender churn: create a sender, send one `u64`, drop it, while a receiver thread drains; nanoseconds per round, for
//!   several `slab_nodes`. A sender that writes its whole slab when it is created pays for the slab here.
//! - idle senders: `IDLE_SENDERS` senders exist and one of them sends `MESSAGES` `u64`s to a receiver that drains;
//!   M msgs/s, against one sender alone as the control. The receiver visits every sender on each lap.
//!
//! Only API that exists in 0.17.1, so the same file runs in an older copy of the crate. Median of `ROUNDS` runs. Every
//! run is bounded by `RUN_LIMIT`.

// ==== Import Definition ====

use adaptif_gatotkaca_utils::treiber_channel::{GkTreiberChannel, GkTreiberChannelConfig};

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

// ==== Parameters ====

const ROUNDS: usize = 5;
const CHURN_ROUNDS: u64 = 20_000;
const CHURN_SLABS: [usize; 3] = [64, 4096, 65_536];
/// How many rounds the churn may run ahead of the receiver. Each round leaves a thread channel (and its slab) that only
/// the receiver frees, so this bounds the memory of a run (64 slabs of 1 MiB at most).
const CHURN_LAG: u64 = 64;
const IDLE_SENDERS: usize = 256;
const MESSAGES: u64 = 500_000;
const RUN_LIMIT: Duration = Duration::from_secs(120);

// ==== Helpers ====

/// Runs `f` on a thread; the benchmark fails instead of hanging if it takes longer than `RUN_LIMIT`.
fn within_limit<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(RUN_LIMIT).expect("benchmark run timed out")
}

fn median(mut runs: Vec<f64>) -> f64 {
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    runs[runs.len() / 2]
}

// ==== Sender churn ====

/// Nanoseconds per round of: create a sender, send one value, drop the sender.
fn churn(slab_nodes: usize) -> f64 {
    within_limit(move || {
        let channel = GkTreiberChannel::<u64>::with_config(GkTreiberChannelConfig::DEFAULT.with_slab_nodes(slab_nodes)).unwrap();
        let mut receiver = channel.receiver().unwrap();
        let received = Arc::new(AtomicU64::new(0));
        let drained = Arc::clone(&received);
        let drain = thread::spawn(move || {
            let mut count = 0;
            while count < CHURN_ROUNDS {
                // BRANCH: between two rounds no sender may exist, and the receiver reports the disconnect
                if receiver.recv().is_ok() {
                    count += 1;
                    drained.store(count, Ordering::Relaxed);
                } else {
                    thread::yield_now();
                }
            }
        });
        let start = Instant::now();
        for round in 0..CHURN_ROUNDS {
            // BRANCH: the receiver fell behind; let it free the thread channels before more are made
            while round - received.load(Ordering::Relaxed) > CHURN_LAG {
                thread::yield_now();
            }
            let mut sender = channel.sender().unwrap();
            sender.send(round).unwrap();
            drop(sender);
        }
        drain.join().unwrap();
        start.elapsed().as_nanos() as f64 / CHURN_ROUNDS as f64
    })
}

#[ignore]
#[test]
fn bench_sender_churn() {
    println!("\nsender churn, ns per round (median of {ROUNDS}; {CHURN_ROUNDS} rounds of create, send one u64, drop)");
    println!("{:>10} {:>12}", "slab_nodes", "ns/round");
    for slab_nodes in CHURN_SLABS {
        let ns = median((0..ROUNDS).map(|_| churn(slab_nodes)).collect());
        println!("{slab_nodes:>10} {ns:>12.0}");
    }
}

// ==== Idle senders ====

/// Messages per second from one sending thread while `idle` other senders exist and send nothing.
fn idle_senders(idle: usize) -> f64 {
    within_limit(move || {
        let channel = GkTreiberChannel::<u64>::new();
        let mut receiver = channel.receiver().unwrap();
        let idle: Vec<_> = (0..idle).map(|_| channel.sender().unwrap()).collect();
        let mut sender = channel.sender().unwrap();
        let start = Instant::now();
        let producer = thread::spawn(move || {
            for i in 0..MESSAGES {
                sender.send(i).unwrap();
            }
        });
        for _ in 0..MESSAGES {
            receiver.recv().unwrap();
        }
        let secs = start.elapsed().as_secs_f64();
        producer.join().unwrap();
        drop(idle);
        MESSAGES as f64 / secs
    })
}

#[ignore]
#[test]
fn bench_idle_senders() {
    println!("\nidle senders, M msgs/s (median of {ROUNDS}; one sender sends {MESSAGES} u64, the others send nothing)");
    println!("{:>8} {:>10}", "senders", "M msgs/s");
    for senders in [IDLE_SENDERS, 1] {
        let rate = median((0..ROUNDS).map(|_| idle_senders(senders - 1)).collect());
        println!("{senders:>8} {:>10.2}", rate / 1e6);
    }
}
