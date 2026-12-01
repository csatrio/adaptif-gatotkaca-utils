//! N producers pushing into one reaper. Run with `cargo bench`.

use adaptif_gatotkaca_utils::{GkParkingStack, GkTreiberPtr, GkTreiberStackIterator, TreiberNode, TreiberStackIterator};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use std::ptr;
use std::sync::atomic::AtomicPtr;
use std::thread;

struct Node {
    next: AtomicPtr<Node>,
}

impl TreiberNode for Node {
    type Value = ();
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }
    fn value(&self) -> &() {
        &()
    }
}

fn nodes(n: usize) -> Vec<*mut Node> {
    (0..n).map(|_| Box::into_raw(Box::new(Node { next: AtomicPtr::new(ptr::null_mut()) }))).collect()
}

struct SendPtrs(Vec<*mut Node>);
unsafe impl Send for SendPtrs {}

fn bench(c: &mut Criterion) {
    const PER_PRODUCER: usize = 20_000;
    for producers in [1usize, 4, 8] {
        c.bench_function(&format!("push_to_stack/{producers}_producers"), |b| {
            b.iter_batched(
                || (0..producers).map(|_| SendPtrs(nodes(PER_PRODUCER))).collect::<Vec<_>>(),
                |batches| {
                    let stack: AtomicPtr<Node> = AtomicPtr::new(ptr::null_mut());
                    thread::scope(|s| {
                        for batch in batches {
                            let stack = &stack;
                            s.spawn(move || {
                                let batch = batch;
                                for p in batch.0 {
                                    stack.push_to_stack(p);
                                }
                            });
                        }
                    });
                    // iterator() drops (frees) every node.
                    stack.reap_all().iterator().for_each(|p| drop(unsafe { Box::from_raw(p) }));
                },
                BatchSize::LargeInput,
            )
        });
    }
}

/// One thread pushes 10k nodes; then the reaper takes them and walks the chain.
fn walk(c: &mut Criterion) {
    const N: usize = 10_000;
    c.bench_function("reap_and_iterate/10k", |b| {
        b.iter_batched(
            || {
                let stack: AtomicPtr<Node> = AtomicPtr::new(ptr::null_mut());
                nodes(N).into_iter().for_each(|p| stack.push_to_stack(p));
                stack
            },
            |stack| {
                // Walks the whole chain; iterator() frees nothing until a node is dropped here.
                let mut count = 0;
                for p in stack.reap_all().iterator() {
                    count += 1;
                    drop(unsafe { Box::from_raw(p) });
                }
                assert_eq!(count, N);
            },
            BatchSize::LargeInput,
        )
    });
}

/// The same, newest first (`reversed_iterator`: one pass, no reversal), for a small and a large batch.
fn reversed(c: &mut Criterion) {
    for n in [64usize, 10_000] {
        c.bench_function(&format!("reap_reversed/{n}"), |b| {
            b.iter_batched(
                || {
                    let stack: AtomicPtr<Node> = AtomicPtr::new(ptr::null_mut());
                    nodes(n).into_iter().for_each(|p| stack.push_to_stack(p));
                    stack
                },
                |stack| {
                    let mut count = 0;
                    for p in stack.reap_all().reversed_iterator() {
                        count += 1;
                        drop(unsafe { Box::from_raw(p) });
                    }
                    assert_eq!(count, n);
                },
                BatchSize::SmallInput,
            )
        });
    }
}

/// A parking stack's consumer turn: 64 pushes, then reap, reverse and walk, as an event loop does per wake-up.
fn parking(c: &mut Criterion) {
    const N: usize = 64;
    c.bench_function("parking_push_reap/64", |b| {
        let stack = GkParkingStack::<Node>::new();
        b.iter_batched(
            || nodes(N),
            |batch| {
                for p in batch {
                    // Safety: a fresh node, in no other stack.
                    let _ = unsafe { stack.push(ptr::NonNull::new_unchecked(p)) };
                }
                let head = stack.reap().unwrap();
                let (oldest, _, count) = Node::reverse_in_place(head.as_ptr());
                assert_eq!(count, N);
                // Safety: the reaped chain is ours.
                for p in unsafe { TreiberStackIterator::from_head(oldest) } {
                    drop(unsafe { Box::from_raw(p) });
                }
                assert!(stack.try_park());
            },
            BatchSize::SmallInput,
        )
    });
}

criterion_group!(benches, bench, walk, reversed, parking);
criterion_main!(benches);
