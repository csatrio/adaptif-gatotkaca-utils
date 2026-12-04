//! `gk_dispatch!` from outside the crate: every receiver, arguments and results, generics, attributes, and an
//! expansion that does not depend on the caller's prelude.

use adaptif_gatotkaca_utils::gk_dispatch;
use std::{cell::Cell, rc::Rc};

/// Names a careless expansion would pick up from the caller instead of std.
#[allow(dead_code)]
mod shadowed {
    use adaptif_gatotkaca_utils::gk_dispatch;

    pub struct Result;
    pub struct Option;
    pub struct Vec;
    pub struct Ok;
    pub struct Some;

    gk_dispatch! {
        /// Compiles where `Result`, `Option`, `Vec`, `Ok` and `Some` are not std's.
        #[derive(Debug, Clone, Copy, PartialEq)]
        pub enum Shape {
            /// Forwarded to the method.
            #[inline]
            fn area(&self) -> u64;
            /// A square.
            Square { side: u64 } => side * side,
            Rect { w: u64, h: u64 } => w * h,
            Empty => 0,
        }
    }
}

use shadowed::Shape;

/// Attributes reach the enum (derives, docs) and the method; the method takes `&self` and is public.
#[test]
fn shared_receiver_and_forwarded_attributes() {
    let shapes = [Shape::Square { side: 3 }, Shape::Rect { w: 2, h: 5 }, Shape::Empty];
    let areas: std::vec::Vec<u64> = shapes.iter().map(Shape::area).collect();
    assert_eq!(areas, [9, 10, 0]);
    assert_eq!(shapes[0], shapes[0].clone());
    assert_eq!(format!("{:?}", shapes[2]), "Empty");
}

gk_dispatch! {
    enum Job {
        fn run(self, log: &mut std::vec::Vec<String>);
        Push { text: String } => log.push(text),
        Count { runs: Rc<Cell<u32>> } => runs.set(runs.get() + 1),
        Panic => panic!("this case runs only when chosen"),
    }
}

/// `self` moves the fields out; each body runs once per call and only for its own case.
#[test]
fn by_value_receiver_runs_each_body_once() {
    let runs = Rc::new(Cell::new(0));
    let mut log = std::vec::Vec::new();
    for job in [Job::Push { text: "a".to_string() }, Job::Count { runs: runs.clone() }, Job::Count { runs: runs.clone() }] {
        job.run(&mut log);
    }
    assert_eq!((log, runs.get()), (vec!["a".to_string()], 2));
    // Dropped without running: its body does not run.
    drop(Job::Panic);
}

gk_dispatch! {
    enum Cursor<'a, T> where T: Copy {
        fn take(&mut self, extra: usize) -> std::option::Option<T>;
        Slice { items: &'a [T], at: usize } => {
            let item = items.get(*at).copied();
            *at += 1 + extra;
            item
        },
        Repeat { item: T } => std::option::Option::Some(*item),
    }
}

/// `&mut self` with a lifetime and a bounded type parameter: the fields are borrowed mutably.
#[test]
fn mutable_receiver_with_lifetime_and_generics() {
    let data = [10, 20, 30, 40];
    let mut slice = Cursor::Slice { items: &data, at: 0 };
    assert_eq!(slice.take(0), std::option::Option::Some(10));
    assert_eq!(slice.take(1), std::option::Option::Some(20));
    assert_eq!(slice.take(0), std::option::Option::Some(40));
    assert_eq!(slice.take(0), std::option::Option::None);
    let mut repeat: Cursor<'_, char> = Cursor::Repeat { item: 'x' };
    assert_eq!((repeat.take(5), repeat.take(5)), (std::option::Option::Some('x'), std::option::Option::Some('x')));
}

gk_dispatch! {
    enum Parse {
        fn parse(&self, text: &str) -> std::result::Result<u64, String>;
        Decimal => text.parse::<u64>().map_err(|e| e.to_string()),
        Hex => {
            let digits = text.strip_prefix("0x").ok_or("no 0x")?;
            u64::from_str_radix(digits, 16).map_err(|e| e.to_string())
        },
    }
}

/// A `?` in a case returns from the method, as documented.
#[test]
fn question_mark_returns_from_the_method() {
    assert_eq!(Parse::Decimal.parse("42"), Ok(42));
    assert_eq!(Parse::Hex.parse("0x2a"), Ok(42));
    assert_eq!(Parse::Hex.parse("2a"), Err("no 0x".to_string()));
}

/// The enum gets the auto traits of its fields, as a boxed closure with `+ Send` would have required.
#[test]
fn auto_traits_follow_the_fields() {
    fn is_send<T: Send>() {}
    is_send::<Shape>();
    is_send::<Parse>();
    // `Job` holds an `Rc`, so it is not `Send`; nothing in the expansion adds or removes that.
}
