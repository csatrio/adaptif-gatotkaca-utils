//! [`gk_dispatch!`](crate::gk_dispatch): mixed jobs in one queue, field or slot, with neither a box nor a vtable.
//!
//! This crate allows no trait objects (see `AGENTS.md`). Where values of different types must share one container
//! (a run loop's job queue, a value's drop action, a factory that returns one of several allocators), declare them
//! with `gk_dispatch!`: each case becomes a variant of an enum, with its captures as named fields, and one method
//! matches on the variant and runs that case's body directly. The enum is sized by its largest case and lives
//! inline (no allocation per job), and every call is a `match` the optimiser can see through.
//!
//! Where every call site has one concrete type, a generic parameter or `impl Trait` is simpler still: use the
//! macro when several types meet in one place.

/// Declares an enum whose variants are the cases of one operation, and the method that runs them.
///
/// ```text
/// gk_dispatch! {
///     #[attributes]                       // forwarded to the enum (docs, derives)
///     vis enum Name<'a, T, ..>            // parameters only: bounds go in `where`
///         where Type: Trait, ..           // optional; one trait path per predicate
///     {
///         #[attributes]                   // forwarded to the method
///         fn method(self | &self | &mut self, arg: Type, ..) -> Ret;
///         #[attributes] Case { field: Type, .. } => body,
///         #[attributes] Unit => body,
///     }
/// }
/// ```
///
/// - Each case is a variant with named fields, or none. Its body is an expression that sees the fields as variables
///   (moved out with `self`, borrowed with `&self` / `&mut self`) and the method's arguments.
/// - The method's visibility is the enum's. Its body is one `match self` with an arm per case, in the order written:
///   no allocation, no indirect call. A `?` or `return` in a case's body acts on that method.
/// - At least one case, each followed by a comma (also after a `{ .. }` body, unlike a `match` arm). Tuple variants
///   are not accepted: name the fields.
/// - The expansion names nothing outside the input (`Self`, the variants, the input's own types), so a caller's
///   `Result` or `Option` alias cannot change it, and it needs nothing from this crate at run time.
/// - Unused fields or arguments in a case raise no warning (`allow(unused_variables)` on the method only).
///
/// A run loop's queue that holds two kinds of job:
///
/// ```
/// use adaptif_gatotkaca_utils::gk_dispatch;
/// use std::{cell::RefCell, collections::VecDeque, rc::Rc};
///
/// gk_dispatch! {
///     /// A job of the run loop.
///     enum Job {
///         fn run(self);
///         /// Records its name.
///         Record { log: Rc<RefCell<Vec<&'static str>>>, name: &'static str } => log.borrow_mut().push(name),
///         Nothing => {},
///     }
/// }
///
/// let log = Rc::new(RefCell::new(Vec::new()));
/// let mut jobs = VecDeque::from([Job::Record { log: log.clone(), name: "a" }, Job::Nothing]);
/// jobs.push_back(Job::Record { log: log.clone(), name: "b" });
/// while let Some(job) = jobs.pop_front() {
///     job.run();
/// }
/// assert_eq!(*log.borrow(), ["a", "b"]);
/// ```
///
/// A method with arguments and a result, called many times (`&mut self`), on a generic enum:
///
/// ```
/// use adaptif_gatotkaca_utils::gk_dispatch;
///
/// gk_dispatch! {
///     pub enum Counter<T> where T: Copy, T: std::ops::Add<Output = T> {
///         fn next(&mut self, step: T) -> T;
///         Up { at: T } => { *at = *at + step; *at },
///         Fixed { at: T } => *at,
///     }
/// }
///
/// let mut counters = [Counter::Up { at: 1 }, Counter::Fixed { at: 7 }];
/// let seen: Vec<u32> = counters.iter_mut().map(|c| c.next(2)).collect();
/// assert_eq!(seen, [3, 7]);
/// assert_eq!(counters[0].next(2), 5);
/// ```
///
/// The method must take `self`, `&self` or `&mut self` first:
///
/// ```compile_fail
/// adaptif_gatotkaca_utils::gk_dispatch! {
///     enum Job {
///         fn run(value: u64);
///         Only => {},
///     }
/// }
/// ```
#[macro_export]
macro_rules! gk_dispatch {
    // The method, by receiver. `self` is written here, in the expansion, so the signature and the `match` agree.
    (@method [$($head:tt)*] [self $(, $arg:ident : $arg_ty:ty)* $(,)?] [$($ret:ty)?] { $($arms:tt)* }) => {
        #[allow(unused_variables)]
        $($head)* (self $(, $arg: $arg_ty)*) $(-> $ret)? {
            match self { $($arms)* }
        }
    };
    (@method [$($head:tt)*] [&self $(, $arg:ident : $arg_ty:ty)* $(,)?] [$($ret:ty)?] { $($arms:tt)* }) => {
        #[allow(unused_variables)]
        $($head)* (&self $(, $arg: $arg_ty)*) $(-> $ret)? {
            match self { $($arms)* }
        }
    };
    (@method [$($head:tt)*] [&mut self $(, $arg:ident : $arg_ty:ty)* $(,)?] [$($ret:ty)?] { $($arms:tt)* }) => {
        #[allow(unused_variables)]
        $($head)* (&mut self $(, $arg: $arg_ty)*) $(-> $ret)? {
            match self { $($arms)* }
        }
    };
    (@method $($rest:tt)*) => {
        ::core::compile_error!(
            "gk_dispatch!: the method takes `self`, `&self` or `&mut self` first, then `name: Type` arguments"
        );
    };
    (
        $(#[$attr:meta])*
        $vis:vis enum $name:ident $(<$($param:tt),+ $(,)?>)? $(where $($bound_ty:ty : $bound:path),+ $(,)?)? {
            $(#[$method_attr:meta])*
            fn $method:ident ($($signature:tt)*) $(-> $ret:ty)?;
            $(
                $(#[$case_attr:meta])*
                $case:ident $({ $($field:ident : $field_ty:ty),* $(,)? })? => $body:expr
            ),+ $(,)?
        }
    ) => {
        $(#[$attr])*
        $vis enum $name $(<$($param),+>)? $(where $($bound_ty: $bound),+)? {
            $(
                $(#[$case_attr])*
                $case $({ $($field: $field_ty),* })?,
            )+
        }

        impl $(<$($param),+>)? $name $(<$($param),+>)? $(where $($bound_ty: $bound),+)? {
            $crate::gk_dispatch!(
                @method [$(#[$method_attr])* $vis fn $method] [$($signature)*] [$($ret)?]
                { $(Self::$case $({ $($field),* })? => $body,)+ }
            );
        }
    };
    ($($input:tt)*) => {
        ::core::compile_error!(
            "gk_dispatch!: expected `vis enum Name<..> where .. { fn method(self, ..) -> Ret; Case { field: Type, .. } => body, .. }` \
             (a comma after every case, also after a `{ .. }` body)"
        );
    };
}
