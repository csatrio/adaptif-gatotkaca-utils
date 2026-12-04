# Use sccache / mold only when installed. mold: unix except Apple (Apple's ld is already fast and mold does not support it).
# Empty RUSTC_WRAPPER is ignored by cargo, which then falls back to ~/.cargo/config.toml.
export RUSTC_WRAPPER := `command -v sccache || true`
export RUSTFLAGS := if os() == "macos" { "" } else if os_family() == "unix" { `command -v mold >/dev/null && echo "-C link-arg=-fuse-ld=mold" || true` } else { "" }

# Format the crate (rustfmt.toml). Comments and strings are not wrapped: keep them within 140 columns by hand.
fmt:
    cargo fmt

# Format, lints (default and loom cfg), no trait objects: the fast gate for every change
check: no-dyn
    cargo fmt --check && cargo clippy --all-targets -- -D warnings
    CARGO_TARGET_DIR=target/loom RUSTFLAGS="--cfg gk_loom" cargo clippy --all-targets -- -D warnings

# No `dyn` (AGENTS.md): the word in any Rust file, or in the fenced code of README.md and AGENTS.md (prose may name it).
# Several types in one place: `gk_dispatch!`; one type: a generic.
no-dyn:
    #!/usr/bin/env sh
    hits=$(grep -rnw dyn --include='*.rs' src tests benches; awk '/^```/ { code = !code; next } code && /(^|[^A-Za-z0-9_])dyn([^A-Za-z0-9_]|$)/ { print FILENAME ":" FNR ": " $0 }' README.md AGENTS.md)
    if [ -n "$hits" ]; then printf '%s\n' "$hits" "error: \`dyn\` is not allowed: use gk_dispatch! or a generic (AGENTS.md)" >&2; exit 1; fi

# All tests, README.md and AGENTS.md examples included
test:
    cargo test

# Loom models of the parking types, the consumer protocol, the channel itself, and a copy of its parked outboxes
# (separate target dir: the cfg changes every crate's build)
loom:
    CARGO_TARGET_DIR=target/loom RUSTFLAGS="--cfg gk_loom" cargo test --release --test loom_parking --test loom_channel_park --test loom_channel --test loom_pool --test loom_oneshot

# Miri (nightly) on the Treiber, MPMC and channel suites: UB, data races, leaks. Shrink workloads under cfg(miri), not here.
miri:
    CARGO_TARGET_DIR=target/miri cargo +nightly miri test --lib --test treiber_parking --test treiber_publish --test treiber_iterator --test treiber_mpmc --test treiber_pool
    CARGO_TARGET_DIR=target/miri cargo +nightly miri test --test treiber_channel_progress --test treiber_channel --test treiber_channel_hooks --test treiber_channel_leak --test treiber_channel_layout --test treiber_channel_nodes --test treiber_oneshot_slot --test treiber_oneshot
    # A zero-sized waker in a release build, where no debug assertion stops a request for zero bytes before the allocator.
    CARGO_TARGET_DIR=target/miri cargo +nightly miri test --release --test treiber_channel_layout
    # Forced interleavings whose faults show only where a freed address is handed out again, so Miri is told to do that,
    # and not to fail a weak compare-and-swap by chance. The stacks, the job queue and the channel's registry make
    # pointers again from addresses, which `-Zmiri-strict-provenance` refuses: don't set it for code that runs them.
    # A filter that matches nothing passes, so the line fails unless at least ten tests ran.
    CARGO_TARGET_DIR=target/miri MIRIFLAGS="-Zmiri-permissive-provenance -Zmiri-address-reuse-rate=1.0 -Zmiri-address-reuse-cross-thread-rate=0.0 -Zmiri-compare-exchange-weak-failure-rate=0.0" bash -c 'out=$(cargo +nightly miri test --lib reused_address -- --ignored 2>&1); status=$?; printf "%s\n" "$out"; [ $status -eq 0 ] && printf "%s\n" "$out" | grep -Eq "test result: ok\. [1-9][0-9]+ passed"'

# Rustdoc with warnings as errors, public API only
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# Minimum supported Rust version (rust-version in Cargo.toml); needs the 1.85 toolchain installed
msrv:
    cargo +1.85 check --all-targets

# Packaging dry run: the crate must build from its package contents
publish-dry:
    cargo publish --dry-run

# Benchmarks (criterion, benches/treiber.rs and the tests/bench_* files)
bench-rust:
    cargo bench

# Single gate before declaring work done: format, lints, tests, loom, docs, MSRV, packaging. Miri is separate: `just miri`
verify: check test loom doc msrv publish-dry
