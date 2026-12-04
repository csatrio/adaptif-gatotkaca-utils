#!/usr/bin/env bash
# The relay that builds adaptif-gatotkaca-utils 0.18.0 (fixes, channel nodes, the node pool, the oneshot, benchmarks,
# documents) from the specifications in oneshot-run/spec: one unattended `claude -p` session per node, in order.
# Prompts: prompt.md here; answers given before the run: decisions.md here; state, logs and events: $RELAY_STATE.
#   ./run.sh start | wait [s] | status | tail [regex] | last <node> | reset <node>... | dry-run | run [--from <node>]
# Read ../RUN.md first. Run ./smoke.sh once before the first start.
# shellcheck disable=SC2034 # the RELAY_ settings are read by relay.sh
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
RELAY_SELF=$here/$(basename "$0")
root=$(git -C "$here" rev-parse --show-toplevel)
cd "$root"

# Settings, before relay.sh reads them: each can be set in the environment, and per node as RELAY_<OPTION>_<node>.
RELAY_NAME=${RELAY_NAME:-oneshot}              # session names are <name>-<node>
RELAY_STATE=${RELAY_STATE:-$root/target/relay} # ignored by git (/target)
RELAY_PROMPTS=$here/prompt.md
RELAY_DECISIONS=$here/decisions.md
RELAY_PERM=${RELAY_PERM:-auto}                   # D1 of decisions.md; bypassPermissions only if the user sets it
RELAY_DENY=${RELAY_DENY:-Agent Task Workflow}    # D5: no subagents
RELAY_BRANCH=${RELAY_BRANCH:-oneshot}            # D3: every node works on this branch, in $root
RELAY_PAUSE=${RELAY_PAUSE:-60}
RELAY_TIMEOUT=${RELAY_TIMEOUT:-10800} # three hours a session; a session cut here is a failed try that the next one continues

lib=${RELAY_LIB:-$here/relay.sh}
# shellcheck source-path=SCRIPTDIR source=relay.sh
source "$lib"

# The commit the work starts from (0.17.1): the old copy for benchmarks is checked out at it, and HEAD must descend from it.
base=${ONESHOT_BASE:-8783c3f2aae75df9f41366cf993b5014c6288035}
plan=$root/oneshot-run
old=$root/target/oneshot/base
relay_var BASE "$base"
relay_var PLAN "$plan"
relay_var SPEC "$plan/spec"
relay_var OLD "$old"
relay_var SCRATCH "$root/target/oneshot/scratch"

# ---- Checks. The runner does not take a status file on trust. <node> <verdict> in; exit 0 passes, 1 is a failed try
# (what is printed goes into the next prompt), 2 stops the relay. Command substitutions do not inherit `set -e`, so
# every step returns by hand.

fail() {
    echo "$*"
    return 1
}

refs() { git for-each-ref refs/remotes refs/tags; }

# ready: before every session. The machine has what the work needs, and the refs that must not move are remembered.
ready() {
    local tool
    for tool in just cargo jq git; do
        command -v "$tool" >/dev/null || fail "$tool is not installed" || return 1
    done
    cargo +nightly miri --version >/dev/null 2>&1 || fail "cargo +nightly miri is not installed (just miri needs it)" || return 1
    cargo +1.85 --version >/dev/null 2>&1 || fail "the 1.85 toolchain is not installed (just msrv needs it)" || return 1
    git cat-file -e "$base^{commit}" 2>/dev/null || fail "the base commit $base is not in this repository" || return 1
    (($(df --output=avail -k "$root" | tail -n 1) > ${ONESHOT_MIN_FREE_KB:-8000000})) || fail "less than 8 GB free under $root" || return 1
    [[ -f $RELAY_STATE/refs.start ]] || refs >"$RELAY_STATE/refs.start"
}

# kept_local: nothing was pushed, fetched or tagged, the branch is the one asked for, and history was not rewritten (D3).
kept_local() {
    local now
    now=$(refs)
    if [[ $now != "$(cat "$RELAY_STATE/refs.start")" ]]; then
        echo "a remote-tracking ref or a tag changed since the relay started (a push, a fetch or a tag; D3 forbids them):" \
            "$(diff <(echo "$now") "$RELAY_STATE/refs.start" | head -n 4 | tr '\n' ' ')"
        return 2
    fi
    [[ $(git symbolic-ref --short -q HEAD) == "$RELAY_BRANCH" ]] || {
        echo "HEAD is not on $RELAY_BRANCH"
        return 2
    }
    git merge-base --is-ancestor "$base" HEAD || {
        echo "HEAD no longer descends from $base: history was rewritten"
        return 2
    }
}

clean_tree() {
    [[ -z $(git status --porcelain) ]] || fail "the working tree has uncommitted changes: $(git status --porcelain | head -n 6 | tr '\n' ' ')"
}

# settled: what every node must leave, whatever its verdict.
settled() {
    kept_local || return $?
    clean_tree || return 1
}

# gate <node>: the project's gate and Miri, run by the runner; the logs stay in the state folder.
gate() {
    local log=$RELAY_STATE/$1
    timeout 2400 just verify >"$log.verify.log" 2>&1 ||
        fail "just verify failed, or ran over 40 minutes. Log: $log.verify.log. Its end: $(tail -n 6 "$log.verify.log" | tr '\n' ' ' | cut -c1-700)" || return 1
    timeout 5400 just miri >"$log.miri.log" 2>&1 ||
        fail "just miri failed, or ran over 90 minutes. Log: $log.miri.log. Its end: $(tail -n 6 "$log.miri.log" | tr '\n' ' ' | cut -c1-700)" || return 1
}

# ran <log> <test file>: that file's tests ran in the log, and at least one passed (a filter that matches nothing passes too).
ran() {
    awk -v f="Running tests/$2.rs " 'index($0, f) { on = 1; next } on && /^test result:/ { print; exit }' "$1" |
        grep -Eq 'ok\. [1-9][0-9]* passed' || fail "no test of tests/$2.rs ran in $1: is the file in the Justfile recipe?"
}

# ran_loom <log> <test file>: as `ran`, for the run under --cfg gk_loom, whose binaries are under target/loom. (`just test`
# also "runs" a loom file, compiled without the cfg and so with no test in it: that run must not count.)
ran_loom() {
    awk -v f="Running tests/$2.rs (target/loom/" 'index($0, f) { on = 1; next } on && /^test result:/ { print; exit }' "$1" |
        grep -Eq 'ok\. [1-9][0-9]* passed' || fail "no model of tests/$2.rs ran under --cfg gk_loom in $1: is the file in the Justfile's loom recipe?"
}

# has <what> <command...>: the command succeeds; lacks: it fails.
has() {
    local what=$1
    shift
    "$@" >/dev/null 2>&1 || fail "missing: $what"
}

lacks() {
    local what=$1
    shift
    ! "$@" >/dev/null 2>&1 || fail "still there: $what"
}

unit_fixes() { # <node>
    has 'version = "0.18.0" in Cargo.toml' grep -q '^version = "0.18.0"' Cargo.toml || return 1
    has '## 0.18.0 in CHANGELOG.md' grep -q '^## 0.18.0' CHANGELOG.md || return 1
    has 'src/treiber_channel/retain_tests.rs' test -f src/treiber_channel/retain_tests.rs || return 1
    has 'the test recv_timeout_with_the_longest_duration_does_not_panic' grep -q 'fn recv_timeout_with_the_longest_duration_does_not_panic' tests/treiber_channel.rs || return 1
    lacks "'Instant::now() + ' in src (recv_timeout must use checked_add)" grep -rq 'Instant::now() + ' src || return 1
}

unit_nodes() {
    lacks 'link_nodes in src (fresh nodes are handed out by a bump pointer)' grep -rq 'link_nodes' src || return 1
    has 'tests/treiber_channel_nodes.rs' test -f tests/treiber_channel_nodes.rs || return 1
    has 'tests/bench_treiber_channel_nodes.rs' test -f tests/bench_treiber_channel_nodes.rs || return 1
    ran "$RELAY_STATE/$1.verify.log" treiber_channel_nodes || return 1
    ran "$RELAY_STATE/$1.miri.log" treiber_channel_nodes || return 1
    # Only the judge measures: the record of old against new must be there before its DONE counts.
    [[ $1 != judge_nodes ]] || has "oneshot-run/bench/02-channel-nodes.md with a line 'Verdict:'" grep -q '^Verdict:' oneshot-run/bench/02-channel-nodes.md || return 1
}

unit_pool() {
    has 'src/treiber_channel/pool.rs' test -f src/treiber_channel/pool.rs || return 1
    has 'GkTreiberPool re-exported in src/lib.rs' grep -q 'GkTreiberPool' src/lib.rs || return 1
    has 'GkTreiberPool and GkPoolBox rows in tests/auto_traits.rs' grep -q 'GkPoolBox' tests/auto_traits.rs || return 1
    has 'Point::PoolGiveBack and its test in src/reused_address_tests.rs' grep -q 'PoolGiveBack' src/reused_address_tests.rs || return 1
    ran "$RELAY_STATE/$1.verify.log" treiber_pool || return 1
    ran_loom "$RELAY_STATE/$1.verify.log" loom_pool || return 1
    ran "$RELAY_STATE/$1.miri.log" treiber_pool || return 1
}

unit_slot() {
    has 'src/treiber_channel/oneshot.rs' test -f src/treiber_channel/oneshot.rs || return 1
    has 'GkWaiter and GkOneshotSlot re-exported in src/lib.rs' grep -q 'GkWaiter' src/lib.rs || return 1
    has 'GkOneshotSlot re-exported in src/lib.rs' grep -q 'GkOneshotSlot' src/lib.rs || return 1
    has 'GkOneshotSlot rows in tests/auto_traits.rs' grep -q 'GkOneshotSlot' tests/auto_traits.rs || return 1
    lacks 'Ordering::SeqCst or a fence in src/treiber_channel/oneshot.rs (both sides decide on one atomic)' grep -Eq 'Ordering::SeqCst|fence\(' src/treiber_channel/oneshot.rs || return 1
    lacks 'a slot function that takes &self where the other side may free the slot' grep -Eq 'fn (complete|close|abandon)\(&self' src/treiber_channel/oneshot.rs || return 1
    ran "$RELAY_STATE/$1.verify.log" treiber_oneshot_slot || return 1
    ran_loom "$RELAY_STATE/$1.verify.log" loom_oneshot || return 1
    ran "$RELAY_STATE/$1.miri.log" treiber_oneshot_slot || return 1
}

unit_oneshot() {
    has 'gk_oneshot re-exported in src/lib.rs' grep -q 'gk_oneshot' src/lib.rs || return 1
    has 'GkOneshotSender rows in tests/auto_traits.rs' grep -q 'GkOneshotSender' tests/auto_traits.rs || return 1
    ran "$RELAY_STATE/$1.verify.log" treiber_oneshot || return 1
    ran_loom "$RELAY_STATE/$1.verify.log" loom_oneshot || return 1
    ran "$RELAY_STATE/$1.miri.log" treiber_oneshot || return 1
}

# check_unit: a builder, or its judge. A judge that sends the work back only has to leave the tree settled.
check_unit() { # <node> <verdict>
    settled || return $?
    [[ $2 == DONE ]] || return 0
    gate "$1" || return 1
    "unit_${1#judge_}" "$1" || return 1
}

check_baseline() {
    settled || return $?
    has "the old copy $old at $base" test "$(git -C "$old" rev-parse HEAD 2>/dev/null)" = "$base" || return 1
    has "oneshot-run/bench/00-baseline.md with a line 'Gate:'" grep -q '^Gate:' oneshot-run/bench/00-baseline.md || return 1
    has "oneshot-run/bench/00-baseline.md with a line 'Miri:'" grep -q '^Miri:' oneshot-run/bench/00-baseline.md || return 1
    has 'both runs of the three benchmark files under oneshot-run/bench/raw' test "$(find oneshot-run/bench/raw -name 'base-*.txt' | wc -l)" -ge 6 || return 1
}

check_bench() {
    settled || return $?
    has 'tests/bench_treiber_oneshot.rs' test -f tests/bench_treiber_oneshot.rs || return 1
    has "oneshot-run/bench/06-oneshot.md with a line 'Verdict:'" grep -q '^Verdict:' oneshot-run/bench/06-oneshot.md || return 1
    has 'the three benchmarks named in oneshot-run/bench/06-oneshot.md' grep -q 'bench_pool_nodes' oneshot-run/bench/06-oneshot.md || return 1
    timeout 2400 just verify >"$RELAY_STATE/$1.verify.log" 2>&1 || fail "just verify failed: see $RELAY_STATE/$1.verify.log" || return 1
}

check_docs() {
    settled || return $?
    local file
    for file in README.md AGENTS.md; do
        has "GkTreiberPool in $file" grep -q 'GkTreiberPool' "$file" || return 1
        has "gk_oneshot in $file" grep -q 'gk_oneshot' "$file" || return 1
        has "GkWaiter in $file" grep -q 'GkWaiter' "$file" || return 1
    done
    has 'the install line of README.md at 0.18' grep -q 'adaptif-gatotkaca-utils = "0.18"' README.md || return 1
    timeout 2400 just verify >"$RELAY_STATE/$1.verify.log" 2>&1 || fail "just verify failed: see $RELAY_STATE/$1.verify.log" || return 1
}

check_final() { # <node> <verdict>
    settled || return $?
    [[ $2 == DONE ]] || return 0
    has 'oneshot-run/RESULT.md' test -s oneshot-run/RESULT.md || return 1
    has 'no worktree left besides the main one (the old copy and the scratch copy are removed)' test "$(git worktree list --porcelain | grep -c '^worktree ')" -eq 1 || return 1
    gate "$1" || return 1
}

# ---- Nodes, in order. Models: sonnet and opus at high effort (D6). Skill pages by absolute path (D7).
S=${ONESHOT_SKILLS:-/home/csatrio/rust-dev/gatotkaca-skills}
opus="claude-opus-5-5:high"                                           # one rung: three tries on it
clerk="claude-sonnet-5-5:high claude-opus-5-5:high claude-opus-5-5:high" # mechanical work: opus only after a failed try

lockfree="$S/rust/concurrency/lock-free-reviewer.md $S/rust/concurrency/loom-models.md $S/rust/unsafe/unsafe-auditor.md $S/rust/unsafe/miri-tests.md"
testing="$S/general/testing/test-design.md $S/rust/testing/test-design.md"
debugging="$S/general/debugging/root-cause-debugger.md $S/rust/debugging/root-cause-debugger.md"
silent="$S/general/silent-failure-hunter.md $S/rust/silent-failure-hunter.md"
simpler="$S/general/code-simplifier.md $S/rust/code-simplifier.md"
reviewing="$S/general/code-reviewer.md $S/rust/code-reviewer.md $S/general/pr-test-analyzer.md $S/rust/pr-test-analyzer.md"
measuring="$S/general/performance/benchmark-designer.md $S/rust/performance/benchmark-designer.md"
hot="$S/general/performance/hot-path-reviewer.md $S/rust/performance/hot-path-reviewer.md $S/rust/performance/memory-layout-reviewer.md"
surface="$S/general/api/public-api-reviewer.md $S/rust/api/public-api-reviewer.md"
architect="$S/general/principal-architect.md"

builder="$lockfree $testing $debugging $silent $simpler"
judge="$reviewing $lockfree $silent $simpler $debugging $architect"

node baseline --ladder "$clerk" --pre ready --check check_baseline --timeout 5400 \
    --skills "$measuring $testing $debugging"

node fixes --part build --ladder "$clerk" --pre ready --check check_unit --skills "$builder"
node judge_fixes --part judge --ladder "$opus" --back fixes --rounds 3 --pre ready --check check_unit --skills "$judge"

node nodes --part build --ladder "$opus" --pre ready --check check_unit --skills "$builder $hot"
node judge_nodes --part judge --ladder "$opus" --back nodes --rounds 3 --pre ready --check check_unit \
    --skills "$judge $measuring $hot"

node pool --part build --ladder "$opus" --pre ready --check check_unit --skills "$builder"
node judge_pool --part judge --ladder "$opus" --back pool --rounds 3 --pre ready --check check_unit --skills "$judge"

node slot --part build --ladder "$opus" --pre ready --check check_unit --skills "$builder"
node judge_slot --part judge --ladder "$opus" --back slot --rounds 3 --pre ready --check check_unit --skills "$judge"

node oneshot --part build --ladder "$opus" --pre ready --check check_unit --skills "$builder"
node judge_oneshot --part judge --ladder "$opus" --back oneshot --rounds 3 --pre ready --check check_unit --skills "$judge"

node bench --ladder "$clerk" --pre ready --check check_bench --timeout 7200 \
    --skills "$measuring $testing $debugging"

node docs --ladder "$clerk" --pre ready --check check_docs --timeout 7200 \
    --skills "$surface $S/general/docs/documentation-hygiene.md $S/general/review/comment-analyzer.md $simpler"

node final --ladder "$opus" --back "docs bench oneshot slot pool nodes fixes" --rounds 2 --pre ready --check check_final \
    --skills "$S/general/review/pr-review.md $reviewing $surface $silent $S/general/architecture-critic.md $architect $S/general/phase-closeout.md $S/rust/phase-closeout.md"

relay_main "$@"
