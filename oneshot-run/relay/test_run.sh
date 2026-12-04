#!/usr/bin/env bash
# Tests of run.sh: the real runner and its real checks, in a throwaway repository, against stand-ins for `claude`,
# `just` and `cargo`. Each node's scenario file holds one action per session (ok, lazy, dirty, back, back:<node>, tag,
# seqcst, skiptest, redgate, blocked); "ok" leaves what that node's check looks for and commits it. No model is called and
# nothing is built: this shows that the relay walks its nodes, accepts what it should, rejects what it should with a
# reason the next session can act on, and stops when a rule of decisions.md is broken.
#   ./test_run.sh          KEEP=1 ./test_run.sh keeps the work folder and prints its path
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$(cd "$(mktemp -d)" && pwd -P)
trap '[[ -n ${KEEP:-} ]] && echo "kept: $work" || rm -rf "$work"' EXIT
failures=0
nodes="baseline fixes judge_fixes nodes judge_nodes pool judge_pool slot judge_slot oneshot judge_oneshot bench docs final"

# ---- Stand-ins ----
mkdir -p "$work/bin"

# just: prints what cargo would for the test files that exist. A file named just-fail-once in $FAKE makes one call fail.
cat >"$work/bin/just" <<'EOF'
#!/usr/bin/env bash
echo "just $*" >>"$FAKE/just-calls"
if [[ -f $FAKE/just-fail-once ]]; then
    rm -f "$FAKE/just-fail-once"
    echo "error: test failed, to rerun pass \`--test treiber_pool\`"
    exit 1
fi
run() { # <file> <target folder> <passed>
    printf '     Running tests/%s.rs (%s/deps/%s-0123456789abcdef)\n\nrunning %s tests\ntest result: ok. %s passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n\n' \
        "$1" "$2" "$1" "$3" "$3"
}
case $1 in
    verify)
        for f in tests/*.rs; do
            f=$(basename "$f" .rs)
            if [[ $f == loom_* ]]; then run "$f" target/debug 0; else run "$f" target/debug 1; fi
        done
        for f in tests/loom_*.rs; do
            [[ -e $f ]] && run "$(basename "$f" .rs)" target/loom/release 2
        done
        ;;
    miri)
        for f in tests/treiber_*.rs; do
            [[ -e $f ]] && run "$(basename "$f" .rs)" target/miri/miri/x86_64-unknown-linux-gnu/debug 1
        done
        ;;
esac
exit 0
EOF

# cargo: only asked whether the toolchains are there. FAKE_NO_MSRV=1 takes the 1.85 toolchain away.
cat >"$work/bin/cargo" <<'EOF'
#!/usr/bin/env bash
[[ -n ${FAKE_NO_MSRV:-} && $1 == +1.85 ]] && exit 1
echo "cargo stand-in"
EOF

# claude: one scripted session.
cat >"$work/bin/claude" <<'EOF'
#!/usr/bin/env bash
args="$*"
name=""
while (($#)); do
    [[ $1 == --name ]] && name=$2
    shift
done
node=${name#t-}
prompt=$(cat)
status=$(grep -o 'The status file [^ ]*' <<<"$prompt" | head -n 1 | cut -d' ' -f4)
action=$(head -n 1 "$FAKE/$node" 2>/dev/null)
sed -i 1d "$FAKE/$node" 2>/dev/null
echo "$node" >>"$FAKE/calls"
echo "$node $args" >>"$FAKE/args"
printf '%s\n' "$prompt" >"$FAKE/$node.last-prompt"

add() { grep -qF "$2" "$1" 2>/dev/null || echo "$2" >>"$1"; } # <file> <line>
commit() {
    git add -A
    git diff --cached --quiet || git -c user.email=t@t -c user.name=t commit -q -m "$node"
}
work() {
    case $node in
        baseline)
            [[ -d target/oneshot/base ]] || git worktree add -q --detach target/oneshot/base "$FAKE_BASE"
            mkdir -p oneshot-run/bench/raw
            for f in bench_treiber_channel bench_treiber_mpmc bench_treiber_channel_memory; do
                echo table >"oneshot-run/bench/raw/base-$f-1.txt"
                echo table >"oneshot-run/bench/raw/base-$f-2.txt"
            done
            printf 'Gate: just verify passed in 60 s\nMiri: just miri passed in 200 s\n' >oneshot-run/bench/00-baseline.md
            ;;
        fixes)
            sed -i 's/^version = .*/version = "0.18.0"/' Cargo.toml
            add CHANGELOG.md '## 0.18.0'
            echo '// tests' >src/treiber_channel/retain_tests.rs
            sed -i 's/Instant::now() + timeout/Instant::now().checked_add(timeout)/' src/treiber_channel/mod.rs
            add tests/treiber_channel.rs 'fn recv_timeout_with_the_longest_duration_does_not_panic() {}'
            ;;
        nodes)
            sed -i '/link_nodes/d' src/treiber_channel/mod.rs
            echo '// tests' >tests/treiber_channel_nodes.rs
            echo '// bench' >tests/bench_treiber_channel_nodes.rs
            ;;
        judge_nodes) printf 'Verdict: no change\n' >oneshot-run/bench/02-channel-nodes.md ;;
        pool)
            echo '// pool' >src/treiber_channel/pool.rs
            add src/lib.rs 'pub use treiber_channel::pool::{GkPoolBox, GkTreiberPool};'
            add tests/auto_traits.rs 'GkPoolBox<Job>: [true, true, true, true, true];'
            add src/reused_address_tests.rs 'PoolGiveBack,'
            echo '// tests' >tests/treiber_pool.rs
            echo '// models' >tests/loom_pool.rs
            ;;
        slot)
            if [[ $action == seqcst ]]; then echo 'fence(Ordering::SeqCst);' >src/treiber_channel/oneshot.rs; else echo '// slot' >src/treiber_channel/oneshot.rs; fi
            add src/lib.rs 'pub use treiber_channel::channel_waker::GkWaiter;'
            add src/lib.rs 'pub use treiber_channel::oneshot::GkOneshotSlot;'
            add tests/auto_traits.rs 'GkOneshotSlot<String>: [true, true, true, true, true];'
            echo '// tests' >tests/treiber_oneshot_slot.rs
            echo '// models' >tests/loom_oneshot.rs
            ;;
        oneshot)
            add src/lib.rs 'pub use treiber_channel::oneshot::gk_oneshot;'
            add tests/auto_traits.rs 'GkOneshotSender<String>: [true, false, true, true, true];'
            [[ $action == skiptest ]] || echo '// tests' >tests/treiber_oneshot.rs
            ;;
        bench)
            echo '// bench' >tests/bench_treiber_oneshot.rs
            printf 'Verdict: no cell slower\nbench_oneshot_calls bench_pool_nodes bench_spin_polls\n' >oneshot-run/bench/06-oneshot.md
            ;;
        docs)
            for f in README.md AGENTS.md; do add "$f" 'GkTreiberPool gk_oneshot GkWaiter'; done
            sed -i 's/adaptif-gatotkaca-utils = "0.17"/adaptif-gatotkaca-utils = "0.18"/' README.md
            ;;
        final)
            echo result >oneshot-run/RESULT.md
            [[ ! -d target/oneshot/base ]] || git worktree remove --force target/oneshot/base
            git worktree prune
            ;;
    esac
}
ok='{"type":"result","subtype":"success","is_error":false,"num_turns":2,"total_cost_usd":0.5,"usage":{"input_tokens":10,"output_tokens":4},"result":"fine"}'
case $action in
    ok | seqcst | skiptest) work && commit && echo DONE >"$status" ;;
    dirty) work && echo DONE >"$status" ;;
    lazy) echo DONE >"$status" ;;
    tag) work && commit && git tag v0.18.0 && echo DONE >"$status" ;;
    redgate) work && commit && touch "$FAKE/just-fail-once" && echo DONE >"$status" ;;
    back) echo "BACK: redo it" >"$status" ;;
    back:*) echo "BACK ${action#back:}: redo it" >"$status" ;;
    blocked) echo "BLOCKED: the gate is red on the untouched tree" >"$status" ;;
esac
echo "$ok"
EOF
chmod +x "$work/bin/"*

# ---- A repository shaped like the real one, with the relay copied into it ----
setup() { # <name>: $dir, $base, and a scenario of "ok" for every node
    dir=$work/$1
    mkdir -p "$dir/repo" "$dir/fake" && cd "$dir/repo" || exit 1
    git init -q -b master
    mkdir -p src/treiber_channel tests oneshot-run/relay
    printf '[package]\nname = "x"\nversion = "0.17.1"\n' >Cargo.toml
    printf '/target\n' >.gitignore
    printf 'adaptif-gatotkaca-utils = "0.17"\n' >README.md
    echo agents >AGENTS.md
    echo '## 0.17.1' >CHANGELOG.md
    echo '// lib' >src/lib.rs
    printf 'fn link_nodes() {}\nfn recv_timeout() { Instant::now() + timeout }\n' >src/treiber_channel/mod.rs
    echo '// reused' >src/reused_address_tests.rs
    echo '// tests' >tests/treiber_channel.rs
    echo '// auto' >tests/auto_traits.rs
    echo '// models' >tests/loom_channel.rs
    cp "$here/run.sh" "$here/relay.sh" "$here/prompt.md" "$here/decisions.md" oneshot-run/relay/
    git add -A && git -c user.email=t@t -c user.name=t commit -q -m base
    base=$(git rev-parse HEAD)
    git update-ref refs/remotes/origin/master "$base"
    git checkout -q -b oneshot
    for n in $nodes; do echo ok >"$dir/fake/$n"; done
}

scenario() { printf '%s\n' "${@:2}" >"$dir/fake/$1"; }

run() {
    (cd "$dir/repo" && PATH="$work/bin:$PATH" FAKE=$dir/fake FAKE_BASE=$base ONESHOT_BASE=$base RELAY_NAME=t \
        RELAY_CLAUDE=$work/bin/claude RELAY_STATE=$dir/state RELAY_PAUSE=0 RELAY_BACKOFF=0 ONESHOT_MIN_FREE_KB=1000 \
        ./oneshot-run/relay/run.sh "$@") >"$dir/out" 2>&1
}

expect() { # <description> <expected> <actual>
    if [[ $2 == "$3" ]]; then
        echo "ok: $1"
    else
        echo "FAIL: $1: expected [$2], got [$3]"
        tail -n 12 "$dir/out" 2>/dev/null
        failures=$((failures + 1))
    fi
}

calls() { paste -sd' ' "$dir/fake/calls" 2>/dev/null; }
rejected() { grep -c -E "\"ev\":\"rejected\",\"node\":\"$1\".*$2" "$dir/state/events.jsonl"; }
told() { grep -c -- "$2" "$dir/fake/$1.last-prompt"; } # the node's last prompt carries the reason

# 1. Every prompt renders, every skill page exists, every hook is a function.
setup dry
run dry-run
expect "dry-run exits 0" 0 $?
expect "dry-run prints the 14 nodes" 14 "$(grep -c '^=== ' "$dir/out")"
expect "no placeholder is left unfilled" 0 "$(grep -c '{{' "$dir/out")"

# 2. The straight run: each node once, in order, and every check accepts what an honest node leaves.
setup straight
run run
expect "the straight run exits 0" 0 $?
expect "each node ran once, in order" "$nodes" "$(calls)"
expect "the mechanical nodes start on sonnet at high effort" 1 "$(grep -c '^baseline .*--model claude-sonnet-5-5 .*--effort high' "$dir/fake/args")"
expect "the builders of lock-free code run on opus at high effort" 1 "$(grep -c '^pool .*--model claude-opus-5-5 .*--effort high' "$dir/fake/args")"
expect "no session gets a model or an effort outside the limits" 0 "$(grep -vc -E -- '--model claude-(sonnet|opus|haiku)-5-5 .*--effort (low|medium|high) ' "$dir/fake/args")"
expect "every session runs in permission mode auto" 14 "$(grep -c -- '--permission-mode auto' "$dir/fake/args")"
expect "no session may start a subagent" 14 "$(grep -c -- '--disallowedTools Agent Task Workflow' "$dir/fake/args")"
expect "the runner ran the gate itself after each builder and judge, and after bench, docs and final" 13 "$(grep -c '^just verify' "$dir/fake/just-calls")"
expect "the old copy is gone at the end" 1 "$(git -C "$dir/repo" worktree list --porcelain | grep -c '^worktree ')"
run run
expect "a finished relay starts no session again" "$nodes" "$(calls)"

# 3. What a check rejects, with the reason in the next prompt, and the way back from a judge.
setup rejects
scenario baseline lazy ok
scenario fixes dirty ok ok
scenario judge_fixes back ok
scenario judge_nodes lazy ok
scenario slot seqcst ok
scenario oneshot skiptest ok
run run
expect "the run with rejections still ends with 0" 0 $?
expect "DONE without the old copy is rejected" 1 "$(rejected baseline 'the old copy')"
expect "the second try of a mechanical node is on opus" 1 "$(grep -c '^baseline .*--model claude-opus-5-5 ' "$dir/fake/args")"
expect "DONE over uncommitted changes is rejected" 1 "$(rejected fixes 'uncommitted changes')"
expect "a judge's BACK runs its builder again, with the reason" 1 "$(told fixes 'Node judge_fixes sent the work back')"
expect "the judge of the channel unit must leave its measurement" 1 "$(rejected judge_nodes '02-channel-nodes.md')"
expect "SeqCst in the oneshot is rejected" 1 "$(rejected slot 'SeqCst')"
expect "a test file that did not run is rejected" 1 "$(rejected oneshot 'no test of tests/treiber_oneshot.rs ran')"
expect "the order with the back edge" \
    "baseline baseline fixes fixes judge_fixes fixes judge_fixes nodes judge_nodes judge_nodes pool judge_pool slot slot judge_slot oneshot oneshot judge_oneshot bench docs final" \
    "$(calls)"

# 4. A gate that fails is a failed try, and its last lines reach the next session.
setup gate
scenario pool redgate ok
run run
expect "a red gate does not stop the relay" 0 $?
expect "a red gate is a rejected try" 1 "$(rejected pool 'just verify failed')"
expect "the gate's last lines are in the next prompt" 1 "$(told pool 'to rerun pass')"

# 5. The final judge sends the work back to a unit: that node and every node after it run again.
setup back
scenario final back:oneshot ok
scenario oneshot ok ok
scenario judge_oneshot ok ok
scenario bench ok ok
scenario docs ok ok
run run
expect "a BACK from the final judge ends with 0 after the second pass" 0 $?
expect "the unit and everything after it ran again" \
    "$nodes oneshot judge_oneshot bench docs final" "$(calls)"

# 6. A tag made by a node stops the relay (D3), and so does another branch.
setup tag
scenario fixes tag
run run
expect "a tag stops the relay with 2" 2 $?
expect "the reason names the rule" yes "$(grep -q 'D3 forbids' "$dir/out" && echo yes)"
setup branch
git -C "$dir/repo" checkout -q master
run run
expect "another branch stops the relay with 2 before a session is spent" "2 " "$? $(calls)"

# 7. A machine that is not ready is found before a session is spent.
setup tools
FAKE_NO_MSRV=1 run run
expect "a missing toolchain stops the relay with 2 before a session is spent" "2 " "$? $(calls)"
expect "the reason names the toolchain" yes "$(grep -q '1.85 toolchain is not installed' "$dir/out" && echo yes)"

cd "$here" || exit 1
if ((failures)); then
    echo "test_run: $failures failed"
    exit 1
fi
echo "test_run: all tests passed"
