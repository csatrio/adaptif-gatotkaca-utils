#!/usr/bin/env bash
# Before the first ./run.sh start: one tiny session per model and effort the relay uses, with the relay's own
# permission mode and tool limits, so a model name, an effort level or a permission mode the installed `claude` does
# not accept is found in a minute and not after ten retries of the first node. It costs a few cents.
#   ./smoke.sh            RELAY_PERM=bypassPermissions ./smoke.sh to try that mode instead
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
claude=${RELAY_CLAUDE:-claude}
perm=${RELAY_PERM:-auto}
deny=${RELAY_DENY:-Agent Task Workflow}

command -v "$claude" >/dev/null || {
    echo "smoke: $claude is not installed"
    exit 1
}
# The rungs are read from the runner itself, so this script cannot disagree with it.
rungs=$("$here/run.sh" dry-run | sed -n 's/^=== [A-Za-z0-9_]*: \(.*\), [0-9]* tries, perm .*/\1/p' | tr ' ' '\n' | sort -u)
[[ -n $rungs ]] || {
    echo "smoke: ./run.sh dry-run printed no node: fix that first"
    exit 1
}

scratch=$(mktemp -d) # the sessions run in an empty folder, not in the repository
trap 'rm -rf "$scratch"' EXIT
failures=0
for rung in $rungs; do
    model=${rung%%:*}
    effort=${rung#*:}
    args=(--print --model "$model" --effort "$effort" --output-format json)
    if [[ $perm == bypassPermissions ]]; then
        args+=(--dangerously-skip-permissions)
    else
        args+=(--permission-mode "$perm")
    fi
    # shellcheck disable=SC2206 # the tool list is space-separated on purpose, as in relay.sh
    args+=(--disallowedTools $deny)
    out=$(cd "$scratch" && timeout 180 "$claude" "${args[@]}" <<<"Reply with the single word READY and do nothing else." 2>&1)
    code=$?
    if [[ $code -eq 0 ]] && jq -e '[.. | objects | select(.type? == "result")] | last | (.is_error == false) and ((.result // "") | test("READY"))' <<<"$out" >/dev/null 2>&1; then
        echo "ok: $model at $effort, permission mode $perm"
    else
        echo "FAIL: $model at $effort, permission mode $perm (exit $code): $(tail -c 400 <<<"$out" | tr '\n' ' ')"
        failures=$((failures + 1))
    fi
done
if ((failures)); then
    echo "smoke: $failures failed. Do not start the relay: it would retry the same failure for hours."
    exit 1
fi
echo "smoke: every model the relay uses answered"
