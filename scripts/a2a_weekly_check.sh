#!/usr/bin/env bash
# Check that this override still fits the installed Hermes Agent, and send a message only when it does not:
#   1. the bundled A2A plugin changed since BASE_COMMIT (the override hides such changes, security fixes too);
#   2. the plugin's tests fail on the installed Hermes, in a temporary copy (the checkout is not touched).
# Meant for a weekly timer (README, "After every `hermes update`"). It changes nothing.
#
# Usage: scripts/a2a_weekly_check.sh [--print]   (--print: write the message to stdout instead of sending it)
# Environment: HERMES_ROOT (default ~/.hermes); A2A_CHECK_SEND, the command that gets the message on stdin
#   (default: hermes send --to telegram --quiet --file -).
# Exit 0: it fits; 1: a problem was found or the check could not run, and the message was sent; 2: the message
# could not be sent.
set -euo pipefail
for v in $(compgen -e | grep '^GIT_' || true); do unset "$v"; done

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AGENT="${HERMES_ROOT:-$HOME/.hermes}/hermes-agent"
SEND="${A2A_CHECK_SEND:-hermes send --to telegram --quiet --file -}"
[[ "${1:-}" == --print ]] && SEND="cat"
SHARDS=3

TMP="" reported=0

report() {  # send the message with body $1 and end the script
  reported=1
  echo "$1" >&2
  if ! { echo "A2A plugin check: action needed"; echo; echo "$1"; echo
         echo "Nothing was changed. To fix it, ask Claude in $REPO to move the patches onto the installed Hermes."; } | $SEND
  then echo "error: the message could not be sent" >&2; exit 2; fi
  exit 1
}

finish() {
  local rc=$?
  trap - EXIT
  [[ -z "$TMP" ]] || rm -rf -- "$TMP"
  if (( rc && ! reported )); then (report "The check stopped unexpectedly (exit $rc); its log says where."); fi
}
trap finish EXIT

base="$(tr -d '[:space:]' < "$REPO/BASE_COMMIT")"
head="$(git -C "$AGENT" rev-parse --short=10 HEAD 2>/dev/null)" || report "The check could not run: $AGENT is not a readable git checkout."
problems=()

if ! git -C "$AGENT" cat-file -e "$base^{commit}" 2>/dev/null; then
  problems+=("The Hermes version the override was built on ($base) is not in the installed checkout, so changes to the bundled plugin cannot be listed.")
elif changed="$(git -C "$AGENT" diff --name-only "$base" HEAD -- plugins/platforms/a2a)" && [[ -n "$changed" ]]; then
  problems+=("Hermes $head changed its bundled A2A plugin since $base, and the override hides those changes (they can include security fixes):
- ${changed//$'\n'/$'\n'- }")
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/a2a-weekly-check.XXXXXX")"
tree="$TMP/hermes-agent"
mkdir "$tree"
if ! git -C "$AGENT" archive HEAD -- . ':!apps' ':!website' ':!web' ':!ui-tui' | tar -x -C "$tree"; then
  report "The check could not run: copying Hermes $head to $TMP failed."
fi
rm -rf -- "$tree/plugins/platforms/a2a"
cp -a "$REPO/plugin/a2a" "$tree/plugins/platforms/a2a"
cp "$REPO"/tests/*.py "$tree/tests/plugins/"
# Shards of similar size: the files, largest first, dealt out in turn.
(cd "$tree" && ls -S tests/plugins/test_a2a_*.py) | split -n "r/$SHARDS" - "$TMP/shard."
run_tests() {  # the test files listed in $1; the output goes to $1.log
  (cd "$tree" && mapfile -t files < "$1" &&
    TZ=UTC PYTHONHASHSEED=0 timeout 900 nice -n 15 "$AGENT/venv/bin/python" -m pytest \
      "${files[@]}" -q -p no:cacheprovider --basetemp="$TMP/bt-$(basename "$1")") > "$1.log" 2>&1
}
pids=()
for shard in "$TMP"/shard.a?; do
  run_tests "$shard" &
  pids+=($!)
done
bad=0
for pid in "${pids[@]}"; do wait "$pid" || bad=1; done
passed="$(grep -hoE '[0-9]+ passed' "$TMP"/shard.a?.log | awk '{n += $1} END {print n + 0}' || true)"
note=""
if (( bad && passed )); then
  # Some tests race the clock on a busy machine: only a file that fails again, run alone, is a problem.
  grep -hoE '^(FAILED|ERROR) tests/[^: ]+' "$TMP"/shard.a?.log | cut -d' ' -f2 | sort -u > "$TMP/again" || true
  grep -hE '^(E  |FAILED|ERROR tests/)' "$TMP"/shard.a?.log | cut -c1-200 | head -n 40 >&2 || true
  if [[ -s "$TMP/again" ]] && run_tests "$TMP/again"; then
    bad=0 note="; unstable, passed when run again: $(xargs -n1 basename < "$TMP/again" | paste -sd' ')"
  fi
fi
if (( bad || passed == 0 )); then
  failed="$(grep -hE '^(FAILED|ERROR) tests/' "$TMP"/shard.a?.log | sed -E 's/^(FAILED|ERROR) tests\/([a-z_]+\/)*([A-Za-z0-9_.]+(::[A-Za-z0-9_]+)*).*/- \3/' | sort -u || true)"
  count="$(grep -c . <<< "$failed" || true)"
  problems+=("With the override, the plugin's tests fail on Hermes $head ($passed passed, $count failing tests):
$(if [[ -n "$failed" ]]; then head -n 8 <<< "$failed"; (( count <= 8 )) || echo "- and $((count - 8)) more"
  else tail -qn 2 "$TMP"/shard.a?.log | cut -c1-200; fi)")
fi

if (( ${#problems[@]} )); then
  body="$(printf '%s\n\n' "${problems[@]}")"
  report "$body"
fi
echo "OK: the override fits Hermes $head (bundled plugin unchanged since $base, $passed tests passed$note)"
