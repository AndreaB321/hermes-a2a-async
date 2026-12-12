#!/usr/bin/env bash
# Check that patches/ reproduces plugin/a2a and tests/: apply the series with git am on BASE_COMMIT in a
# temporary worktree of a hermes-agent clone, then compare. The worktree is made under a fresh temp dir and
# removed by its exact path on exit. Exit 0: in sync; 1: a difference (shown); 2: cannot check.
#
# Usage: scripts/check_patches_sync.sh [HERMES_AGENT_GIT_DIR]   (default ~/.hermes/hermes-agent)
#
# Compared: plugins/platforms/a2a of the result with plugin/a2a (diff -r, __pycache__ ignored), and every
# file of tests/ with its counterpart in the result's tests/plugins/. A test file the series touches that
# tests/ does not hold is listed as a note.
set -euo pipefail
for v in $(compgen -e | grep '^GIT_' || true); do unset "$v"; done

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC="${1:-$HOME/.hermes/hermes-agent}"
BASE="$(tr -d '[:space:]' < "$REPO/BASE_COMMIT")"
if ! git -C "$SRC" rev-parse --verify --quiet "$BASE^{commit}" >/dev/null; then
  echo "error: $SRC has no commit $BASE (BASE_COMMIT)" >&2
  exit 2
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/a2a-patches-sync.XXXXXX")"
WT="$TMP/hermes-agent"
cleanup() {
  if [[ -e "$WT" ]]; then git -C "$SRC" worktree remove --force "$WT" >/dev/null 2>&1 || true; fi
  rm -rf -- "$TMP"
}
trap cleanup EXIT

git -C "$SRC" worktree add --quiet --detach "$WT" "$BASE"
if ! git -C "$WT" -c user.name=check-patches-sync -c user.email=check-patches-sync@localhost \
       am --quiet "$REPO"/patches/*.patch; then
  echo "FAIL: patches/ does not apply on $BASE" >&2
  exit 1
fi

rc=0
echo "== plugins/platforms/a2a (patched) vs plugin/a2a"
diff -r -u -x __pycache__ "$WT/plugins/platforms/a2a" "$REPO/plugin/a2a" || rc=1

echo "== tests/plugins (patched) vs tests/"
for f in "$REPO"/tests/*; do
  name="$(basename "$f")"
  [[ "$name" == __pycache__ ]] && continue
  if [[ ! -f "$WT/tests/plugins/$name" ]]; then
    echo "Only in $REPO/tests: $name"; rc=1
  else
    diff -u "$WT/tests/plugins/$name" "$f" || rc=1
  fi
done
while read -r path; do
  [[ -f "$REPO/tests/$(basename "$path")" ]] || echo "note: the series touches $path; tests/ does not hold it"
done < <(grep -h '^diff --git a/tests/plugins/' "$REPO"/patches/*.patch | awk '{print substr($3, 3)}' | sort -u)

if (( rc )); then echo "FAIL: patches/ and plugin/a2a or tests/ differ (above)" >&2
else echo "OK: patches/ reproduces plugin/a2a and tests/ on $BASE"; fi
exit "$rc"
