#!/usr/bin/env bash
# Tests of a2a_weekly_check.sh against a throwaway repo, Hermes checkout and pytest stand-in. Sends nothing.
set -euo pipefail
for v in $(compgen -e | grep '^GIT_' || true); do unset "$v"; done
SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
T="$(mktemp -d "${TMPDIR:-/tmp}/a2a-weekly-test.XXXXXX")"
trap 'rm -rf -- "$T"' EXIT
AGENT="$T/root/hermes-agent" REPO="$T/repo"
n=0 failed=0
g() { git -C "$AGENT" -c user.name=t -c user.email=t@localhost "$@"; }

mkdir -p "$AGENT/plugins/platforms/a2a" "$AGENT/tests/plugins" "$AGENT/venv/bin" "$REPO/scripts" "$REPO/plugin/a2a" "$REPO/tests"
git init -q "$AGENT"
[[ "$(git -C "$AGENT" rev-parse --show-toplevel)" == "$(cd "$AGENT" && pwd -P)" ]] || { echo "not in the temp repo" >&2; exit 1; }
echo venv > "$AGENT/.gitignore"; echo bundled > "$AGENT/plugins/platforms/a2a/adapter.py"
echo core > "$AGENT/core.py"; for i in 1 2 3 4; do echo "$i" > "$AGENT/tests/plugins/test_a2a_$i.py"; done
g add -A; g commit -qm base; base="$(g rev-parse --short=10 HEAD)"
cp "$SCRIPTS/a2a_weekly_check.sh" "$REPO/scripts/"; echo "$base" > "$REPO/BASE_COMMIT"
echo override > "$REPO/plugin/a2a/adapter.py"; echo own > "$REPO/tests/test_a2a_own.py"
# The stand-in for pytest: fails when core.py says "broken" or the override is not in place.
cat > "$AGENT/venv/bin/python" <<'PY'
#!/bin/sh
grep -q override plugins/platforms/a2a/adapter.py || { echo "ERROR no override"; exit 1; }
grep -q none core.py && { echo "no tests ran"; exit 0; }
grep -q flaky core.py && [ ! -e "../../flaked" ] && { : > ../../flaked; echo "FAILED tests/plugins/test_a2a_1.py::test_x - slow"; echo "1 failed, 2 passed"; exit 1; }
grep -q broken core.py && { echo "FAILED tests/plugins/test_a2a_1.py::test_x - boom"; echo "1 failed, 2 passed"; exit 1; }
echo "3 passed"
PY
chmod +x "$AGENT/venv/bin/python"

check() {  # name, expected exit code, text the message must hold ("" = no message sent)
  local rc=0 msg="$T/message"
  rm -f "$msg"; n=$((n + 1))
  HERMES_ROOT="$T/root" TMPDIR="$T" A2A_CHECK_SEND="tee $msg" "$REPO/scripts/a2a_weekly_check.sh" > "$T/out" 2>&1 || rc=$?
  if [[ $rc != "$2" ]] || { [[ -z "$3" ]] && [[ -e "$msg" ]]; } || { [[ -n "$3" ]] && ! grep -qF -- "$3" "$msg"; } \
      || compgen -G "$T/a2a-weekly-check.*" >/dev/null; then
    failed=$((failed + 1)); echo "FAIL: $1 (exit $rc)"; sed 's/^/    /' "$T/out"
  else echo "ok: $1"; fi
}

check "silent when the override fits" 0 ""
echo changed >> "$AGENT/plugins/platforms/a2a/adapter.py"; g commit -qam drift
check "a change of the bundled plugin is reported" 1 "- plugins/platforms/a2a/adapter.py"
g rev-parse --short=10 HEAD > "$REPO/BASE_COMMIT"
echo broken > "$AGENT/core.py"; g commit -qam broken
check "failing tests are reported by name" 1 "- test_a2a_1.py::test_x"
echo flaky > "$AGENT/core.py"; g commit -qam flaky
check "a test that passes when run again is no problem" 0 ""
grep -q "unstable, passed when run again: test_a2a_1.py" "$T/out" || { failed=$((failed + 1)); echo "FAIL: the unstable test is not named"; }
echo none > "$AGENT/core.py"; g commit -qam none
check "a run without tests is a problem" 1 "tests fail on Hermes"
rc=0
HERMES_ROOT="$T/root" TMPDIR="$T" A2A_CHECK_SEND=false "$REPO/scripts/a2a_weekly_check.sh" >/dev/null 2>&1 || rc=$?
n=$((n + 1)); if [[ $rc == 2 ]]; then echo "ok: exit 2 when the message cannot be sent"; else failed=$((failed + 1)); echo "FAIL: unsent message (exit $rc)"; fi
echo core > "$AGENT/core.py"; g commit -qam ok
mv "$REPO/tests" "$REPO/tests.gone"
check "a check that breaks off is reported" 1 "stopped unexpectedly"
mv "$REPO/tests.gone" "$REPO/tests"
echo 0123456789 > "$REPO/BASE_COMMIT"
check "an unknown base commit is reported" 1 "is not in the installed checkout"
mv "$AGENT" "$AGENT.gone"
check "a missing checkout is reported" 1 "could not run"

echo "$((n - failed))/$n passed"
(( failed == 0 ))
