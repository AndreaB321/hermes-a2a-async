#!/usr/bin/env bash
# Self-contained tests for a2a_override.sh. Builds fake roots in a temp dir and
# only ever runs the installer with --root pointing inside it.
set -uo pipefail
for v in $(compgen -e | grep '^GIT_' || true); do unset "$v"; done

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$HERE/a2a_override.sh"
T="$(mktemp -d)"
trap 'chmod -R u+rwX "$T" 2>/dev/null; rm -rf -- "$T"' EXIT
fails=0 n=0

ok()   { n=$((n+1)); echo "ok   $1"; }
fail() { n=$((n+1)); fails=$((fails+1)); echo "FAIL $1${2:+ -- $2}"; }
check() { local name="$1"; shift; if "$@"; then ok "$name"; else fail "$name"; fi; }

mkroot() { local r="$T/$1"; mkdir -p "$r"; printf '%s' "$2" > "$r/config.yaml"; echo "$r"; }
run() { bash "$SCRIPT" "$@" 2>&1; }
enabled_list() {  # print plugins.enabled of a config, one per line
  python3 -I -c 'import sys,yaml;c=yaml.safe_load(open(sys.argv[1]));print("\n".join((c.get("plugins") or {}).get("enabled") or []))' "$1"
}
has_entry() { enabled_list "$1" | grep -qx 'platforms/a2a'; }
valid_yaml() { python3 -I -c 'import sys,yaml;yaml.safe_load(open(sys.argv[1]))' "$1"; }

# normal layout written by Hermes
r="$(mkroot normal $'model: x\nplugins:\n  enabled:\n    - foo\nother: 1\n')"
out="$(run install --root "$r")"
check "normal layout: entry added" has_entry "$r/config.yaml"
check "normal layout: foo and rest kept" bash -c "grep -qx '    - foo' '$r/config.yaml' && grep -qx 'other: 1' '$r/config.yaml' && [[ -f '$r/config.yaml.a2a-override.bak' ]]"
check "normal layout: plugin installed with marker" test -f "$r/plugins/platforms/a2a/.a2a-override-source"
cp "$r/config.yaml" "$T/before"; : > "$T/bak_before"; cp "$r/config.yaml.a2a-override.bak" "$T/bak_before"
run install --root "$r" >/dev/null
check "idempotent: second install leaves config.yaml unchanged" cmp -s "$T/before" "$r/config.yaml"
check "idempotent: second install leaves .bak unchanged" cmp -s "$T/bak_before" "$r/config.yaml.a2a-override.bak"

# profiles
r="$(mkroot prof $'plugins:\n  enabled:\n    - foo\n')"
mkdir -p "$r/profiles/p1" "$r/profiles/p2"
printf 'plugins:\n  enabled:\n    - bar\n' > "$r/profiles/p1/config.yaml"
run install --root "$r" >/dev/null
check "profile with config.yaml gets plugin and entry" bash -c "[[ -d '$r/profiles/p1/plugins/platforms/a2a' ]]"
check "profile without config.yaml is skipped" test ! -e "$r/profiles/p2/plugins"

# fix 1: same-indent list
r="$(mkroot sameindent $'plugins:\n  enabled:\n  - foo\nx: 1\n')"
run install --root "$r" >/dev/null
check "same-indent list: valid YAML with entry" bash -c "$(declare -f valid_yaml has_entry enabled_list); valid_yaml '$r/config.yaml' && has_entry '$r/config.yaml'"
check "same-indent list: foo kept, items share indent" bash -c "grep -qx '  - foo' '$r/config.yaml' && grep -qx '  - platforms/a2a' '$r/config.yaml'"

# fix 1: no trailing newline
r="$(mkroot nonl $'plugins:\n  enabled:')"
run install --root "$r" >/dev/null
check "no trailing newline: valid YAML with entry" bash -c "$(declare -f valid_yaml has_entry enabled_list); valid_yaml '$r/config.yaml' && has_entry '$r/config.yaml'"
r="$(mkroot nonl2 $'plugins:\n  enabled:\n    - foo')"
run install --root "$r" >/dev/null
check "no trailing newline after item: entry added" has_entry "$r/config.yaml"

# fix 1: unsafe cases -> WARN, file unchanged, no .bak
for case in "flow:plugins:\n  enabled: []\n" "scalar:plugins: nope\n" "list:plugins:\n  - a\n" "noblock:model: x\n" "broken:plugins: [\n"; do
  name="${case%%:*}"; body="$(printf '%b' "${case#*:}")"
  r="$(mkroot "warn-$name" "$body")"
  cp "$r/config.yaml" "$T/orig"
  out="$(run install --root "$r")"
  if grep -q "^WARN $r/config.yaml: could not edit safely; add platforms/a2a to plugins.enabled by hand" <<<"$out" \
     && cmp -s "$T/orig" "$r/config.yaml" && [[ ! -e "$r/config.yaml.a2a-override.bak" ]] && ! grep -q Traceback <<<"$out"; then
    ok "unsafe ($name): WARN, file unchanged, no traceback"
  else fail "unsafe ($name): WARN, file unchanged, no traceback" "$out"; fi
done

# fix 1: mode and comments preserved
r="$(mkroot mode $'# top comment\nplugins:\n  # c\n  enabled:\n    - foo  # keep\n')"
chmod 600 "$r/config.yaml"
run install --root "$r" >/dev/null
check "mode preserved" test "$(stat -c %a "$r/config.yaml")" = 600
check "comments preserved" bash -c "grep -q '# top comment' '$r/config.yaml' && grep -q '# keep' '$r/config.yaml' && grep -qx '  # c' '$r/config.yaml'"

# fix 2: status with unknown base commit
r="$(mkroot status $'model: x\n')"
git init -q "$r/hermes-agent" && git -C "$r/hermes-agent" -c user.name=t -c user.email=t@t commit -q --allow-empty -m init
out="$(run status --root "$r")"; rc=$?
check "status unknown base: exit 0" test "$rc" = 0
check "status unknown base: message" grep -q "since base .*: unknown (base commit not found in $r/hermes-agent)" <<<"$out"

# fix 3: arguments
run status --rot "$T/x" >/dev/null; rc=$?
check "unknown option: exit 2" test "$rc" = 2
out="$(bash "$SCRIPT" status --rot "$T/x" 2>&1 >/dev/null)"
check "unknown option: usage on stderr" grep -q '^usage:' <<<"$out"
run status --root >/dev/null; rc=$?
check "--root without value: exit 2" test "$rc" = 2
run status --root "$T/status" extra >/dev/null; rc=$?
check "extra argument: exit 2" test "$rc" = 2

# fix 4: failed copy leaves no unmarked directory
fake="$T/fakerepo"; mkdir -p "$fake/scripts"
cp "$SCRIPT" "$fake/scripts/"; cp -a "$HERE/../plugin" "$fake/plugin"
echo secret > "$fake/plugin/a2a/unreadable.txt"; chmod 000 "$fake/plugin/a2a/unreadable.txt"
r="$(mkroot cpfail $'plugins:\n  enabled:\n    - foo\n')"
bash "$fake/scripts/a2a_override.sh" install --root "$r" >/dev/null 2>&1; rc=$?
check "failed copy: non-zero exit" test "$rc" != 0
check "failed copy: no a2a dir and no leftover temp dir" bash -c "[[ ! -e '$r/plugins/platforms/a2a' ]] && [[ -z \"\$(ls -A '$r/plugins/platforms' 2>/dev/null)\" ]]"
check "failed copy: config.yaml not touched" bash -c "! grep -q a2a '$r/config.yaml'"
chmod 644 "$fake/plugin/a2a/unreadable.txt"
bash "$fake/scripts/a2a_override.sh" install --root "$r" >/dev/null 2>&1
check "install works after a failed one" test -f "$r/plugins/platforms/a2a/.a2a-override-source"

# fix 5: remove
r="$(mkroot rm $'# c\nplugins:\n  enabled:\n    - foo\n')"
mkdir -p "$r/profiles/p1"; printf 'plugins:\n  enabled:\n  - bar\n' > "$r/profiles/p1/config.yaml"
run install --root "$r" >/dev/null
run remove --root "$r" >/dev/null
check "remove: plugin dir gone" test ! -e "$r/plugins/platforms/a2a"
check "remove: entry gone, foo kept" bash -c "$(declare -f has_entry enabled_list); ! has_entry '$r/config.yaml' && enabled_list '$r/config.yaml' | grep -qx foo"
check "remove: profile entry gone, bar kept (same-indent)" bash -c "$(declare -f has_entry enabled_list); ! has_entry '$r/profiles/p1/config.yaml' && enabled_list '$r/profiles/p1/config.yaml' | grep -qx bar"
check "remove: .bak written" test -f "$r/config.yaml.a2a-override.bak"
check "remove: comment preserved" grep -qx '# c' "$r/config.yaml"
r="$(mkroot rmonly $'plugins:\n  enabled:\n')"
run install --root "$r" >/dev/null; run remove --root "$r" >/dev/null
check "remove: only entry -> valid YAML, no entry" bash -c "$(declare -f valid_yaml has_entry enabled_list); valid_yaml '$r/config.yaml' && ! has_entry '$r/config.yaml'"
r="$(mkroot rmwarn $'plugins:\n  enabled: [platforms/a2a]\n')"
mkdir -p "$r/plugins/platforms/a2a"; echo x > "$r/plugins/platforms/a2a/.a2a-override-source"
cp "$r/config.yaml" "$T/orig"
out="$(run remove --root "$r")"
check "remove flow style: WARN and unchanged" bash -c "grep -q '^WARN .*could not edit safely; remove platforms/a2a from plugins.enabled by hand' <<<'$out' && cmp -s '$T/orig' '$r/config.yaml'"

# install updates only the homes that already have the override
r="$(mkroot later $'plugins:\n  enabled:\n    - foo\n')"
mkdir -p "$r/profiles/old"; printf 'plugins:\n  enabled:\n    - bar\n' > "$r/profiles/old/config.yaml"
run install --root "$r" >/dev/null
check "first install: covers the root and the existing profile" bash -c "[[ -f '$r/plugins/platforms/a2a/.a2a-override-source' && -f '$r/profiles/old/plugins/platforms/a2a/.a2a-override-source' ]]"
mkdir -p "$r/profiles/new" "$r/profiles/new2"
printf 'plugins:\n  enabled:\n    - baz\n' > "$r/profiles/new/config.yaml"; cp "$r/profiles/new/config.yaml" "$r/profiles/new2/config.yaml"
cp "$r/profiles/new/config.yaml" "$T/new_before"
rm "$r/profiles/old/plugins/platforms/a2a/plugin.yaml"
out="$(run install --root "$r")"
check "later install: a profile created since is left alone" bash -c "[[ ! -e '$r/profiles/new/plugins' && ! -e '$r/profiles/new/config.yaml.a2a-override.bak' ]] && cmp -s '$T/new_before' '$r/profiles/new/config.yaml'"
check "later install: the skipped profile is named with the way to add it" grep -q "^skipped $r/profiles/new: no override here (add it with: install --profile new, or install --all)" <<<"$out"
check "later install: homes that have the override are updated" test -f "$r/profiles/old/plugins/platforms/a2a/plugin.yaml"
run install --root "$r" --profile new >/dev/null
check "--profile: the named profile gets plugin and entry" bash -c "$(declare -f has_entry enabled_list); [[ -f '$r/profiles/new/plugins/platforms/a2a/.a2a-override-source' ]] && has_entry '$r/profiles/new/config.yaml'"
check "--profile: other new profiles stay untouched" test ! -e "$r/profiles/new2/plugins"
out="$(run install --root "$r" --profile nope)"; rc=$?
check "--profile: unknown name fails and changes nothing" bash -c "[[ $rc != 0 ]] && grep -q 'no such profile: nope' <<<'$out' && [[ ! -e '$r/profiles/new2/plugins' ]]"
run install --root "$r" --all >/dev/null
check "--all: every home gets the override" test -f "$r/profiles/new2/plugins/platforms/a2a/.a2a-override-source"
out="$(run remove --root "$r" --all)"; rc=$?
check "--all is refused outside install" bash -c "[[ $rc == 2 ]] && [[ -f '$r/plugins/platforms/a2a/.a2a-override-source' ]]"
r="$(mkroot rootlater $'plugins:\n  enabled:\n    - foo\n')"
mkdir -p "$r/profiles/p"; printf 'plugins:\n  enabled:\n    - bar\n' > "$r/profiles/p/config.yaml"
run install --root "$r" >/dev/null; run remove --root "$r" >/dev/null
run install --root "$r" --profile p >/dev/null   # nothing installed any more: a first install again, covers all
run remove --root "$r" >/dev/null; mkdir -p "$r/profiles/p/plugins/platforms/a2a"; echo "x" > "$r/profiles/p/plugins/platforms/a2a/.a2a-override-source"
run install --root "$r" --profile default >/dev/null
check "--profile default: adds the root home" test -f "$r/plugins/platforms/a2a/.a2a-override-source"

echo "$((n-fails))/$n passed"
exit $((fails > 0))
