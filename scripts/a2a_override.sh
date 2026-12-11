#!/usr/bin/env bash
# Install, remove or inspect the async A2A plugin as a per-profile override of
# Hermes' bundled plugin (<home>/plugins/platforms/a2a in every Hermes home).
# Usage: a2a_override.sh install|remove|status [--root ~/.hermes] [--all] [--profile NAME]...
#
# install: the first install on a host (no home has the override yet) covers
# every Hermes home. After that, install only updates the homes that already
# have it, so a profile created later is never changed without being named:
# add one with --profile NAME ("default" is the root home), or all with --all.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC="$REPO/plugin/a2a"
ROOT="${HERMES_ROOT:-$HOME/.hermes}"
MARK=".a2a-override-source"
usage() { echo "usage: $0 install|remove|status [--root DIR] [--all] [--profile NAME]..." >&2; exit 2; }
cmd="${1:-status}"; shift || true
ALL=0; ADD=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --root) [[ $# -ge 2 ]] || usage; ROOT="$2"; shift 2;;
    --all) ALL=1; shift;;
    --profile) [[ $# -ge 2 && -n "$2" && "$2" != */* && "$2" != .* ]] || usage; ADD+=("$2"); shift 2;;
    *) usage;;
  esac
done
[[ "$cmd" == install || ( "$ALL" == 0 && ${#ADD[@]} -eq 0 ) ]] || usage
BUNDLED="$ROOT/hermes-agent/plugins/platforms/a2a"

homes() {
  echo "$ROOT"
  for d in "$ROOT"/profiles/*/; do [[ -f "$d/config.yaml" ]] && echo "${d%/}"; done
}


# A user-installed copy of a plugin must be listed in plugins.enabled of each
# profile (the bundled one loads without it). `hermes plugins enable` would also
# add the plugin's toolset to every platform of the profile, which this script
# avoids: it only inserts (or, on remove, deletes) the plugins.enabled entry.
# The new text is built in memory and parsed before the file is touched; on
# success the original is kept as config.yaml.a2a-override.bak.
edit_enabled() {  # edit_enabled add|remove <home>
  python3 -I - "$1" "$2/config.yaml" <<'PY'
import copy, os, re, shutil, sys, tempfile, yaml, pathlib
mode, p = sys.argv[1], pathlib.Path(sys.argv[2])
ENTRY = "platforms/a2a"
if not p.exists():
    sys.exit(0)

def warn(why):
    print(f"WARN {p}: could not edit safely; "
          f"{'add' if mode == 'add' else 'remove'} {ENTRY} "
          f"{'to' if mode == 'add' else 'from'} plugins.enabled by hand ({why})")
    sys.exit(0)

with open(p, newline="") as f:
    text = f.read()
try:
    cfg = yaml.safe_load(text)
except yaml.YAMLError:
    warn("file is not valid YAML")
if cfg is None:
    cfg = {}
if not isinstance(cfg, dict):
    warn("top level is not a mapping")
plugins = cfg.get("plugins")
if mode == "remove" and plugins is None:
    sys.exit(0)
if plugins is None:
    warn("no plugins block")
if not isinstance(plugins, dict):
    warn("plugins is not a mapping")
enabled = plugins.get("enabled")
if enabled is not None and not isinstance(enabled, list):
    warn("plugins.enabled is not a list")
present = ENTRY in (enabled or [])
if mode == "add" and present or mode == "remove" and not present:
    sys.exit(0)
if "enabled" not in plugins:
    if mode == "remove":
        sys.exit(0)
    warn("no plugins.enabled list")

lines = text.splitlines(keepends=True)
top = next((i for i, l in enumerate(lines) if re.match(r"plugins:\s*(#.*)?$", l)), None)
if top is None:
    warn("plugins block is not in plain block style")
key = None
for i in range(top + 1, len(lines)):
    l = lines[i]
    if l.strip() and not l.lstrip().startswith("#") and not l[0].isspace():
        break
    m = re.match(r"(\s+)enabled:\s*(#.*)?$", l)
    if m:
        key, kind = i, len(m.group(1))
        break
if key is None:
    warn("plugins.enabled is in flow style or not found as a block key")

# Items of the list: "- x" lines at the key's indent or deeper, up to the next
# line that is neither blank, a comment, an item nor an item continuation.
items, first = [], None
for i in range(key + 1, len(lines)):
    l = lines[i]
    if not l.strip() or l.lstrip().startswith("#"):
        continue
    ind = len(l) - len(l.lstrip())
    if ind > kind or (ind == kind and l.lstrip().startswith("- ")):
        if l.lstrip().startswith("- ") and first is None:
            first = i
        if l.lstrip().startswith("- ") and re.match(r"\s*-\s*(['\"]?)platforms/a2a\1\s*(#.*)?$", l):
            items.append(i)
        continue
    break

if mode == "add":
    ind = (len(lines[first]) - len(lines[first].lstrip())) if first is not None else kind + 2
    if not lines[key].endswith("\n"):
        lines[key] += "\n"
    lines.insert(key + 1, " " * ind + f"- {ENTRY}\n")
else:
    if not items:
        warn("entry is not a plain list item")
    for i in reversed(items):
        del lines[i]
w = [x for x in (enabled or []) if x != ENTRY]
if mode == "add":
    w.append(ENTRY)
elif not w:
    lines[key] = " " * kind + "enabled: []\n"
new = "".join(lines)
try:
    newcfg = yaml.safe_load(new)
except yaml.YAMLError:
    warn("result would not be valid YAML")
want = copy.deepcopy(cfg)
want["plugins"]["enabled"] = w
def norm(c):
    c = copy.deepcopy(c)
    c["plugins"]["enabled"] = sorted(c["plugins"].get("enabled") or [], key=repr)
    return c
try:
    ok = (norm(newcfg) == norm(want)
          and (ENTRY in (newcfg["plugins"].get("enabled") or [])) == (mode == "add"))
except (KeyError, TypeError, AttributeError):
    ok = False
if not ok:
    warn("result would not match the intended edit")

st = os.stat(p)
shutil.copy2(p, str(p) + ".a2a-override.bak")
fd, tmp = tempfile.mkstemp(dir=p.parent, prefix=".config.yaml.")
try:
    with os.fdopen(fd, "w", newline="") as f:
        f.write(new)
    os.chmod(tmp, st.st_mode & 0o7777)
    os.replace(tmp, p)
except BaseException:
    if os.path.exists(tmp):
        os.unlink(tmp)
    raise
print(f"{'enabled' if mode == 'add' else 'disabled'} {ENTRY} in {p}")
PY
}

src_rev() { git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown; }

case "$cmd" in
  install)
    [[ -f "$SRC/plugin.yaml" ]] || { echo "missing $SRC/plugin.yaml" >&2; exit 1; }
    rev="$(src_rev)"; rc=0
    for name in ${ADD[@]+"${ADD[@]}"}; do
      [[ "$name" == default ]] && h="$ROOT" || h="$ROOT/profiles/$name"
      [[ -f "$h/config.yaml" ]] || { echo "no such profile: $name ($h/config.yaml not found)" >&2; exit 1; }
    done
    # First install on this host: no home carries the marker yet.
    first=1
    while read -r h; do [[ -f "$h/plugins/platforms/a2a/$MARK" ]] && first=0; done < <(homes)
    while read -r h; do
      dst="$h/plugins/platforms/a2a"
      if [[ "$ALL" == 0 && "$first" == 0 && ! -f "$dst/$MARK" ]]; then
        name="$(basename "$h")"; [[ "$h" == "$ROOT" ]] && name=default
        named=0
        for a in ${ADD[@]+"${ADD[@]}"}; do [[ "$a" == "$name" ]] && named=1; done
        if [[ "$named" == 0 ]]; then
          [[ -d "$dst" ]] || echo "skipped $h: no override here (add it with: install --profile $name, or install --all)"
          [[ -d "$dst" ]] && echo "SKIP $dst: exists and was not installed by this script" >&2
          continue
        fi
      fi
      if [[ -d "$dst" && ! -f "$dst/$MARK" ]]; then
        echo "SKIP $dst: exists and was not installed by this script" >&2; continue
      fi
      # Build in a sibling temp dir (marker included) and swap it in, so a failed
      # copy never leaves an unmarked directory behind.
      mkdir -p "$h/plugins/platforms"
      tmp="$(mktemp -d "$h/plugins/platforms/.a2a-new.XXXXXX")"
      if ! { cp -a "$SRC/." "$tmp/" \
             && find "$tmp" -name __pycache__ -prune -exec rm -rf {} + \
             && printf 'repo=%s\nrev=%s\ninstalled=%s\n' "$REPO" "$rev" "$(date -Is)" > "$tmp/$MARK" \
             && chmod 755 "$tmp"; }; then
        rm -rf -- "$tmp"
        echo "FAIL $dst: copy failed, nothing changed" >&2; rc=1; continue
      fi
      rm -rf -- "$dst"; mv -- "$tmp" "$dst"
      echo "installed $rev -> $dst"
      edit_enabled add "$h"
    done < <(homes)
    echo "Restart the gateway to load it: systemctl --user restart hermes-gateway.service"
    exit "$rc"
    ;;
  remove)
    while read -r h; do
      dst="$h/plugins/platforms/a2a"
      if [[ -f "$dst/$MARK" ]]; then
        rm -rf -- "$dst"
        rmdir "$h/plugins/platforms" 2>/dev/null || true
        echo "removed $dst"
        edit_enabled remove "$h"
      fi
    done < <(homes)
    echo "Restart the gateway to fall back to the bundled plugin."
    ;;
  status)
    echo "bundled: $BUNDLED (hermes-agent $(git -C "$ROOT/hermes-agent" rev-parse --short HEAD 2>/dev/null || echo ?))"
    while read -r h; do
      dst="$h/plugins/platforms/a2a"
      if [[ -f "$dst/$MARK" ]]; then
        echo "$h: override $(grep '^rev=' "$dst/$MARK" | cut -d= -f2)"
      else
        echo "$h: bundled plugin"
      fi
    done < <(homes)
    # Upstream drift: files the bundled plugin changed relative to the base this
    # override was built on. Review these after every `hermes update`.
    if [[ -f "$REPO/BASE_COMMIT" ]]; then
      base="$(cat "$REPO/BASE_COMMIT")"
      if git -C "$ROOT/hermes-agent" cat-file -e "$base^{commit}" 2>/dev/null; then
        drift="$(git -C "$ROOT/hermes-agent" diff --stat "$base" HEAD -- plugins/platforms/a2a 2>/dev/null | tail -1 || true)"
        echo "upstream changes to the bundled a2a plugin since base $base: ${drift:-none}"
      else
        echo "upstream changes to the bundled a2a plugin since base $base: unknown (base commit not found in $ROOT/hermes-agent)"
      fi
    fi
    ;;
  *) usage;;
esac
