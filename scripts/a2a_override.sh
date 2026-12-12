#!/usr/bin/env bash
# Install, remove or inspect the async A2A plugin as a per-profile override of
# Hermes' bundled plugin (<home>/plugins/platforms/a2a in every Hermes home).
# It also installs the live view monitor/a2a-monitor, in the root home only.
# Usage: a2a_override.sh install|remove|status [--root ~/.hermes] [--all] [--profile NAME]...
#                                              [--monitor web|desktop|both|none]
#
# install: the first install on a host (no home has the override yet) covers
# every Hermes home. After that, install only updates the homes that already
# have it, so a profile created later is never changed without being named:
# add one with --profile NAME ("default" is the root home), or all with --all.
#
# --monitor: web puts the dashboard tab in <root>/plugins/a2a-monitor and adds
# a2a-monitor to the root plugins.enabled; desktop puts the Desktop app page in
# <root>/desktop-plugins/a2a-monitor (on the computer that runs the app); both
# does web and leaves the desktop page to the app, which copies it from the
# package on the same machine. With --monitor web|desktop|both and no override
# installed anywhere yet, the override is skipped unless --all or --profile is
# given, so the monitor can be installed alone (e.g. on a laptop with only the
# Desktop app). Without --monitor, install updates the monitor pieces it
# installed before; if there are none it asks on a terminal (or when
# A2A_OVERRIDE_ASK=1) and otherwise installs no monitor.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC="$REPO/plugin/a2a"
MON_SRC="$REPO/monitor/a2a-monitor"
ROOT="${HERMES_ROOT:-$HOME/.hermes}"
MARK=".a2a-override-source"
MON_MARK=".a2a-monitor-source"   # ours, in the web package and in the desktop folder
APP_MARK=".hermes-package.json"  # written by the Desktop app in a folder it manages
usage() { echo "usage: $0 install|remove|status [--root DIR] [--all] [--profile NAME]... [--monitor web|desktop|both|none]" >&2; exit 2; }
cmd="${1:-status}"; shift || true
ALL=0; ADD=(); MONITOR=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --root) [[ $# -ge 2 ]] || usage; ROOT="$2"; shift 2;;
    --all) ALL=1; shift;;
    --profile) [[ $# -ge 2 && -n "$2" && "$2" != */* && "$2" != .* ]] || usage; ADD+=("$2"); shift 2;;
    --monitor) [[ $# -ge 2 && "$2" =~ ^(web|desktop|both|none)$ ]] || usage; MONITOR="$2"; shift 2;;
    *) usage;;
  esac
done
[[ "$cmd" == install || ( "$ALL" == 0 && ${#ADD[@]} -eq 0 && -z "$MONITOR" ) ]] || usage
BUNDLED="$ROOT/hermes-agent/plugins/platforms/a2a"
WEB_DST="$ROOT/plugins/a2a-monitor"
DESK_DST="$ROOT/desktop-plugins/a2a-monitor"

homes() {
  echo "$ROOT"
  for d in "$ROOT"/profiles/*/; do [[ -f "$d/config.yaml" ]] && echo "${d%/}"; done
}


# A user-installed copy of a plugin must be listed in plugins.enabled of each
# profile (the bundled one loads without it). `hermes plugins enable` would also
# add the plugin's toolset to every platform of the profile, which this script
# avoids: it only inserts (or, on remove, deletes) the plugins.enabled entry.
# The new text is built in memory and parsed before the file is touched; on
# success the original is kept as config.yaml.<tag>.bak (a2a-override for the
# override, a2a-monitor for the monitor, so neither edit overwrites the other's).
edit_enabled() {  # edit_enabled add|remove <home> [entry [tag]]
  python3 -I - "$1" "$2/config.yaml" "${3:-platforms/a2a}" "${4:-a2a-override}" <<'PY'
import copy, os, re, shutil, sys, tempfile, yaml, pathlib
mode, p = sys.argv[1], pathlib.Path(sys.argv[2])
ENTRY, TAG = sys.argv[3], sys.argv[4]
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
        if l.lstrip().startswith("- ") and re.match(r"\s*-\s*(['\"]?)" + re.escape(ENTRY) + r"\1\s*(#.*)?$", l):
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
shutil.copy2(p, f"{p}.{TAG}.bak")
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
mon_marker() { printf 'repo=%s\nrev=%s\ninstalled=%s\n' "$REPO" "$rev" "$(date -Is)"; }

# Web tab: the whole package in the root home, staged beside and swapped in,
# with a2a_tasks.py next to the dashboard API that loads it.
monitor_web() {
  local dst="$WEB_DST" tmp
  if [[ ( -e "$dst" || -L "$dst" ) && ! -f "$dst/$MON_MARK" ]]; then
    echo "SKIP $dst: exists and was not installed by this script" >&2; return 0
  fi
  # Called as `monitor_web || rc=1`, where set -e is off: check each step.
  mkdir -p "$ROOT/plugins" && tmp="$(mktemp -d "$ROOT/plugins/.a2a-monitor-new.XXXXXX")" \
    || { echo "FAIL $dst: cannot create a staging directory, nothing changed" >&2; return 1; }
  if ! { cp -a "$MON_SRC/." "$tmp/" \
         && find "$tmp" -name __pycache__ -prune -exec rm -rf {} + \
         && cp "$REPO/scripts/a2a_tasks.py" "$tmp/dashboard/a2a_tasks.py" \
         && mon_marker > "$tmp/$MON_MARK" \
         && chmod 755 "$tmp"; }; then
    rm -rf -- "$tmp"
    echo "FAIL $dst: copy failed, nothing changed" >&2; return 1
  fi
  rm -rf -- "$dst" && mv -- "$tmp" "$dst" || { echo "FAIL $dst: could not swap in the new copy" >&2; return 1; }
  echo "installed monitor $rev -> $dst"
  edit_enabled add "$ROOT" a2a-monitor a2a-monitor || return 1
  echo "Restart the dashboard to load the A2A tab: systemctl --user restart hermes-dashboard.service (or restart \`hermes dashboard\`)"
}

# Desktop page: a standalone copy of desktop/plugin.js, on the computer that
# runs the Desktop app. A folder the app manages (APP_MARK) is never touched.
monitor_desktop() {
  local dst="$DESK_DST" new=0
  if [[ -f "$dst/$APP_MARK" ]]; then
    echo "left alone $dst: managed by the Desktop app ($APP_MARK), which updates it from the package"; return 0
  fi
  if [[ ( -e "$dst" || -L "$dst" ) && ! -f "$dst/$MON_MARK" ]]; then
    echo "SKIP $dst: exists and was not installed by this script" >&2; return 0
  fi
  [[ -d "$dst" ]] || new=1
  if ! { mkdir -p "$dst" \
         && cp "$MON_SRC/desktop/plugin.js" "$dst/.plugin.js.new" \
         && mon_marker > "$dst/$MON_MARK" \
         && mv -f -- "$dst/.plugin.js.new" "$dst/plugin.js"; }; then
    rm -f -- "$dst/.plugin.js.new"; [[ "$new" == 1 ]] && rm -rf -- "$dst"
    echo "FAIL $dst: copy failed" >&2; return 1
  fi
  echo "installed desktop page $rev -> $dst"
  echo "Switch it on in the Desktop app's Plugins page. Its data comes from the backend half: run \`install --monitor web\` on the Hermes host the app connects to."
}

case "$cmd" in
  install)
    [[ -f "$SRC/plugin.yaml" ]] || { echo "missing $SRC/plugin.yaml" >&2; exit 1; }
    rev="$(src_rev)"; rc=0
    # Which monitor pieces to install: the option, else the ones installed
    # before (update), else the answer to one question on a terminal.
    explicit=0; [[ -n "$MONITOR" && "$MONITOR" != none ]] && explicit=1
    if [[ -z "$MONITOR" ]]; then
      w=0; d=0
      [[ -f "$WEB_DST/$MON_MARK" ]] && w=1
      [[ -f "$DESK_DST/$MON_MARK" && ! -f "$DESK_DST/$APP_MARK" ]] && d=1
      if [[ "$w$d" != 00 ]]; then
        MONITOR=update
      elif [[ -t 0 || "${A2A_OVERRIDE_ASK:-}" == 1 ]]; then
        printf '%s\n' "Also install the A2A live view (monitor/a2a-monitor)?" \
          "  1) web dashboard tab" "  2) Desktop app page" "  3) both" "  4) none"
        printf 'Choice [4]: '
        ans=""; read -r ans || true; echo
        case "$ans" in
          1) MONITOR=web;; 2) MONITOR=desktop;; 3) MONITOR=both;; ""|4) MONITOR=none;;
          *) echo "unrecognised answer '$ans': no monitor installed"; MONITOR=none;;
        esac
      else
        MONITOR=none
        echo "monitor: not installed (add the live view with: install --monitor web|desktop|both)"
      fi
    fi
    if [[ "$MONITOR" != none && ! -f "$MON_SRC/plugin.yaml" ]]; then
      echo "missing $MON_SRC/plugin.yaml" >&2; exit 1
    fi
    for name in ${ADD[@]+"${ADD[@]}"}; do
      [[ "$name" == default ]] && h="$ROOT" || h="$ROOT/profiles/$name"
      [[ -f "$h/config.yaml" ]] || { echo "no such profile: $name ($h/config.yaml not found)" >&2; exit 1; }
    done
    # First install on this host: no home carries the marker yet.
    first=1
    while read -r h; do [[ -f "$h/plugins/platforms/a2a/$MARK" ]] && first=0; done < <(homes)
    # Monitor only: an explicit --monitor never makes the first install of the
    # override; that still needs a plain install, --profile or --all.
    skip=0
    if [[ "$explicit" == 1 && "$first" == 1 && "$ALL" == 0 && ${#ADD[@]} -eq 0 ]]; then
      skip=1
      echo "override: not installed under $ROOT, left out because --monitor was given (install it with: install, or install --all)"
    fi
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
    done < <([[ "$skip" == 1 ]] || homes)
    [[ "$skip" == 1 ]] || echo "Restart the gateway to load it: systemctl --user restart hermes-gateway.service"
    case "$MONITOR" in
      web) monitor_web || rc=1;;
      desktop) monitor_desktop || rc=1;;
      both)
        monitor_web || rc=1
        if [[ -f "$DESK_DST/$MON_MARK" && ! -f "$DESK_DST/$APP_MARK" ]]; then
          monitor_desktop || rc=1   # a standalone copy of ours: the app never updates it
        else
          echo "Desktop page: on this computer the Desktop app copies it from the package by itself (switch it on in its Plugins page), so no standalone copy is placed. On a different computer that runs the app, run there: scripts/a2a_override.sh install --monitor desktop"
        fi;;
      update)
        if [[ "$w" == 1 ]]; then monitor_web || rc=1; fi
        if [[ "$d" == 1 ]]; then monitor_desktop || rc=1; fi;;
    esac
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
    if [[ -f "$WEB_DST/$MON_MARK" ]]; then
      rm -rf -- "$WEB_DST"
      echo "removed $WEB_DST"
      edit_enabled remove "$ROOT" a2a-monitor a2a-monitor
      echo "Restart the dashboard to drop the A2A tab."
    fi
    if [[ -f "$DESK_DST/$MON_MARK" && ! -f "$DESK_DST/$APP_MARK" ]]; then
      rm -rf -- "$DESK_DST"
      echo "removed $DESK_DST"
    fi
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
    if [[ -f "$WEB_DST/$MON_MARK" ]]; then
      en="$(python3 -I -c 'import sys,yaml
c=yaml.safe_load(open(sys.argv[1])) or {}
p=c.get("plugins") if isinstance(c,dict) else None
e=p.get("enabled") if isinstance(p,dict) else None
print("yes" if isinstance(e,list) and "a2a-monitor" in e else "no")' "$ROOT/config.yaml" 2>/dev/null || echo unknown)"
      echo "monitor web: $WEB_DST $(grep '^rev=' "$WEB_DST/$MON_MARK" | cut -d= -f2), enabled $en"
    elif [[ -d "$WEB_DST" ]]; then
      echo "monitor web: $WEB_DST not installed by this script"
    else
      echo "monitor web: absent"
    fi
    if [[ -f "$DESK_DST/$APP_MARK" ]]; then
      echo "monitor desktop: $DESK_DST managed by the Desktop app"
    elif [[ -f "$DESK_DST/$MON_MARK" ]]; then
      echo "monitor desktop: $DESK_DST $(grep '^rev=' "$DESK_DST/$MON_MARK" | cut -d= -f2)"
    elif [[ -d "$DESK_DST" ]]; then
      echo "monitor desktop: $DESK_DST not installed by this script"
    else
      echo "monitor desktop: absent"
    fi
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
