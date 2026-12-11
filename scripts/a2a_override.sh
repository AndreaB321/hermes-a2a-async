#!/usr/bin/env bash
# Install, remove or inspect the async A2A plugin as a per-profile override of
# Hermes' bundled plugin (<home>/plugins/platforms/a2a in every Hermes home).
# Usage: a2a_override.sh install|remove|status [--root ~/.hermes]
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC="$REPO/plugin/a2a"
ROOT="${HERMES_ROOT:-$HOME/.hermes}"
MARK=".a2a-override-source"
cmd="${1:-status}"; shift || true
if [[ "${1:-}" == "--root" ]]; then ROOT="$2"; fi
BUNDLED="$ROOT/hermes-agent/plugins/platforms/a2a"

homes() {
  echo "$ROOT"
  for d in "$ROOT"/profiles/*/; do [[ -f "$d/config.yaml" ]] && echo "${d%/}"; done
}


# A user-installed copy of a plugin must be listed in plugins.enabled of each
# profile (the bundled one loads without it). `hermes plugins enable` would also
# add the plugin's toolset to every platform of the profile, which this script
# avoids: it only inserts the plugins.enabled entry.
ensure_enabled() {
  python3 -I - "$1/config.yaml" <<'PY'
import sys, yaml, pathlib
p = pathlib.Path(sys.argv[1])
if not p.exists():
    sys.exit(0)
text = p.read_text()
cfg = yaml.safe_load(text) or {}
plugins = cfg.get("plugins") or {}
enabled = plugins.get("enabled") or []
if "platforms/a2a" in enabled:
    sys.exit(0)
lines = text.splitlines(keepends=True)
try:
    top = next(i for i, l in enumerate(lines) if l.rstrip() == "plugins:")
    idx = next(i for i in range(top + 1, len(lines))
               if lines[i].rstrip() == "  enabled:" or not lines[i].startswith((" ", "\n")))
except StopIteration:
    print(f"WARN {p}: no plugins block; add platforms/a2a to plugins.enabled by hand"); sys.exit(0)
if lines[idx].rstrip() != "  enabled:":
    print(f"WARN {p}: no plugins.enabled list; add platforms/a2a by hand"); sys.exit(0)
lines.insert(idx + 1, "    - platforms/a2a\n")
p.write_text("".join(lines))
assert "platforms/a2a" in (yaml.safe_load(p.read_text())["plugins"]["enabled"])
print(f"enabled platforms/a2a in {p}")
PY
}

src_rev() { git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown; }

case "$cmd" in
  install)
    [[ -f "$SRC/plugin.yaml" ]] || { echo "missing $SRC/plugin.yaml" >&2; exit 1; }
    rev="$(src_rev)"
    while read -r h; do
      dst="$h/plugins/platforms/a2a"
      if [[ -d "$dst" && ! -f "$dst/$MARK" ]]; then
        echo "SKIP $dst: exists and was not installed by this script" >&2; continue
      fi
      mkdir -p "$dst"
      rm -rf -- "$dst"; mkdir -p "$dst"; cp -a "$SRC/." "$dst/"; find "$dst" -name __pycache__ -prune -exec rm -rf {} +
      printf 'repo=%s\nrev=%s\ninstalled=%s\n' "$REPO" "$rev" "$(date -Is)" > "$dst/$MARK"
      echo "installed $rev -> $dst"
      ensure_enabled "$h"
    done < <(homes)
    echo "Restart the gateway to load it: systemctl --user restart hermes-gateway.service"
    ;;
  remove)
    while read -r h; do
      dst="$h/plugins/platforms/a2a"
      if [[ -f "$dst/$MARK" ]]; then
        rm -rf -- "$dst"
        rmdir "$h/plugins/platforms" 2>/dev/null || true
        echo "removed $dst"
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
      drift="$(git -C "$ROOT/hermes-agent" diff --stat "$base" HEAD -- plugins/platforms/a2a 2>/dev/null | tail -1)"
      echo "upstream changes to the bundled a2a plugin since base $base: ${drift:-none}"
    fi
    ;;
  *) echo "usage: $0 install|remove|status [--root DIR]" >&2; exit 2;;
esac
