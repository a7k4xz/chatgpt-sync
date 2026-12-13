#!/usr/bin/env bash
# Install chatgpt-sync as a systemd user service, timer, and URL list watcher.
set -euo pipefail

usage() {
  echo "Usage: bash install.sh [--in-place | --home]"
  echo "  --in-place  Run from the directory containing install.sh"
  echo "  --home      Copy the launcher and script to ~/.chatgpt-sync"
}

case "${1-}" in
  --in-place) mode=in-place ;;
  --home) mode=home ;;
  -h|--help) usage; exit 0 ;;
  '')
    mode=in-place
    if [[ -t 0 ]]; then
      printf '1) Use this directory\n2) Install in ~/.chatgpt-sync\nLocation [1]: '
      read -r choice
      case "$choice" in
        ''|1) ;;
        2) mode=home ;;
        *) usage; exit 1 ;;
      esac
    fi
    ;;
  *) usage >&2; exit 1 ;;
esac
if (( $# > 1 )); then usage >&2; exit 1; fi

NODE="$(command -v node)" || { echo "Node.js 22.12 or later is required" >&2; exit 1; }
"$NODE" -e 'const [major, minor] = process.versions.node.split(".").map(Number); process.exit(major > 22 || (major === 22 && minor >= 12) ? 0 : 1)' || {
  echo "Node.js 22.12 or later is required" >&2
  exit 1
}
if ! systemctl --user show-environment >/dev/null; then
  echo "A systemd user session is required for scheduling. See the README for manual use." >&2
  exit 1
fi

SRC="$(cd -- "$(dirname -- "$0")" && pwd -P)"
INSTALL_DIR="$SRC"
if [[ "$mode" == home ]]; then
  mkdir -p -- "$HOME/.chatgpt-sync"
  INSTALL_DIR="$(cd -- "$HOME/.chatgpt-sync" && pwd -P)"
fi

LAUNCHER="$INSTALL_DIR/chatgpt-sync"
SCRIPT="$INSTALL_DIR/chatgpt-sync.mjs"
UNITS="$HOME/.config/systemd/user"

if [[ "$INSTALL_DIR" != "$SRC" ]]; then
  install -m 755 -- "$SRC/chatgpt-sync" "$LAUNCHER"
  install -m 644 -- "$SRC/chatgpt-sync.mjs" "$SRC/package.json" "$SRC/package-lock.json" \
    "$SRC/LICENSE" "$SRC/katex-fonts.LICENSE" "$INSTALL_DIR/"
fi
chmod +x -- "$LAUNCHER"

if [[ -f "$HOME/.config/chatgpt-sync/env" ]]; then
  ROOT="$(env -u CHATGPT_ARCHIVE_DIR "$NODE" "$SCRIPT" setup-archive)"
else
  ROOT="$("$NODE" "$SCRIPT" setup-archive)"
fi

# Quote ExecStart arguments for systemd and escape specifiers.
unit_arg() {
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  value="${value//%/%%}"
  printf '"%s"' "$value"
}

cat > "$UNITS/chatgpt-sync.service" <<EOF_UNIT
[Unit]
Description=Sync ChatGPT chats
Wants=network-online.target
After=network-online.target

[Service]
Type=oneshot
EnvironmentFile=-%h/.config/chatgpt-sync/env
ExecStart=:$(unit_arg "$NODE") $(unit_arg "$SCRIPT") sync
# Exit 2 means the token needs attention; exit 3 means rate limiting paused the crawl.
SuccessExitStatus=2 3
EOF_UNIT

cat > "$UNITS/chatgpt-sync.timer" <<'EOF_UNIT'
[Unit]
Description=Periodic ChatGPT sync

[Timer]
# systemd only adds random delay, so start at the lower end of 24h ± 2h.
OnActiveSec=22h
OnUnitActiveSec=22h
RandomizedDelaySec=4h
AccuracySec=1us

[Install]
WantedBy=timers.target
EOF_UNIT

if ! CHATGPT_ARCHIVE_DIR="$ROOT" "$NODE" "$SCRIPT" setup-viewer; then
  printf 'Warning: viewer libraries were unavailable. Retry with %q setup-viewer\n' "$LAUNCHER"
fi

systemctl --user daemon-reload
systemctl --user enable --now chatgpt-sync.timer chatgpt-sync.path
systemctl --user try-restart chatgpt-sync.timer chatgpt-sync.path

user_name="$(id -un)"
if ! linger="$(loginctl show-user --property=Linger --value "$user_name" 2>/dev/null)"; then
  linger=unknown
fi
if [[ "$linger" != yes ]]; then
  if [[ "$linger" == no ]]; then
    printf 'Warning: systemd lingering is disabled.\n' >&2
  else
    printf 'Warning: could not determine whether systemd lingering is enabled.\n' >&2
  fi
  printf 'Without lingering, scheduled syncs may stop after logout and wait for login after boot.\n' >&2
  if [[ -t 0 ]]; then
    if read -r -p 'Enable lingering so syncs can run while you are logged out? [y/N] ' choice; then
      case "${choice,,}" in
        y|yes)
          if loginctl enable-linger "$user_name"; then
            printf 'Systemd lingering enabled.\n'
          else
            printf 'Warning: could not enable systemd lingering. The timer and watcher are installed.\n' >&2
          fi
          ;;
      esac
    fi
  else
    printf 'To enable it later, run: loginctl enable-linger %q\n' "$user_name" >&2
  fi
fi

printf '\nInstalled. Launcher: %q\n' "$LAUNCHER"
printf 'Add this to your shell startup file to run chatgpt-sync from anywhere:\n  export PATH=%q:"$PATH"\n' "$INSTALL_DIR"
printf 'Set a token:   %q set-token\n' "$LAUNCHER"
printf 'Edit the list: %s/urls.txt\n' "$ROOT"
printf 'Open archive:  %s/index.html\n' "$ROOT"
printf 'Start sync:    systemctl --user start chatgpt-sync.service\n'
printf 'Follow logs:   journalctl --user -u chatgpt-sync -f\n'
