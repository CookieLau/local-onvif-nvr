#!/usr/bin/env bash
set -euo pipefail

LABEL="com.local-onvif-nvr"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PLIST_DIR="$HOME/Library/LaunchAgents"
PLIST_PATH="$PLIST_DIR/$LABEL.plist"
LOG_OUT="$SCRIPT_DIR/data/nvr.stdout.log"
LOG_ERR="$SCRIPT_DIR/data/nvr.stderr.log"
GUI_DOMAIN="gui/$(id -u)"

usage() {
  cat <<EOF
Usage: $(basename "$0") <command>

Manage Local ONVIF NVR as a macOS launchd background service ($LABEL).

Commands:
  install     Generate LaunchAgent plist, enable auto-start at login, and start service
  uninstall   Stop service and remove LaunchAgent plist
  start       Start the installed service
  stop        Stop the running service
  restart     Restart the service
  status      Show launchd service status
  logs        Tail stdout/stderr logs
EOF
}

write_plist() {
  mkdir -p "$PLIST_DIR" "$SCRIPT_DIR/data"
  local service_path="/opt/homebrew/bin:/usr/local/bin:/Library/Frameworks/Python.framework/Versions/Current/bin:/Library/Frameworks/Python.framework/Versions/3.13/bin:/usr/bin:/bin:/usr/sbin:/sbin"
  if [[ -n "${PATH:-}" ]]; then
    service_path="$PATH:$service_path"
  fi

  cat > "$PLIST_PATH" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>$LABEL</string>

  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>$SCRIPT_DIR/start.sh</string>
  </array>

  <key>WorkingDirectory</key>
  <string>$SCRIPT_DIR</string>

  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>$service_path</string>
  </dict>

  <key>RunAtLoad</key>
  <true/>

  <key>KeepAlive</key>
  <true/>

  <key>ThrottleInterval</key>
  <integer>5</integer>

  <key>StandardOutPath</key>
  <string>$LOG_OUT</string>

  <key>StandardErrorPath</key>
  <string>$LOG_ERR</string>
</dict>
</plist>
EOF
}

cmd_install() {
  if [[ ! -f "$SCRIPT_DIR/.env" ]]; then
    echo "Warning: $SCRIPT_DIR/.env not found. Make sure CAM_PASSWORD is configured before starting." >&2
  fi
  write_plist
  launchctl bootout "$GUI_DOMAIN/$LABEL" >/dev/null 2>&1 || true
  launchctl bootstrap "$GUI_DOMAIN" "$PLIST_PATH"
  echo "Installed and started $LABEL ($PLIST_PATH)"
  echo "Logs: $LOG_OUT / $LOG_ERR"
}

cmd_uninstall() {
  launchctl bootout "$GUI_DOMAIN/$LABEL" >/dev/null 2>&1 || true
  rm -f "$PLIST_PATH"
  echo "Uninstalled $LABEL"
}

cmd_start() {
  if [[ ! -f "$PLIST_PATH" ]]; then
    echo "Error: $PLIST_PATH not found. Run './service.sh install' first." >&2
    exit 1
  fi
  launchctl bootstrap "$GUI_DOMAIN" "$PLIST_PATH" 2>/dev/null || launchctl kickstart -k "$GUI_DOMAIN/$LABEL"
  echo "Started $LABEL"
}

cmd_stop() {
  launchctl bootout "$GUI_DOMAIN/$LABEL" >/dev/null 2>&1 || true
  echo "Stopped $LABEL"
}

cmd_restart() {
  if [[ ! -f "$PLIST_PATH" ]]; then
    echo "Error: $PLIST_PATH not found. Run './service.sh install' first." >&2
    exit 1
  fi
  launchctl kickstart -k "$GUI_DOMAIN/$LABEL"
  echo "Restarted $LABEL"
}

cmd_status() {
  if launchctl print "$GUI_DOMAIN/$LABEL" >/dev/null 2>&1; then
    launchctl print "$GUI_DOMAIN/$LABEL" | grep -E "state =|pid =|last exit code =" || true
  else
    echo "$LABEL is not loaded."
  fi
}

cmd_logs() {
  touch "$LOG_OUT" "$LOG_ERR"
  tail -n 50 -f "$LOG_OUT" "$LOG_ERR"
}

case "${1:-}" in
  install)   cmd_install ;;
  uninstall) cmd_uninstall ;;
  start)     cmd_start ;;
  stop)      cmd_stop ;;
  restart)   cmd_restart ;;
  status)    cmd_status ;;
  logs)      cmd_logs ;;
  *)         usage; exit 1 ;;
esac
