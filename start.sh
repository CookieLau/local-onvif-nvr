#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Ensure Homebrew & Python.org binaries are on PATH (needed under launchd)
export PATH="/opt/homebrew/bin:/usr/local/bin:/Library/Frameworks/Python.framework/Versions/Current/bin:/Library/Frameworks/Python.framework/Versions/3.13/bin:$PATH"

if [[ -f ".env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source ".env"
  set +a
fi

if [[ -z "${CAM_PASSWORD:-}" ]]; then
  echo "Error: CAM_PASSWORD is not set." >&2
  echo "Copy .env.example to .env and fill in CAM_PASSWORD, or export CAM_PASSWORD=..." >&2
  exit 1
fi

if ! command -v ffmpeg >/dev/null 2>&1 && [[ ! -x "/opt/homebrew/bin/ffmpeg" ]] && [[ ! -x "/usr/local/bin/ffmpeg" ]]; then
  echo "Error: ffmpeg not found. Install it first (e.g., brew install ffmpeg)." >&2
  exit 1
fi

exec python3 "$SCRIPT_DIR/cat_viewer.py" \
  --host "${CAM_HOST:-192.168.1.100}" \
  --onvif-port "${CAM_ONVIF_PORT:-2020}" \
  --user "${CAM_USER:-admin}" \
  --password "$CAM_PASSWORD" \
  --streams "${CAM_STREAMS:-stream1,stream2}" \
  --bind "${BIND_HOST:-0.0.0.0}" \
  --port "${BIND_PORT:-8899}" \
  --router-ip "${ROUTER_IP:-192.168.1.1}" \
  --router-password "${ROUTER_PASSWORD:-}" \
  --cam-mac "${CAM_MAC:-}" \
  --iface "${NET_IFACE:-}" \
  "$@"
