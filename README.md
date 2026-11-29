# local-onvif-nvr

A lightweight, zero-dependency Python + FFmpeg local NVR and PTZ surveillance dashboard for ONVIF / RTSP IP cameras (tested on `TL-IPC44AW` on macOS Apple Silicon). It combines low-latency MJPEG live viewing, ONVIF PTZ control, real-time motion detection & clip recording, and **Full Replay Pro** — a 24/7 continuous 1080p hardware-encoded timeline NVR.

## Features

- **Live Dual-Stream Dashboard (`/`)**
  - Switch between `1080p` (`stream1`), `480p` (`stream2`), or side-by-side dual view (`on_demand` wake-up keeps camera Wi-Fi load minimal).
  - **ONVIF PTZ Control**: 8-way D-pad, keyboard `WASD` / Arrow keys, saved camera bookmarks, ONVIF presets, and configurable **Auto-Patrol** sweep.
  - **Motion Detection & Event Clips**: Real-time `80x60` grayscale frame-diff detector with configurable sensitivity, PTZ-move cooldown, pre-roll (`1-8s`), and post-roll MP4 encoding (`+faststart`).
  - **Live Telemetry**: LAN ping RTT/jitter/packet loss, stream FPS & frame age, host CPU/RAM/NIC throughput, and optional ZTE router MAC soft-kick auto-heal.
  - **Granular Settings Modal (`⚙️ 设置`)**: Live hot-reloadable configuration persisted in SQLite (`data/monitor.db`).

- **Full Replay Pro (`/replay`)**
  - **24/7 Continuous 1080p Recording**: Reuses the active RTSP `ffmpeg` pipeline with Apple `h264_videotoolbox` hardware encoding into 60-second clock-aligned MP4 segments (muted, browser-universal).
  - **Interactive Zoomable Timeline**: `24h / 4h / 1h / 15m` zoom, drag-to-scrub, 24h overview minimap, per-second **movement heatbars**, and event markers (`ptz`, `snapshot`, `record`).
  - **Pro Playback Tools**: `0.5x–8x` speed, **Skip Idle (`只看移动`)** auto-jump across quiet periods, one-click frame PNG snapshot, and lossless `-c:v copy` **time-range MP4 clip export**.
  - **3-Layer FIFO Storage Guard**: Automatic eviction by retention days (`1 / 3 / 5`), dedicated GB quota, and minimum disk free-space floor.

## Requirements

- **Python**: 3.10+ (uses Python standard library only — no `pip install` needed)
- **FFmpeg & FFprobe**: e.g. `brew install ffmpeg` (macOS `h264_videotoolbox` is used for continuous recording)
- **Camera**: IP camera with RTSP (`554`) and ONVIF PTZ (`2020`) enabled on the local network

## Quick Start

1. Clone the repository and configure environment variables:
   ```bash
   cp .env.example .env
   # Edit .env and set CAM_HOST, CAM_PASSWORD, etc.
   ```

2. Make the launch script executable and start the server:
   ```bash
   chmod +x start.sh
   ./start.sh
   ```

3. Open the dashboards in your browser:
   - Live Monitor: `http://localhost:8899/`
   - Full Replay Pro: `http://localhost:8899/replay`

4. (Optional) Register as a macOS background service (`launchd`) so it starts automatically at login and stays running:
   ```bash
   chmod +x service.sh
   ./service.sh install   # install & start (~Library/LaunchAgents/com.local-onvif-nvr.plist)
   ./service.sh status    # check running state
   ./service.sh logs      # tail stdout/stderr logs
   ./service.sh stop      # stop service
   ./service.sh uninstall # remove LaunchAgent
   ```

You can also pass arguments directly to `cat_viewer.py`:
```bash
python3 cat_viewer.py --host 192.168.1.100 --password your_password --bind 0.0.0.0 --port 8899
```

## Storage Estimation (1080p Continuous Full Replay)

| Preset | Resolution / FPS | Target Bitrate | Est. / Day | 3 Days | 5 Days |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `economy` (Default) | 1080p @ 6 fps | `450 kbps` | `~4.5 GB` | `~13.6 GB` | `~22.6 GB` |
| `balanced` | 1080p @ 10 fps | `700 kbps` | `~7.0 GB` | `~21.1 GB` | `~35.2 GB` |
| `hq` | 1080p @ 15 fps | `950 kbps` | `~9.6 GB` | `~28.7 GB` | `~47.8 GB` |

## Project Structure

- `cat_viewer.py` — HTTP server, REST/MJPEG/Range-MP4 endpoints, AutoPatrol & startup orchestration
- `media_engine.py` — RTSP `FrameHub`, motion detection, clip encoder, `h264_videotoolbox` continuous segmenter, network/system telemetry, and `WifiHealer`
- `ptz_client.py` — ONVIF WS-Security PTZ client
- `storage.py` — SQLite store for events, bookmarks, settings, continuous segment index, and FIFO eviction
- `static/index.html` — Live Monitor & Settings UI
- `static/replay.html` — Full Replay Pro timeline & clip export UI
- `static/favicon.svg` — Browser favicon & brand mark
- `start.sh` / `service.sh` / `.env.example` — Launch script, macOS `launchd` service manager, and environment template
