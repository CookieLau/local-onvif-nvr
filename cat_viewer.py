#!/usr/bin/env python3
"""Local ONVIF NVR: RTSP-over-TCP monitor dashboard with ONVIF PTZ, motion recording, and continuous replay."""

import argparse
import datetime
import json
import os
import shutil
import signal
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from bark_notifier import BarkNotifier
from digest_engine import DailyDigestManager
from media_engine import (
    FrameHub,
    NetworkTelemetry,
    SystemMetrics,
    WifiHealer,
    export_continuous_clip,
)
from ptz_client import OnvifPtzClient
from storage import FULL_REPLAY_PRESETS, MonitorStorage


BASE_DIR = Path(__file__).resolve().parent
STATIC_INDEX = BASE_DIR / "static" / "index.html"
STATIC_REPLAY = BASE_DIR / "static" / "replay.html"
STATIC_FAVICON = BASE_DIR / "static" / "favicon.svg"


class AutoPatrol:
    """Cycles camera horizontally or through saved spots when enabled."""

    def __init__(self, ptz: OnvifPtzClient, storage: MonitorStorage) -> None:
        self.ptz = ptz
        self.storage = storage
        self.enabled = False
        self.interval_sec = 10
        self._lock = threading.Lock()
        self._idx = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def set_enabled(self, flag: bool) -> dict:
        with self._lock:
            self.enabled = bool(flag)
            self._idx = 0
        msg = "开启自动巡航扫视" if self.enabled else "停止自动巡航"
        self.storage.add_event("ptz", msg)
        return {"enabled": self.enabled, "message": msg}

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        default_sweep = [
            ("巡航·左侧", 0.35, 0.65),
            ("巡航·中间", -0.10, 0.65),
            ("巡航·右侧", -0.55, 0.65),
        ]
        while not self._stop.is_set():
            if self.enabled:
                try:
                    bms = self.storage.list_bookmarks()
                    targets = (
                        [(f"巡航·{b['name']}", b["x"], b["y"]) for b in bms]
                        if len(bms) >= 2
                        else default_sweep
                    )
                    label, tx, ty = targets[self._idx % len(targets)]
                    self._idx += 1
                    self.ptz.goto_position(tx, ty, label=label)
                except Exception:
                    pass
            self._stop.wait(max(3, min(60, int(self.interval_sec))))


def make_handler(
    hubs: dict[str, FrameHub],
    get_motion_hub,
    apply_settings,
    ptz: OnvifPtzClient,
    storage: MonitorStorage,
    telemetry: NetworkTelemetry,
    sys_metrics: SystemMetrics,
    healer: WifiHealer,
    patrol: AutoPatrol,
    notifier: BarkNotifier,
    digest_mgr: DailyDigestManager,
):
    stream_names = list(hubs.keys())
    raw_html = STATIC_INDEX.read_text(encoding="utf-8")
    page_bytes = raw_html.replace("__INITIAL_POS__", json.dumps(ptz.initial_pos)).encode("utf-8")
    cached_presets: dict = {"ts": 0.0, "items": []}

    def get_presets_cached() -> list[dict]:
        now = time.time()
        if now - cached_presets["ts"] > 30.0:
            try:
                cached_presets["items"] = ptz.get_presets()
                cached_presets["ts"] = now
            except Exception:
                pass
        return cached_presets["items"]

    class DashboardHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args) -> None:
            return

        def _send_json(self, code: int, payload: dict) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict:
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def _serve_snapshot(self, hub: FrameHub) -> None:
            hub.touch(25.0)
            frame = hub.get_latest()
            if not frame:
                _, frame = hub.wait_next_frame(0, timeout=12.0)
            if not frame:
                self.send_error(HTTPStatus.SERVICE_UNAVAILABLE, "No frame available yet")
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "image/jpeg")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(frame)))
            self.end_headers()
            self.wfile.write(frame)

        def _serve_mjpeg(self, hub: FrameHub) -> None:
            self.close_connection = True
            self.send_response(HTTPStatus.OK)
            self.send_header("Connection", "close")
            self.send_header("Content-Type", "multipart/x-mixed-replace; boundary=frame")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            hub.add_viewer()
            seq = 0
            try:
                while True:
                    seq, frame = hub.wait_next_frame(seq, timeout=2.5)
                    if not frame:
                        continue
                    header = (
                        b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
                        + str(len(frame)).encode("ascii")
                        + b"\r\n\r\n"
                    )
                    self.wfile.write(header + frame + b"\r\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                return
            finally:
                hub.remove_viewer()

        def _serve_file_with_range(self, base_dir: Path, rel_name: str, content_type: str) -> None:
            safe_name = os.path.basename(unquote(rel_name))
            target = (base_dir / safe_name).resolve()
            if not target.is_file() or target.parent != base_dir.resolve():
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            self._serve_path_with_range(target, content_type)

        def _serve_path_with_range(self, target: Path, content_type: str) -> None:
            file_size = target.stat().st_size
            range_hdr = self.headers.get("Range")
            if range_hdr and range_hdr.startswith("bytes="):
                spec = range_hdr[6:].split(",")[0].strip()
                parts = spec.split("-")
                start = int(parts[0]) if parts[0] else 0
                end = int(parts[1]) if len(parts) > 1 and parts[1] else file_size - 1
                start = max(0, min(start, file_size - 1))
                end = max(start, min(end, file_size - 1))
                length = end - start + 1
                self.send_response(HTTPStatus.PARTIAL_CONTENT)
                self.send_header("Content-Type", content_type)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Cache-Control", "public, max-age=3600")
                self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
                self.send_header("Content-Length", str(length))
                self.end_headers()
                with target.open("rb") as fh:
                    fh.seek(start)
                    remaining = length
                    while remaining > 0:
                        chunk = fh.read(min(65536, remaining))
                        if not chunk:
                            break
                        self.wfile.write(chunk)
                        remaining -= len(chunk)
                return

            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "public, max-age=3600")
            self.send_header("Content-Length", str(file_size))
            self.end_headers()
            with target.open("rb") as fh:
                while True:
                    chunk = fh.read(65536)
                    if not chunk:
                        break
                    self.wfile.write(chunk)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/":
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(page_bytes)))
                self.end_headers()
                self.wfile.write(page_bytes)
                return

            if path == "/replay":
                if not STATIC_REPLAY.is_file():
                    self.send_error(HTTPStatus.NOT_FOUND)
                    return
                data = STATIC_REPLAY.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return

            if path in ("/favicon.svg", "/favicon.ico"):
                if not STATIC_FAVICON.is_file():
                    self.send_error(HTTPStatus.NOT_FOUND)
                    return
                data = STATIC_FAVICON.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "image/svg+xml; charset=utf-8")
                self.send_header("Cache-Control", "public, max-age=3600")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return

            if path == "/api/settings":
                self._send_json(HTTPStatus.OK, storage.get_settings())
                return

            if path == "/api/replay/days":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "days": storage.list_continuous_days(),
                        "continuous": storage.continuous_stats(),
                        "settings": storage.get_settings(),
                        "presets": FULL_REPLAY_PRESETS,
                    },
                )
                return

            if path == "/api/replay/timeline":
                qs = parse_qs(parsed.query)
                default_day = datetime.date.today().strftime("%Y-%m-%d")
                date_str = qs.get("date", [default_day])[0]
                tl = storage.get_continuous_timeline(
                    date_str, motion_threshold=get_motion_hub().threshold_pct()
                )
                tl["continuous"] = storage.continuous_stats()
                self._send_json(HTTPStatus.OK, tl)
                return

            if path == "/api/telemetry":
                motion_hub = get_motion_hub()
                try:
                    pos = ptz.get_status()
                except Exception:
                    pos = {"x": ptz.initial_pos["x"], "y": ptz.initial_pos["y"]}
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "server_ts": time.time(),
                        "motion": motion_hub.status_snapshot(),
                        "streams": {name: hub.status_snapshot() for name, hub in hubs.items()},
                        "network": telemetry.snapshot(),
                        "system": sys_metrics.snapshot(),
                        "storage": storage.storage_stats(),
                        "continuous": storage.continuous_stats(),
                        "settings": storage.get_settings(),
                        "auto_heal": healer.auto_heal,
                        "patrol_enabled": patrol.enabled,
                        "bark_stats": notifier.stats_snapshot(),
                        "digest_status": digest_mgr.status_snapshot(),
                        "ptz": {
                            "x": pos["x"],
                            "y": pos["y"],
                            "presets": get_presets_cached(),
                            "bookmarks": storage.list_bookmarks(),
                        },
                    },
                )
                return

            if path == "/api/events":
                qs = parse_qs(parsed.query)
                category = qs.get("category", ["all"])[0]
                self._send_json(HTTPStatus.OK, {"events": storage.list_events(category=category)})
                return

            if path == "/api/digests":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "digests": storage.list_daily_digests(),
                        "status": digest_mgr.status_snapshot(),
                        "bark_stats": notifier.stats_snapshot(),
                    },
                )
                return

            if path == "/api/ptz/status":
                try:
                    data = ptz.get_status()
                    data["presets"] = get_presets_cached()
                    data["bookmarks"] = storage.list_bookmarks()
                    self._send_json(HTTPStatus.OK, data)
                except Exception as exc:
                    self._send_json(HTTPStatus.BAD_GATEWAY, {"error": str(exc)})
                return

            if path.startswith("/media/recordings/"):
                name = path[len("/media/recordings/") :]
                ctype = "image/jpeg" if name.endswith(".jpg") else "video/mp4"
                self._serve_file_with_range(storage.recordings_dir, name, ctype)
                return

            if path.startswith("/media/snapshots/"):
                name = path[len("/media/snapshots/") :]
                self._serve_file_with_range(storage.snapshots_dir, name, "image/jpeg")
                return

            if path.startswith("/media/continuous/"):
                rel = unquote(path[len("/media/continuous/") :])
                parts = rel.split("/", 1)
                if len(parts) != 2:
                    self.send_error(HTTPStatus.NOT_FOUND)
                    return
                target = storage.resolve_continuous_file(parts[0], parts[1])
                if not target:
                    self.send_error(HTTPStatus.NOT_FOUND)
                    return
                self._serve_path_with_range(target, "video/mp4")
                return

            if path.startswith("/media/exports/"):
                name = path[len("/media/exports/") :]
                self._serve_file_with_range(storage.exports_dir, name, "video/mp4")
                return

            if path.startswith("/media/digests/"):
                name = path[len("/media/digests/") :]
                ctype = "image/jpeg" if name.endswith(".jpg") else "video/mp4"
                self._serve_file_with_range(storage.digests_dir, name, ctype)
                return

            if path == "/snapshot.jpg":
                self._serve_snapshot(hubs[stream_names[0]])
                return

            if path == "/stream.mjpg":
                self._serve_mjpeg(hubs[stream_names[0]])
                return

            for name, hub in hubs.items():
                if path == f"/{name}.mjpg":
                    self._serve_mjpeg(hub)
                    return
                if path == f"/snapshot/{name}.jpg":
                    self._serve_snapshot(hub)
                    return

            self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            try:
                body = self._read_json_body()
                if path == "/api/ptz/step":
                    if patrol.enabled:
                        patrol.set_enabled(False)
                    pan = int(body.get("pan", 0))
                    tilt = int(body.get("tilt", 0))
                    step = max(0.01, min(0.5, float(body.get("step", 0.12))))
                    self._send_json(HTTPStatus.OK, ptz.step_move(pan, tilt, step))
                    return
                if path == "/api/ptz/goto":
                    if patrol.enabled:
                        patrol.set_enabled(False)
                    self._send_json(
                        HTTPStatus.OK,
                        ptz.goto_position(body["x"], body["y"], label=body.get("label")),
                    )
                    return
                if path == "/api/ptz/preset":
                    if patrol.enabled:
                        patrol.set_enabled(False)
                    self._send_json(
                        HTTPStatus.OK,
                        ptz.goto_preset(str(body["token"]), name=body.get("name")),
                    )
                    return
                if path == "/api/ptz/stop":
                    if patrol.enabled:
                        patrol.set_enabled(False)
                    self._send_json(HTTPStatus.OK, ptz.stop())
                    return
                if path == "/api/bookmarks":
                    pos = ptz.get_status()
                    bm = storage.add_bookmark(str(body.get("name", "")), pos["x"], pos["y"])
                    storage.add_event("ptz", f"收藏视角「{bm['name']}」 ({bm['x']:.3f}, {bm['y']:.3f})")
                    self._send_json(HTTPStatus.OK, {"bookmark": bm})
                    return
                if path == "/api/snapshot":
                    stream = str(body.get("stream", stream_names[0]))
                    hub = hubs.get(stream, hubs[stream_names[0]])
                    hub.touch(25.0)
                    frame = hub.get_latest()
                    if not frame:
                        _, frame = hub.wait_next_frame(0, timeout=14.0)
                    if not frame:
                        self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "暂无可用画面"})
                        return
                    fname = f"snap_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.jpg"
                    (storage.snapshots_dir / fname).write_bytes(frame)
                    size_kb = round(len(frame) / 1024, 1)
                    storage.add_event(
                        "snapshot",
                        f"已抓拍高清截图 ({size_kb} KB)",
                        media_type="image",
                        media_file=fname,
                    )
                    rotated = storage.enforce_storage_quota()
                    if rotated:
                        storage.add_event("system", f"已触发存储轮替清理 {len(rotated)} 个旧媒体文件")
                    self._send_json(HTTPStatus.OK, {"file": fname, "size_kb": size_kb})
                    return
                if path == "/api/bark/test":
                    res = notifier.send_test(body if isinstance(body, dict) else None)
                    status = HTTPStatus.OK if res.get("ok") else HTTPStatus.BAD_REQUEST
                    self._send_json(status, res)
                    return
                if path == "/api/bark/flush":
                    res = notifier.flush_digest_now()
                    status = HTTPStatus.OK if res.get("ok") else HTTPStatus.BAD_REQUEST
                    self._send_json(status, res)
                    return
                if path == "/api/digests/generate":
                    mode = str(body.get("mode", "last24h"))
                    date_str = body.get("date")
                    hour = body.get("hour")
                    notify_flag = bool(body.get("notify", False))
                    res = digest_mgr.trigger_async(
                        mode=mode,
                        date_str=str(date_str) if date_str else None,
                        hour=int(hour) if hour is not None else None,
                        notify_bark=notify_flag,
                    )
                    status = HTTPStatus.OK if res.get("started") else HTTPStatus.CONFLICT
                    self._send_json(status, res)
                    return
                if path == "/api/settings":
                    cfg = storage.update_settings(body)
                    apply_settings(cfg)
                    rotated = storage.enforce_storage_quota()
                    fr_rotated = storage.enforce_continuous_quota(
                        days=cfg["full_replay_days"],
                        max_gb=cfg["full_replay_max_gb"],
                        min_free_gb=cfg["full_replay_min_free_gb"],
                    )
                    res_label = "1080p 主码流" if cfg["recording_stream"] == "stream1" else "480p 副码流"
                    fr_txt = (
                        f" · 连续回放 {cfg['full_replay_days']}天/{cfg['full_replay_max_gb']}GB"
                        if cfg.get("full_replay_enabled")
                        else " · 连续回放已关闭"
                    )
                    msg = f"已保存系统设置（录像源 {res_label} · CRF {cfg['record_crf']}{fr_txt}）"
                    total_clean = len(rotated) + len(fr_rotated)
                    if total_clean:
                        msg += f"，并清理 {total_clean} 个旧文件"
                    storage.add_event("system", msg)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "settings": cfg,
                            "storage": storage.storage_stats(),
                            "continuous": storage.continuous_stats(),
                        },
                    )
                    return
                if path == "/api/replay/export":
                    clip_info = export_continuous_clip(
                        get_motion_hub().ffmpeg_bin,
                        storage,
                        float(body["start_ts"]),
                        float(body["end_ts"]),
                    )
                    storage.add_event(
                        "record",
                        f"已导出全天候回放剪辑 ({clip_info['duration_sec']}s · {clip_info['size_mb']} MB)",
                    )
                    self._send_json(HTTPStatus.OK, clip_info)
                    return
                if path == "/api/storage/config":
                    cfg = storage.update_settings({"max_storage_mb": body.get("max_storage_mb", 500)})
                    rotated = storage.enforce_storage_quota()
                    storage.add_event("system", f"本地存储上限已设为 {cfg['max_storage_mb']} MB" + (f"（已清理 {len(rotated)} 个旧文件）" if rotated else ""))
                    self._send_json(HTTPStatus.OK, storage.storage_stats())
                    return
                if path == "/api/record/start":
                    ok = get_motion_hub().start_manual_recording()
                    self._send_json(
                        HTTPStatus.OK if ok else HTTPStatus.CONFLICT,
                        {"recording": True} if ok else {"error": "当前正在录像中"},
                    )
                    return
                if path == "/api/record/stop":
                    ok = get_motion_hub().stop_manual_recording()
                    self._send_json(HTTPStatus.OK, {"stopped": ok})
                    return
                if path == "/api/motion/config":
                    patch = {}
                    if "armed" in body:
                        patch["motion_armed"] = bool(body["armed"])
                    if "sensitivity" in body:
                        patch["sensitivity"] = int(body["sensitivity"])
                    cfg = storage.update_settings(patch) if patch else storage.get_settings()
                    apply_settings(cfg)
                    if "armed" in patch:
                        state_txt = "已布防移动侦测自动录像" if cfg["motion_armed"] else "已撤防移动侦测"
                        storage.add_event("system", state_txt)
                    self._send_json(HTTPStatus.OK, get_motion_hub().status_snapshot())
                    return
                if path == "/api/patrol":
                    self._send_json(HTTPStatus.OK, patrol.set_enabled(bool(body.get("enabled", False))))
                    return
                if path == "/api/camera/reconnect":
                    threading.Thread(target=healer.kick_camera, args=("手动点击无线重连",), daemon=True).start()
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": "已下发 3 秒无线重连指令"})
                    return
                if path == "/api/camera/auto_heal":
                    cfg = storage.update_settings({"auto_heal": bool(body.get("enabled", True))})
                    apply_settings(cfg)
                    storage.add_event("system", "已开启断联自动重连保活" if healer.auto_heal else "已关闭断联自动重连")
                    self._send_json(HTTPStatus.OK, {"auto_heal": healer.auto_heal})
                    return
                self.send_error(HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"error": str(exc)})

        def do_DELETE(self) -> None:
            path = urlparse(self.path).path
            if path.startswith("/api/bookmarks/"):
                bm_id = int(path.rsplit("/", 1)[-1])
                ok = storage.delete_bookmark(bm_id)
                self._send_json(HTTPStatus.OK, {"deleted": ok})
                return
            if path.startswith("/api/events/"):
                ev_id = int(path.rsplit("/", 1)[-1])
                ok = storage.delete_event_media(ev_id)
                self._send_json(HTTPStatus.OK, {"deleted": ok})
                return
            if path.startswith("/api/digests/"):
                dg_id = int(path.rsplit("/", 1)[-1])
                ok = storage.delete_daily_digest(dg_id)
                self._send_json(HTTPStatus.OK, {"deleted": ok})
                return
            self.send_error(HTTPStatus.NOT_FOUND)

    return DashboardHandler


def resolve_ffmpeg() -> str:
    for candidate in (shutil.which("ffmpeg"), "/opt/homebrew/bin/ffmpeg", "/usr/local/bin/ffmpeg"):
        if candidate and os.path.isfile(candidate):
            return candidate
    raise FileNotFoundError("ffmpeg not found in PATH or /opt/homebrew/bin")


def main() -> int:
    parser = argparse.ArgumentParser(description="Local ONVIF NVR monitor dashboard")
    parser.add_argument("--host", default=os.environ.get("CAM_HOST", "192.168.1.100"), help="Camera IP")
    parser.add_argument("--onvif-port", type=int, default=int(os.environ.get("CAM_ONVIF_PORT", "2020")), help="Camera ONVIF port")
    parser.add_argument("--user", default=os.environ.get("CAM_USER", "admin"), help="Camera username")
    parser.add_argument(
        "--password",
        default=os.environ.get("CAM_PASSWORD", ""),
        help="Camera password (or set CAM_PASSWORD env var)",
    )
    parser.add_argument(
        "--streams",
        default=os.environ.get("CAM_STREAMS", "stream1,stream2"),
        help="Comma-separated RTSP stream paths (default: stream1,stream2)",
    )
    parser.add_argument("--fps", type=int, default=8, help="Output MJPEG fps")
    parser.add_argument("--quality", type=int, default=4, help="JPEG quality (2=best..31)")
    parser.add_argument("--bind", default=os.environ.get("BIND_HOST", "127.0.0.1"), help="Listen address")
    parser.add_argument("--port", type=int, default=int(os.environ.get("BIND_PORT", "8899")), help="Listen port")
    parser.add_argument("--max-storage-mb", type=int, default=None, help="Max local recordings+snapshots cache in MB")
    parser.add_argument("--router-ip", default=os.environ.get("ROUTER_IP", "192.168.1.1"), help="Gateway/Router IP")
    parser.add_argument("--router-password", default=os.environ.get("ROUTER_PASSWORD", ""), help="Optional router admin password for Wi-Fi soft-kick")
    parser.add_argument("--cam-mac", default=os.environ.get("CAM_MAC", ""), help="Optional camera MAC address for Wi-Fi soft-kick")
    parser.add_argument("--iface", default=os.environ.get("NET_IFACE", ""), help="Network interface for NIC metrics (auto-detected if omitted)")
    args = parser.parse_args()

    if not args.password:
        print("Error: pass --password <pwd> or set CAM_PASSWORD", file=sys.stderr)
        return 1

    stream_list = [s.strip() for s in args.streams.split(",") if s.strip()]
    if not stream_list:
        print("Error: no streams specified", file=sys.stderr)
        return 1

    ffmpeg_bin = resolve_ffmpeg()
    storage = MonitorStorage(str(BASE_DIR), max_storage_mb=args.max_storage_mb)
    storage.enforce_storage_quota()
    cfg = storage.get_settings()

    rec_stream = cfg["recording_stream"] if cfg["recording_stream"] in stream_list else stream_list[0]
    state = {"motion_stream": rec_stream}
    ptz_cooldown_ref = {"sec": float(cfg["ptz_cooldown_sec"])}
    notifier = BarkNotifier(cfg)
    notifier.start()
    digest_mgr = DailyDigestManager(ffmpeg_bin, storage, notifier=notifier)
    digest_mgr.start()

    hubs: dict[str, FrameHub] = {}
    for name in stream_list:
        rtsp_url = f"rtsp://{args.user}:{args.password}@{args.host}:554/{name}"
        is_hq = name == "stream1"
        is_rec = name == rec_stream
        hub = FrameHub(
            ffmpeg_bin=ffmpeg_bin,
            name=name,
            rtsp_url=rtsp_url,
            fps=(min(6, args.fps) if is_hq else args.fps),
            quality=args.quality,
            storage=storage,
            enable_motion=is_rec,
            on_demand=(not is_rec),
            notifier=notifier,
        )
        hub.apply_settings(cfg)
        hub.start()
        hubs[name] = hub

    def get_motion_hub() -> FrameHub:
        return hubs.get(state["motion_stream"], hubs[stream_list[0]])

    def on_ptz_move(reason: str, _x: float, _y: float) -> None:
        get_motion_hub().suppress_motion(ptz_cooldown_ref["sec"])
        storage.add_event("ptz", reason)

    ptz = OnvifPtzClient(
        args.host, args.onvif_port, args.user, args.password, on_move=on_ptz_move
    )
    telemetry = NetworkTelemetry(args.host, gateway=args.router_ip)
    telemetry.start()
    sys_metrics = SystemMetrics(iface=args.iface)
    sys_metrics.start()
    healer = WifiHealer(
        get_motion_hub,
        storage,
        router_ip=args.router_ip,
        router_pwd=args.router_password,
        cam_mac=args.cam_mac,
        notifier=notifier,
    )
    healer.start()
    patrol = AutoPatrol(ptz, storage)

    def apply_all_settings(new_cfg: dict) -> None:
        target = new_cfg["recording_stream"] if new_cfg["recording_stream"] in hubs else stream_list[0]
        state["motion_stream"] = target
        for name, hub in hubs.items():
            hub.apply_settings(new_cfg)
            is_rec = name == target
            hub.reconfigure_mode(
                enable_motion=is_rec,
                on_demand=(not is_rec),
                armed=bool(new_cfg["motion_armed"]),
            )
        ptz_cooldown_ref["sec"] = float(new_cfg["ptz_cooldown_sec"])
        healer.auto_heal = bool(new_cfg["auto_heal"])
        healer.outage_sec = int(new_cfg["auto_heal_sec"])
        patrol.interval_sec = int(new_cfg["patrol_interval_sec"])
        notifier.apply_settings(new_cfg)

    apply_all_settings(cfg)
    get_motion_hub().rescue_staging_segments()
    storage.enforce_continuous_quota(
        days=cfg["full_replay_days"],
        max_gb=cfg["full_replay_max_gb"],
        min_free_gb=cfg["full_replay_min_free_gb"],
    )
    res_txt = "1080p 主码流" if rec_stream == "stream1" else "480p 副码流"
    arm_txt = "移动侦测已布防" if cfg["motion_armed"] else "移动侦测已撤防"
    storage.add_event("system", f"监控工作台已启动（{res_txt}录像 · {arm_txt}）")

    server = ThreadingHTTPServer(
        (args.bind, args.port),
        make_handler(hubs, get_motion_hub, apply_all_settings, ptz, storage, telemetry, sys_metrics, healer, patrol, notifier, digest_mgr),
    )

    def handle_sig(_signum, _frame) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, handle_sig)
    print(f"Viewer ready at http://{args.bind}:{args.port} (streams: {', '.join(stream_list)})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        digest_mgr.stop()
        notifier.stop()
        patrol.stop()
        healer.stop()
        telemetry.stop()
        sys_metrics.stop()
        for hub in hubs.values():
            hub.stop()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
