"""Bark (https://bark.day.app) telemetry push client with periodic stats digest and long-disconnect alerts."""

from __future__ import annotations

import datetime
import json
import os
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


VALID_LEVELS = ("active", "timeSensitive", "passive", "critical")


def _build_ssl_context() -> ssl.SSLContext:
    """Build an SSLContext that works on macOS Python.framework builds lacking default CA links."""
    paths = ssl.get_default_verify_paths()
    if paths.cafile or paths.capath:
        return ssl.create_default_context()
    try:
        import certifi  # type: ignore

        return ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        pass
    for candidate in (
        "/etc/ssl/cert.pem",
        "/opt/homebrew/etc/ca-certificates/cert.pem",
        "/usr/local/etc/ca-certificates/cert.pem",
    ):
        if os.path.isfile(candidate):
            return ssl.create_default_context(cafile=candidate)
    return ssl.create_default_context()


def normalize_bark_url(raw_url: str) -> str:
    """Validate and normalize a Bark subscription URL."""
    url = (raw_url or "").strip()
    if not url:
        return ""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return ""
    path = parsed.path.rstrip("/")
    if not path:
        return ""
    return urllib.parse.urlunparse((parsed.scheme, parsed.netloc, path, "", "", ""))


def _fmt_duration(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}秒"
    mins, rem = divmod(sec, 60)
    if mins < 60:
        return f"{mins}分{rem}秒" if rem else f"{mins}分钟"
    hrs, mins = divmod(mins, 60)
    return f"{hrs}小时{mins}分" if mins else f"{hrs}小时"


def _empty_window_stats(now: float) -> dict:
    return {
        "window_start": now,
        "motions": 0,
        "peak_score": 0.0,
        "peak_ts": 0.0,
        "disconnects": 0,
        "reconnects": 0,
        "auto_heals": 0,
        "offline_sec": 0.0,
    }


class BarkNotifier:
    """Thread-safe asynchronous Bark push notifier with periodic stats aggregation and long-disconnect alerts."""

    def __init__(self, cfg: dict | None = None) -> None:
        self._lock = threading.Lock()
        self._last_motion_ts = 0.0
        self._cfg: dict = {}
        self._ssl_ctx = _build_ssl_context()
        self._stats = _empty_window_stats(time.time())
        self._disconnected_since: float | None = None
        self._disconnected_stream: str = ""
        self._offline_accounted_until: float | None = None
        self._long_disconnect_alerted = False
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        if cfg:
            self.apply_settings(cfg)

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._scheduler_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    def apply_settings(self, cfg: dict) -> None:
        with self._lock:
            self._cfg = {
                "bark_enabled": bool(cfg.get("bark_enabled", False)),
                "bark_url": normalize_bark_url(str(cfg.get("bark_url", ""))),
                "bark_notify_motion": bool(cfg.get("bark_notify_motion", True)),
                "bark_notify_disconnect": bool(cfg.get("bark_notify_disconnect", True)),
                "bark_notify_reconnect": bool(cfg.get("bark_notify_reconnect", True)),
                "bark_cooldown_sec": max(10, min(3600, int(cfg.get("bark_cooldown_sec", 60)))),
                "bark_digest_interval_min": max(0, min(1440, int(cfg.get("bark_digest_interval_min", 120)))),
                "bark_long_disconnect_sec": max(30, min(1800, int(cfg.get("bark_long_disconnect_sec", 120)))),
                "bark_digest_skip_empty": bool(cfg.get("bark_digest_skip_empty", True)),
                "bark_sound": str(cfg.get("bark_sound", "")).strip(),
                "bark_level": str(cfg.get("bark_level", "active")).strip() or "active",
                "bark_group": str(cfg.get("bark_group", "local-onvif-nvr")).strip(),
                "bark_icon": str(cfg.get("bark_icon", "")).strip(),
                "bark_jump_url": str(cfg.get("bark_jump_url", "")).strip(),
                "bark_is_archive": bool(cfg.get("bark_is_archive", True)),
            }

    def _build_payload(self, cfg: dict, title: str, body: str, level_override: str | None = None) -> dict:
        payload: dict[str, str] = {
            "title": title,
            "body": body,
            "isArchive": "1" if cfg.get("bark_is_archive", True) else "0",
        }
        if cfg.get("bark_sound"):
            payload["sound"] = cfg["bark_sound"]
        level = level_override or cfg.get("bark_level", "active")
        if level in VALID_LEVELS and level != "active":
            payload["level"] = level
        if cfg.get("bark_group"):
            payload["group"] = cfg["bark_group"]
        if cfg.get("bark_icon"):
            payload["icon"] = cfg["bark_icon"]
        if cfg.get("bark_jump_url"):
            payload["url"] = cfg["bark_jump_url"]
        return payload

    def _post_sync(self, endpoint: str, payload: dict, timeout: float = 6.0) -> dict:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            endpoint,
            data=data,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=self._ssl_ctx) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                status = resp.status
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"raw": raw}
            ok = 200 <= status < 300 and parsed.get("code", 200) == 200
            if not ok:
                return {"ok": False, "error": parsed.get("message") or f"HTTP {status}", "response": parsed}
            return {"ok": True, "response": parsed}
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")[:200]
            return {"ok": False, "error": f"HTTP {exc.code}: {err_body or exc.reason}"}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def _dispatch_async(self, cfg: dict, kind: str, title: str, body: str, level_override: str | None = None) -> None:
        endpoint = cfg.get("bark_url", "")
        if not cfg.get("bark_enabled") or not endpoint:
            return
        payload = self._build_payload(cfg, title, body, level_override=level_override)

        def _worker() -> None:
            res = self._post_sync(endpoint, payload)
            if not res.get("ok"):
                print(f"[warn:bark] push failed ({kind}): {res.get('error')}", file=sys.stderr)

        threading.Thread(target=_worker, daemon=True).start()

    def send_custom(self, title: str, body: str, kind: str = "custom", level_override: str | None = None) -> bool:
        """Send an asynchronous Bark notification unconditionally if Bark is enabled."""
        with self._lock:
            cfg = dict(self._cfg)
        if not cfg.get("bark_enabled") or not cfg.get("bark_url"):
            return False
        self._dispatch_async(cfg, kind, title, body, level_override=level_override)
        return True

    def record_motion(self, score: float) -> None:
        """Record a motion event; push immediately in realtime mode or aggregate in digest mode."""
        now = time.time()
        send_now = False
        cfg: dict = {}
        with self._lock:
            cfg = dict(self._cfg)
            self._stats["motions"] += 1
            if score >= self._stats["peak_score"]:
                self._stats["peak_score"] = round(float(score), 2)
                self._stats["peak_ts"] = now
            if (
                cfg.get("bark_enabled")
                and cfg.get("bark_url")
                and cfg.get("bark_notify_motion", True)
                and int(cfg.get("bark_digest_interval_min", 120)) == 0
            ):
                mono = time.monotonic()
                cooldown = int(cfg.get("bark_cooldown_sec", 60))
                if (mono - self._last_motion_ts) >= cooldown:
                    self._last_motion_ts = mono
                    send_now = True
        if send_now:
            self._dispatch_async(
                cfg,
                "motion",
                "侦测到画面移动",
                f"画面变化 {score:.1f}%，已自动开始录制告警短片。",
            )

    def record_disconnect(self, stream_name: str) -> None:
        """Record a stream disconnect; short blips are aggregated, long outages alert immediately."""
        now = time.time()
        send_now = False
        cfg: dict = {}
        with self._lock:
            cfg = dict(self._cfg)
            self._stats["disconnects"] += 1
            if self._disconnected_since is None:
                self._disconnected_since = now
                self._offline_accounted_until = now
                self._disconnected_stream = stream_name
                self._long_disconnect_alerted = False
            if (
                cfg.get("bark_enabled")
                and cfg.get("bark_url")
                and cfg.get("bark_notify_disconnect", True)
                and int(cfg.get("bark_digest_interval_min", 120)) == 0
            ):
                send_now = True
                self._long_disconnect_alerted = True
        if send_now:
            self._dispatch_async(
                cfg,
                "disconnect",
                "摄像头连接中断",
                f"主监控视频流 ({stream_name}) 已断开，正在尝试自动重连...",
            )

    def record_reconnect(self, stream_name: str) -> None:
        """Record a stream reconnect; push only in realtime mode or after a long-disconnect alert."""
        now = time.time()
        send_now = False
        downtime = 1.0
        cfg: dict = {}
        with self._lock:
            cfg = dict(self._cfg)
            self._stats["reconnects"] += 1
            was_long_alerted = self._long_disconnect_alerted
            if self._disconnected_since is not None:
                downtime = max(1.0, now - self._disconnected_since)
                ref = self._offline_accounted_until or self._disconnected_since
                self._stats["offline_sec"] += max(0.0, now - ref)
            self._disconnected_since = None
            self._offline_accounted_until = None
            self._disconnected_stream = ""
            self._long_disconnect_alerted = False

            immediate = int(cfg.get("bark_digest_interval_min", 120)) == 0
            if (
                cfg.get("bark_enabled")
                and cfg.get("bark_url")
                and cfg.get("bark_notify_reconnect", True)
                and (immediate or was_long_alerted)
            ):
                send_now = True
        if send_now:
            self._dispatch_async(
                cfg,
                "reconnect",
                "摄像头已重连恢复",
                f"视频流 ({stream_name}) 已恢复正常（中断约 {_fmt_duration(downtime)}）。",
            )

    def record_auto_heal(self, reason: str, result: str = "") -> None:
        """Record a Wi-Fi soft-kick auto-heal event."""
        send_now = False
        cfg: dict = {}
        with self._lock:
            cfg = dict(self._cfg)
            self._stats["auto_heals"] += 1
            if (
                cfg.get("bark_enabled")
                and cfg.get("bark_url")
                and cfg.get("bark_notify_disconnect", True)
                and int(cfg.get("bark_digest_interval_min", 120)) == 0
            ):
                send_now = True
        if send_now:
            self._dispatch_async(
                cfg,
                "auto_heal",
                "已触发无线软重连",
                f"{reason}，已自动踢线重连摄像头 ({result})。",
            )

    def notify(self, kind: str, title: str, body: str) -> None:
        """Legacy direct notification API kept for compatibility."""
        with self._lock:
            cfg = dict(self._cfg)
            if not cfg.get("bark_enabled") or not cfg.get("bark_url"):
                return
            if kind == "motion":
                if not cfg.get("bark_notify_motion", True):
                    return
                now = time.monotonic()
                cooldown = int(cfg.get("bark_cooldown_sec", 60))
                if (now - self._last_motion_ts) < cooldown:
                    return
                self._last_motion_ts = now
            elif kind == "disconnect":
                if not cfg.get("bark_notify_disconnect", True):
                    return
            elif kind == "reconnect":
                if not cfg.get("bark_notify_reconnect", True):
                    return
        self._dispatch_async(cfg, kind, title, body)

    def _scheduler_loop(self) -> None:
        while not self._stop.is_set():
            self._stop.wait(5.0)
            if self._stop.is_set():
                break
            try:
                self._tick()
            except Exception as exc:
                print(f"[warn:bark] scheduler tick error: {exc}", file=sys.stderr)

    def _tick(self) -> None:
        now = time.time()
        long_alert_payload: tuple[dict, str, str, str | None] | None = None
        digest_payload: tuple[dict, str, str] | None = None

        with self._lock:
            cfg = dict(self._cfg)
            interval_min = int(cfg.get("bark_digest_interval_min", 120))
            long_sec = int(cfg.get("bark_long_disconnect_sec", 120))

            # 1. Check long-disconnect escalation
            if (
                self._disconnected_since is not None
                and not self._long_disconnect_alerted
                and (now - self._disconnected_since) >= long_sec
            ):
                self._long_disconnect_alerted = True
                if (
                    cfg.get("bark_enabled")
                    and cfg.get("bark_url")
                    and cfg.get("bark_notify_disconnect", True)
                ):
                    elapsed = now - self._disconnected_since
                    lvl = cfg.get("bark_level", "active")
                    escalate_lvl = lvl if lvl == "critical" else "timeSensitive"
                    long_alert_payload = (
                        cfg,
                        "⚠️ 摄像头长时间断线告警",
                        f"主监控视频流 ({self._disconnected_stream or 'stream'}) 已持续断线 {_fmt_duration(elapsed)}，尚未恢复，请检查网络或电源。",
                        escalate_lvl,
                    )

            # 2. Check periodic digest flush
            if interval_min > 0 and (now - self._stats["window_start"]) >= interval_min * 60:
                digest_payload = self._pop_digest_locked(cfg, now, force=False)

        if long_alert_payload:
            cfg_a, title_a, body_a, lvl_a = long_alert_payload
            self._dispatch_async(cfg_a, "long_disconnect", title_a, body_a, level_override=lvl_a)
        if digest_payload:
            cfg_d, title_d, body_d = digest_payload
            self._dispatch_async(cfg_d, "periodic_digest", title_d, body_d)

    def _pop_digest_locked(self, cfg: dict, now: float, force: bool = False) -> tuple[dict, str, str] | None:
        stats = dict(self._stats)
        currently_down = self._disconnected_since is not None
        if currently_down and self._offline_accounted_until is not None:
            stats["offline_sec"] += max(0.0, now - self._offline_accounted_until)
            self._offline_accounted_until = now
        self._stats = _empty_window_stats(now)

        if not cfg.get("bark_enabled") or not cfg.get("bark_url"):
            return None

        inc_motion = bool(cfg.get("bark_notify_motion", True))
        inc_net = bool(cfg.get("bark_notify_disconnect", True))
        motions = stats["motions"] if inc_motion else 0
        disconnects = stats["disconnects"] if inc_net else 0
        reconnects = stats["reconnects"] if inc_net else 0
        auto_heals = stats["auto_heals"] if inc_net else 0
        offline_sec = stats["offline_sec"] if inc_net else 0.0

        has_activity = (motions > 0) or (disconnects > 0) or (auto_heals > 0) or currently_down
        if not force and cfg.get("bark_digest_skip_empty", True) and not has_activity:
            return None

        win_start = stats["window_start"]
        span_sec = max(1.0, now - win_start)
        uptime_pct = max(0.0, min(100.0, (1.0 - (stats["offline_sec"] / span_sec)) * 100.0))

        t_start = datetime.datetime.fromtimestamp(win_start).strftime("%H:%M")
        t_end = datetime.datetime.fromtimestamp(now).strftime("%H:%M")
        title = f"NVR 周期简报 ({t_start}–{t_end})"

        lines: list[str] = []
        if inc_motion:
            if motions > 0:
                peak_t = (
                    datetime.datetime.fromtimestamp(stats["peak_ts"]).strftime("%H:%M")
                    if stats["peak_ts"] > 0
                    else ""
                )
                peak_hint = f"（峰值 {stats['peak_score']:.1f}%" + (f" @ {peak_t}" if peak_t else "") + "）"
                lines.append(f"• 画面移动：{motions} 次{peak_hint}")
            else:
                lines.append("• 画面移动：0 次")
        if inc_net:
            if disconnects > 0 or auto_heals > 0 or currently_down:
                heal_part = f" / 软自愈 {auto_heals} 次" if auto_heals > 0 else ""
                lines.append(
                    f"• 网络波动：断线 {disconnects} 次 / 重连 {reconnects} 次{heal_part}，累计离线 {_fmt_duration(offline_sec)}"
                )
            else:
                lines.append("• 网络状态：全程稳定，无断线")
        status_note = "（当前仍断线）" if currently_down else ""
        lines.append(f"• 周期在线率：{uptime_pct:.1f}%{status_note}")

        return (cfg, title, "\n".join(lines))

    def flush_digest_now(self) -> dict:
        """Manually flush and push current periodic stats window immediately."""
        now = time.time()
        with self._lock:
            cfg = dict(self._cfg)
            if not cfg.get("bark_enabled") or not cfg.get("bark_url"):
                return {"ok": False, "error": "请先启用 Bark 并填写有效的订阅链接"}
            payload_tuple = self._pop_digest_locked(cfg, now, force=True)
        if not payload_tuple:
            return {"ok": False, "error": "暂无可推送的统计数据"}
        cfg_d, title_d, body_d = payload_tuple
        payload = self._build_payload(cfg_d, title_d, body_d)
        return self._post_sync(cfg_d["bark_url"], payload)

    def stats_snapshot(self) -> dict:
        """Return current aggregation window stats for telemetry/UI display."""
        now = time.time()
        with self._lock:
            offline = self._stats["offline_sec"]
            if self._disconnected_since is not None and self._offline_accounted_until is not None:
                offline += max(0.0, now - self._offline_accounted_until)
            return {
                "window_start": self._stats["window_start"],
                "elapsed_sec": round(max(0.0, now - self._stats["window_start"]), 1),
                "interval_min": int(self._cfg.get("bark_digest_interval_min", 120)),
                "motions": self._stats["motions"],
                "peak_score": self._stats["peak_score"],
                "disconnects": self._stats["disconnects"],
                "reconnects": self._stats["reconnects"],
                "auto_heals": self._stats["auto_heals"],
                "offline_sec": round(offline, 1),
                "currently_disconnected": self._disconnected_since is not None,
            }

    def send_test(self, override_cfg: dict | None = None) -> dict:
        """Send a synchronous test Bark push using current or overridden settings."""
        with self._lock:
            cfg = dict(self._cfg)
        if override_cfg:
            if "bark_url" in override_cfg:
                cfg["bark_url"] = normalize_bark_url(str(override_cfg["bark_url"]))
            for key in ("bark_sound", "bark_level", "bark_group", "bark_icon", "bark_jump_url"):
                if key in override_cfg:
                    cfg[key] = str(override_cfg[key]).strip()
            if "bark_is_archive" in override_cfg:
                cfg["bark_is_archive"] = bool(override_cfg["bark_is_archive"])

        endpoint = cfg.get("bark_url", "")
        if not endpoint:
            return {"ok": False, "error": "请先填写有效的 Bark 订阅链接 (如 https://api.day.app/你的Key)"}

        payload = self._build_payload(
            cfg,
            "LOCAL ONVIF NVR 测试推送",
            "Bark 遥测通知已连接成功，周期简报、长断线告警及每日动态摘要将推送到此设备。",
        )
        return self._post_sync(endpoint, payload)
