"""Bark (https://bark.day.app) telemetry push client using Python stdlib."""

from __future__ import annotations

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


class BarkNotifier:
    """Thread-safe asynchronous Bark push notifier with per-event toggles and cooldown."""

    def __init__(self, cfg: dict | None = None) -> None:
        self._lock = threading.Lock()
        self._last_motion_ts = 0.0
        self._cfg: dict = {}
        self._ssl_ctx = _build_ssl_context()
        if cfg:
            self.apply_settings(cfg)

    def apply_settings(self, cfg: dict) -> None:
        with self._lock:
            self._cfg = {
                "bark_enabled": bool(cfg.get("bark_enabled", False)),
                "bark_url": normalize_bark_url(str(cfg.get("bark_url", ""))),
                "bark_notify_motion": bool(cfg.get("bark_notify_motion", True)),
                "bark_notify_disconnect": bool(cfg.get("bark_notify_disconnect", True)),
                "bark_notify_reconnect": bool(cfg.get("bark_notify_reconnect", True)),
                "bark_cooldown_sec": max(10, min(3600, int(cfg.get("bark_cooldown_sec", 60)))),
                "bark_sound": str(cfg.get("bark_sound", "")).strip(),
                "bark_level": str(cfg.get("bark_level", "active")).strip() or "active",
                "bark_group": str(cfg.get("bark_group", "local-onvif-nvr")).strip(),
                "bark_icon": str(cfg.get("bark_icon", "")).strip(),
                "bark_jump_url": str(cfg.get("bark_jump_url", "")).strip(),
                "bark_is_archive": bool(cfg.get("bark_is_archive", True)),
            }

    def _build_payload(self, cfg: dict, title: str, body: str) -> dict:
        payload: dict[str, str] = {
            "title": title,
            "body": body,
            "isArchive": "1" if cfg.get("bark_is_archive", True) else "0",
        }
        if cfg.get("bark_sound"):
            payload["sound"] = cfg["bark_sound"]
        level = cfg.get("bark_level", "active")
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

    def notify(self, kind: str, title: str, body: str) -> None:
        """Send an asynchronous Bark notification if enabled and not throttled."""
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

        endpoint = cfg["bark_url"]
        payload = self._build_payload(cfg, title, body)

        def _worker() -> None:
            res = self._post_sync(endpoint, payload)
            if not res.get("ok"):
                print(f"[warn:bark] push failed ({kind}): {res.get('error')}", file=sys.stderr)

        threading.Thread(target=_worker, daemon=True).start()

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
            "Bark 遥测通知已连接成功，后续移动侦测与断线/重连状态将实时推送到此设备。",
        )
        return self._post_sync(endpoint, payload)
