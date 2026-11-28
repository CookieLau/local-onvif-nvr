"""ONVIF PTZ controller with WS-Security authentication and auto-patrol."""

import base64
import datetime
import hashlib
import os
import re
import threading
import time
import urllib.request
from typing import Callable


def clamp(value: float, low: float = -1.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


class OnvifPtzClient:
    """Thread-safe ONVIF PTZ client for TP-Link IP cameras."""

    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        profile: str = "profile_1",
        on_move: Callable[[str, float, float], None] | None = None,
    ) -> None:
        self.url = f"http://{host}:{port}/onvif/ptz_service"
        self.user = user
        self.password = password
        self.profile = profile
        self._on_move = on_move
        self._lock = threading.Lock()
        self.initial_pos = {"x": -0.250641, "y": 0.678392}
        try:
            pos = self.get_status()
            self.initial_pos = {"x": pos["x"], "y": pos["y"]}
        except Exception:
            pass

    def _wsse_header(self) -> str:
        nonce = os.urandom(16)
        created = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        digest = base64.b64encode(
            hashlib.sha1(nonce + created.encode("utf-8") + self.password.encode("utf-8")).digest()
        ).decode("ascii")
        nonce_b64 = base64.b64encode(nonce).decode("ascii")
        return (
            '<s:Header><wsse:Security s:mustUnderstand="1" '
            'xmlns:wsse="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd" '
            'xmlns:wsu="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">'
            f"<wsse:UsernameToken><wsse:Username>{self.user}</wsse:Username>"
            '<wsse:Password Type="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest">'
            f"{digest}</wsse:Password>"
            '<wsse:Nonce EncodingType="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary">'
            f"{nonce_b64}</wsse:Nonce><wsu:Created>{created}</wsu:Created>"
            "</wsse:UsernameToken></wsse:Security></s:Header>"
        )

    def _call(self, body: str) -> str:
        xml = (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" '
            'xmlns:tptz="http://www.onvif.org/ver20/ptz/wsdl" '
            'xmlns:tt="http://www.onvif.org/ver10/schema">'
            f"{self._wsse_header()}<s:Body>{body}</s:Body></s:Envelope>"
        ).encode("utf-8")
        req = urllib.request.Request(
            self.url,
            data=xml,
            headers={"Content-Type": "application/soap+xml; charset=utf-8"},
        )
        with urllib.request.urlopen(req, timeout=5) as res:
            return res.read().decode("utf-8", "ignore")

    def get_status(self) -> dict:
        resp = self._call(
            f"<tptz:GetStatus><tptz:ProfileToken>{self.profile}</tptz:ProfileToken></tptz:GetStatus>"
        )
        m = re.search(r'x="([^"]+)"\s+y="([^"]+)"', resp)
        if not m:
            raise RuntimeError("Unable to parse PTZ status")
        return {"x": float(m.group(1)), "y": float(m.group(2))}

    def get_presets(self) -> list[dict]:
        resp = self._call(
            f"<tptz:GetPresets><tptz:ProfileToken>{self.profile}</tptz:ProfileToken></tptz:GetPresets>"
        )
        presets = []
        for token, name, x, y in re.findall(
            r'<tptz:Preset token="([^"]+)"><tt:Name>([^<]*)</tt:Name>'
            r'<tt:PTZPosition><tt:PanTilt x="([^"]+)" y="([^"]+)"',
            resp,
        ):
            clean_name = name.strip()
            if not clean_name.startswith("preset_") or token in ("1", "2", "3"):
                presets.append({"token": token, "name": clean_name, "x": float(x), "y": float(y)})
        return presets

    def _notify(self, reason: str, pos: dict) -> dict:
        if self._on_move:
            self._on_move(reason, pos["x"], pos["y"])
        return pos

    def goto_position(self, x: float, y: float, label: str | None = None) -> dict:
        with self._lock:
            tx = clamp(float(x))
            ty = clamp(float(y))
            self._call(
                f"<tptz:AbsoluteMove><tptz:ProfileToken>{self.profile}</tptz:ProfileToken>"
                f'<tptz:Position><tt:PanTilt x="{tx:.6f}" y="{ty:.6f}"/></tptz:Position>'
                "</tptz:AbsoluteMove>"
            )
            time.sleep(0.35)
            pos = self.get_status()
        desc = label or f"云台定位至 ({pos['x']:.3f}, {pos['y']:.3f})"
        return self._notify(desc, pos)

    def step_move(self, pan: int, tilt: int, step: float) -> dict:
        # Verified on TL-IPC44AW-COLOR: Left is +x, Right is -x; Up is -y, Down is +y.
        with self._lock:
            cur = self.get_status()
            tx = clamp(cur["x"] - pan * step)
            ty = clamp(cur["y"] - tilt * step)
            self._call(
                f"<tptz:AbsoluteMove><tptz:ProfileToken>{self.profile}</tptz:ProfileToken>"
                f'<tptz:Position><tt:PanTilt x="{tx:.6f}" y="{ty:.6f}"/></tptz:Position>'
                "</tptz:AbsoluteMove>"
            )
            time.sleep(0.35)
            pos = self.get_status()

        parts = []
        if pan < 0:
            parts.append("向左")
        elif pan > 0:
            parts.append("向右")
        if tilt > 0:
            parts.append("向上")
        elif tilt < 0:
            parts.append("向下")
        direction = "".join(parts) or "微调"
        return self._notify(f"云台{direction}转动 ({pos['x']:.3f}, {pos['y']:.3f})", pos)

    def goto_preset(self, token: str, name: str | None = None) -> dict:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", token):
            raise ValueError("Invalid preset token")
        with self._lock:
            self._call(
                f"<tptz:GotoPreset><tptz:ProfileToken>{self.profile}</tptz:ProfileToken>"
                f"<tptz:PresetToken>{token}</tptz:PresetToken></tptz:GotoPreset>"
            )
            time.sleep(0.5)
            pos = self.get_status()
        label = name or f"预置位 {token}"
        return self._notify(f"云台转到「{label}」 ({pos['x']:.3f}, {pos['y']:.3f})", pos)

    def stop(self) -> dict:
        with self._lock:
            self._call(
                f"<tptz:Stop><tptz:ProfileToken>{self.profile}</tptz:ProfileToken>"
                "<tptz:PanTilt>true</tptz:PanTilt><tptz:Zoom>false</tptz:Zoom></tptz:Stop>"
            )
            pos = self.get_status()
        return self._notify(f"云台急停 ({pos['x']:.3f}, {pos['y']:.3f})", pos)
