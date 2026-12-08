"""SQLite persistence for monitor event logs, saved PTZ bookmarks, and rotating media storage."""

import datetime
import json
import shutil
import sqlite3
import threading
import time
from pathlib import Path


DEFAULT_MAX_STORAGE_MB = 500

FULL_REPLAY_PRESETS: dict[str, dict] = {
    "economy": {"fps": 6, "bitrate_kbps": 450, "label": "省流 1080p (450kbps · 6fps)"},
    "balanced": {"fps": 10, "bitrate_kbps": 700, "label": "均衡 1080p (700kbps · 10fps)"},
    "hq": {"fps": 15, "bitrate_kbps": 950, "label": "高清 1080p (950kbps · 15fps)"},
}

DEFAULT_SETTINGS: dict = {
    "recording_stream": "stream1",
    "default_view": "stream1",
    "motion_armed": True,
    "sensitivity": 65,
    "ptz_cooldown_sec": 2.8,
    "preroll_sec": 3,
    "postroll_sec": 4.5,
    "max_clip_sec": 45,
    "record_crf": 26,
    "record_maxrate_kbps": 950,
    "max_storage_mb": DEFAULT_MAX_STORAGE_MB,
    "auto_heal": True,
    "auto_heal_sec": 45,
    "patrol_interval_sec": 10,
    "ui_poll_ms": 1500,
    "full_replay_enabled": True,
    "full_replay_days": 3,
    "full_replay_preset": "economy",
    "full_replay_max_gb": 16,
    "full_replay_min_free_gb": 8,
    "bark_enabled": False,
    "bark_url": "",
    "bark_notify_motion": True,
    "bark_notify_disconnect": True,
    "bark_notify_reconnect": True,
    "bark_cooldown_sec": 60,
    "bark_digest_interval_min": 120,
    "bark_long_disconnect_sec": 120,
    "bark_digest_skip_empty": True,
    "bark_sound": "",
    "bark_level": "active",
    "bark_group": "local-onvif-nvr",
    "bark_icon": "",
    "bark_jump_url": "",
    "bark_is_archive": True,
    "daily_digest_enabled": True,
    "daily_digest_hour": 8,
    "daily_digest_max_sec": 90,
    "daily_digest_keep_days": 14,
    "daily_digest_notify_bark": True,
}


def _sanitize_settings(raw: dict) -> dict:
    cfg = dict(DEFAULT_SETTINGS)
    if raw.get("recording_stream") in ("stream1", "stream2"):
        cfg["recording_stream"] = raw["recording_stream"]
    if raw.get("default_view") in ("stream1", "stream2", "dual"):
        cfg["default_view"] = raw["default_view"]
    if "motion_armed" in raw:
        cfg["motion_armed"] = bool(raw["motion_armed"])
    if "sensitivity" in raw:
        cfg["sensitivity"] = max(15, min(95, int(raw["sensitivity"])))
    if "ptz_cooldown_sec" in raw:
        cfg["ptz_cooldown_sec"] = max(1.0, min(10.0, round(float(raw["ptz_cooldown_sec"]), 1)))
    if "preroll_sec" in raw:
        cfg["preroll_sec"] = max(1, min(8, int(raw["preroll_sec"])))
    if "postroll_sec" in raw:
        cfg["postroll_sec"] = max(2.0, min(15.0, round(float(raw["postroll_sec"]), 1)))
    if "max_clip_sec" in raw:
        cfg["max_clip_sec"] = max(15, min(120, int(raw["max_clip_sec"])))
    if "record_crf" in raw:
        cfg["record_crf"] = max(20, min(32, int(raw["record_crf"])))
    if "record_maxrate_kbps" in raw:
        cfg["record_maxrate_kbps"] = max(300, min(2500, int(raw["record_maxrate_kbps"])))
    if "max_storage_mb" in raw:
        cfg["max_storage_mb"] = max(50, min(20480, int(raw["max_storage_mb"])))
    if "auto_heal" in raw:
        cfg["auto_heal"] = bool(raw["auto_heal"])
    if "auto_heal_sec" in raw:
        cfg["auto_heal_sec"] = max(20, min(180, int(raw["auto_heal_sec"])))
    if "patrol_interval_sec" in raw:
        cfg["patrol_interval_sec"] = max(5, min(60, int(raw["patrol_interval_sec"])))
    if "ui_poll_ms" in raw:
        cfg["ui_poll_ms"] = max(800, min(5000, int(raw["ui_poll_ms"])))
    if "full_replay_enabled" in raw:
        cfg["full_replay_enabled"] = bool(raw["full_replay_enabled"])
    if "full_replay_days" in raw:
        try:
            d = int(raw["full_replay_days"])
        except (TypeError, ValueError):
            d = 3
        cfg["full_replay_days"] = d if d in (1, 3, 5) else min((1, 3, 5), key=lambda x: abs(x - d))
    if raw.get("full_replay_preset") in FULL_REPLAY_PRESETS:
        cfg["full_replay_preset"] = raw["full_replay_preset"]
    if "full_replay_max_gb" in raw:
        cfg["full_replay_max_gb"] = max(2, min(200, int(raw["full_replay_max_gb"])))
    if "full_replay_min_free_gb" in raw:
        cfg["full_replay_min_free_gb"] = max(2, min(50, int(raw["full_replay_min_free_gb"])))
    if "bark_enabled" in raw:
        cfg["bark_enabled"] = bool(raw["bark_enabled"])
    if "bark_url" in raw:
        cfg["bark_url"] = str(raw["bark_url"] or "").strip()[:512]
    if "bark_notify_motion" in raw:
        cfg["bark_notify_motion"] = bool(raw["bark_notify_motion"])
    if "bark_notify_disconnect" in raw:
        cfg["bark_notify_disconnect"] = bool(raw["bark_notify_disconnect"])
    if "bark_notify_reconnect" in raw:
        cfg["bark_notify_reconnect"] = bool(raw["bark_notify_reconnect"])
    if "bark_cooldown_sec" in raw:
        cfg["bark_cooldown_sec"] = max(10, min(3600, int(raw["bark_cooldown_sec"])))
    if "bark_digest_interval_min" in raw:
        try:
            iv = int(raw["bark_digest_interval_min"])
        except (TypeError, ValueError):
            iv = 120
        allowed_iv = (0, 30, 60, 120, 240, 360)
        cfg["bark_digest_interval_min"] = iv if iv in allowed_iv else min(allowed_iv, key=lambda x: abs(x - iv))
    if "bark_long_disconnect_sec" in raw:
        cfg["bark_long_disconnect_sec"] = max(30, min(1800, int(raw["bark_long_disconnect_sec"])))
    if "bark_digest_skip_empty" in raw:
        cfg["bark_digest_skip_empty"] = bool(raw["bark_digest_skip_empty"])
    if "bark_sound" in raw:
        cfg["bark_sound"] = str(raw["bark_sound"] or "").strip()[:64]
    if raw.get("bark_level") in ("active", "timeSensitive", "passive", "critical"):
        cfg["bark_level"] = raw["bark_level"]
    if "bark_group" in raw:
        cfg["bark_group"] = str(raw["bark_group"] or "").strip()[:64]
    if "bark_icon" in raw:
        cfg["bark_icon"] = str(raw["bark_icon"] or "").strip()[:512]
    if "bark_jump_url" in raw:
        cfg["bark_jump_url"] = str(raw["bark_jump_url"] or "").strip()[:512]
    if "bark_is_archive" in raw:
        cfg["bark_is_archive"] = bool(raw["bark_is_archive"])
    if "daily_digest_enabled" in raw:
        cfg["daily_digest_enabled"] = bool(raw["daily_digest_enabled"])
    if "daily_digest_hour" in raw:
        cfg["daily_digest_hour"] = max(0, min(23, int(raw["daily_digest_hour"])))
    if "daily_digest_max_sec" in raw:
        cfg["daily_digest_max_sec"] = max(30, min(300, int(raw["daily_digest_max_sec"])))
    if "daily_digest_keep_days" in raw:
        cfg["daily_digest_keep_days"] = max(3, min(60, int(raw["daily_digest_keep_days"])))
    if "daily_digest_notify_bark" in raw:
        cfg["daily_digest_notify_bark"] = bool(raw["daily_digest_notify_bark"])
    return cfg


class MonitorStorage:
    """Thread-safe SQLite store for system logs, recordings, snapshots, and PTZ bookmarks."""

    def __init__(self, base_dir: str, max_storage_mb: int | None = None) -> None:
        self.base_dir = Path(base_dir)
        self.data_dir = self.base_dir / "data"
        self.recordings_dir = self.data_dir / "recordings"
        self.snapshots_dir = self.data_dir / "snapshots"
        self.continuous_dir = self.data_dir / "continuous"
        self.continuous_staging_dir = self.continuous_dir / ".staging"
        self.exports_dir = self.data_dir / "exports"
        self.digests_dir = self.data_dir / "digests"
        self.recordings_dir.mkdir(parents=True, exist_ok=True)
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        self.continuous_staging_dir.mkdir(parents=True, exist_ok=True)
        self.exports_dir.mkdir(parents=True, exist_ok=True)
        self.digests_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "monitor.db"
        self._lock = threading.Lock()
        self._init_db()
        if max_storage_mb is not None:
            self.set_max_storage_mb(max_storage_mb)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS events (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        ts REAL NOT NULL,
                        category TEXT NOT NULL,
                        message TEXT NOT NULL,
                        media_type TEXT,
                        media_file TEXT,
                        thumb_file TEXT,
                        duration_sec REAL,
                        meta_json TEXT
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts DESC)"
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS bookmarks (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        name TEXT NOT NULL,
                        x REAL NOT NULL,
                        y REAL NOT NULL,
                        created_at REAL NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS settings (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)",
                    ("max_storage_mb", str(DEFAULT_MAX_STORAGE_MB)),
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS continuous_segments (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        date_str TEXT NOT NULL,
                        file_name TEXT NOT NULL UNIQUE,
                        start_ts REAL NOT NULL,
                        end_ts REAL NOT NULL,
                        duration_sec REAL NOT NULL,
                        size_bytes INTEGER NOT NULL,
                        fps INTEGER NOT NULL,
                        bitrate_kbps INTEGER NOT NULL,
                        peak_motion REAL NOT NULL DEFAULT 0.0,
                        active_sec INTEGER NOT NULL DEFAULT 0,
                        scores_json TEXT NOT NULL DEFAULT '[]'
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_cont_time ON continuous_segments(date_str, start_ts ASC)"
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS daily_digests (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        digest_key TEXT NOT NULL UNIQUE,
                        label TEXT NOT NULL,
                        start_ts REAL NOT NULL,
                        end_ts REAL NOT NULL,
                        created_at REAL NOT NULL,
                        file_name TEXT,
                        thumb_name TEXT,
                        clip_count INTEGER NOT NULL DEFAULT 0,
                        source_duration_sec REAL NOT NULL DEFAULT 0.0,
                        output_duration_sec REAL NOT NULL DEFAULT 0.0,
                        speed_factor REAL NOT NULL DEFAULT 1.0,
                        size_bytes INTEGER NOT NULL DEFAULT 0,
                        peak_score REAL NOT NULL DEFAULT 0.0,
                        hourly_counts_json TEXT NOT NULL DEFAULT '[]',
                        status TEXT NOT NULL DEFAULT 'ready'
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_digests_end ON daily_digests(end_ts DESC)"
                )
                conn.commit()

    def get_max_storage_mb(self) -> int:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT value FROM settings WHERE key = 'max_storage_mb'"
                ).fetchone()
        try:
            return max(50, int(row["value"])) if row else DEFAULT_MAX_STORAGE_MB
        except (TypeError, ValueError):
            return DEFAULT_MAX_STORAGE_MB

    def set_max_storage_mb(self, mb: int) -> int:
        val = max(50, min(20480, int(mb)))
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO settings (key, value) VALUES ('max_storage_mb', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (str(val),),
                )
                conn.commit()
        return val

    def get_settings(self) -> dict:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT value FROM settings WHERE key = 'dashboard_settings'"
                ).fetchone()
        merged = {}
        if row:
            try:
                merged = json.loads(row["value"])
            except Exception:
                merged = {}
        merged.setdefault("max_storage_mb", self.get_max_storage_mb())
        return _sanitize_settings(merged)

    def update_settings(self, patch: dict) -> dict:
        current = self.get_settings()
        current.update(patch or {})
        clean = _sanitize_settings(current)
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO settings (key, value) VALUES ('dashboard_settings', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (json.dumps(clean, ensure_ascii=False),),
                )
                conn.execute(
                    "INSERT INTO settings (key, value) VALUES ('max_storage_mb', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (str(clean["max_storage_mb"]),),
                )
                conn.commit()
        return clean

    def add_event(
        self,
        category: str,
        message: str,
        media_type: str | None = None,
        media_file: str | None = None,
        thumb_file: str | None = None,
        duration_sec: float | None = None,
        meta: dict | None = None,
        ts: float | None = None,
    ) -> int:
        now = ts if ts is not None else time.time()
        meta_json = json.dumps(meta, ensure_ascii=False) if meta else None
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute(
                    """
                    INSERT INTO events (ts, category, message, media_type, media_file, thumb_file, duration_sec, meta_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (now, category, message, media_type, media_file, thumb_file, duration_sec, meta_json),
                )
                conn.commit()
                return int(cur.lastrowid)

    def list_events(self, category: str | None = None, limit: int = 120) -> list[dict]:
        with self._lock:
            with self._connect() as conn:
                if category and category != "all":
                    rows = conn.execute(
                        "SELECT * FROM events WHERE category = ? ORDER BY ts DESC, id DESC LIMIT ?",
                        (category, limit),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT * FROM events ORDER BY ts DESC, id DESC LIMIT ?",
                        (limit,),
                    ).fetchall()
        result = []
        for r in rows:
            item = dict(r)
            item["meta"] = json.loads(item.pop("meta_json") or "{}")
            if item["media_file"] and item["media_type"] == "video":
                item["media_exists"] = (self.recordings_dir / item["media_file"]).is_file()
            elif item["media_file"] and item["media_type"] == "image":
                item["media_exists"] = (self.snapshots_dir / item["media_file"]).is_file()
            else:
                item["media_exists"] = False
            item["thumb_exists"] = bool(
                item["thumb_file"] and (self.recordings_dir / item["thumb_file"]).is_file()
            )
            result.append(item)
        return result

    def delete_event_media(self, event_id: int) -> bool:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT media_type, media_file, thumb_file FROM events WHERE id = ?",
                    (event_id,),
                ).fetchone()
                if not row:
                    return False
                if row["media_file"]:
                    folder = self.recordings_dir if row["media_type"] == "video" else self.snapshots_dir
                    p = folder / row["media_file"]
                    if p.is_file():
                        p.unlink(missing_ok=True)
                if row["thumb_file"]:
                    tp = self.recordings_dir / row["thumb_file"]
                    if tp.is_file():
                        tp.unlink(missing_ok=True)
                conn.execute("DELETE FROM events WHERE id = ?", (event_id,))
                conn.commit()
                return True

    def enforce_storage_quota(self) -> list[str]:
        """Evict oldest recordings/snapshots (FIFO) until total disk usage <= max_storage_mb."""
        max_bytes = self.get_max_storage_mb() * 1024 * 1024
        entries: list[tuple[float, str, Path]] = []
        total_bytes = 0

        for p in self.recordings_dir.glob("*.mp4"):
            st = p.stat()
            total_bytes += st.st_size
            entries.append((st.st_mtime, "video", p))
        for p in self.recordings_dir.glob("*.jpg"):
            total_bytes += p.stat().st_size
        for p in self.snapshots_dir.glob("*.jpg"):
            st = p.stat()
            total_bytes += st.st_size
            entries.append((st.st_mtime, "image", p))

        if total_bytes <= max_bytes:
            return []

        entries.sort(key=lambda item: item[0])
        removed: list[str] = []

        for _mtime, kind, path in entries:
            if total_bytes <= max_bytes:
                break
            try:
                sz = path.stat().st_size
                path.unlink(missing_ok=True)
                total_bytes -= sz
                removed.append(path.name)
                if kind == "video":
                    thumb = path.with_suffix(".jpg")
                    if thumb.is_file():
                        tsz = thumb.stat().st_size
                        thumb.unlink(missing_ok=True)
                        total_bytes -= tsz
            except OSError:
                continue

        if removed:
            with self._lock:
                with self._connect() as conn:
                    for fname in removed:
                        conn.execute(
                            "UPDATE events SET media_file = NULL, thumb_file = NULL, "
                            "message = message || ' [已轮替清理]' "
                            "WHERE media_file = ?",
                            (fname,),
                        )
                    conn.commit()
        return removed

    def list_bookmarks(self) -> list[dict]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT id, name, x, y, created_at FROM bookmarks ORDER BY id ASC"
                ).fetchall()
        return [dict(r) for r in rows]

    def add_bookmark(self, name: str, x: float, y: float) -> dict:
        now = time.time()
        clean_name = name.strip()[:32] or "未命名视角"
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute(
                    "INSERT INTO bookmarks (name, x, y, created_at) VALUES (?, ?, ?, ?)",
                    (clean_name, float(x), float(y), now),
                )
                conn.commit()
                return {
                    "id": int(cur.lastrowid),
                    "name": clean_name,
                    "x": float(x),
                    "y": float(y),
                    "created_at": now,
                }

    def delete_bookmark(self, bookmark_id: int) -> bool:
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute("DELETE FROM bookmarks WHERE id = ?", (bookmark_id,))
                conn.commit()
                return cur.rowcount > 0

    def storage_stats(self) -> dict:
        rec_bytes = 0
        rec_count = 0
        for p in self.recordings_dir.glob("*.mp4"):
            rec_count += 1
            rec_bytes += p.stat().st_size
        for p in self.recordings_dir.glob("*.jpg"):
            rec_bytes += p.stat().st_size
        snap_bytes = 0
        snap_count = 0
        for p in self.snapshots_dir.glob("*.jpg"):
            snap_count += 1
            snap_bytes += p.stat().st_size
        total_mb = round((rec_bytes + snap_bytes) / (1024 * 1024), 2)
        max_mb = self.get_max_storage_mb()
        return {
            "recording_count": rec_count,
            "recording_mb": round(rec_bytes / (1024 * 1024), 2),
            "snapshot_count": snap_count,
            "total_mb": total_mb,
            "max_storage_mb": max_mb,
            "usage_pct": min(100.0, round((total_mb / max_mb) * 100.0, 1)),
        }

    # --- Full Replay Continuous Segments & FIFO Eviction ---

    def add_continuous_segment(
        self,
        date_str: str,
        file_name: str,
        start_ts: float,
        end_ts: float,
        duration_sec: float,
        size_bytes: int,
        fps: int,
        bitrate_kbps: int,
        scores: list[float],
        motion_threshold: float = 3.2,
    ) -> int:
        peak = round(max(scores), 2) if scores else 0.0
        active_sec = sum(1 for s in scores if s >= motion_threshold)
        scores_json = json.dumps(scores, separators=(",", ":"))
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute(
                    """
                    INSERT INTO continuous_segments (
                        date_str, file_name, start_ts, end_ts, duration_sec,
                        size_bytes, fps, bitrate_kbps, peak_motion, active_sec, scores_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(file_name) DO UPDATE SET
                        end_ts = excluded.end_ts,
                        duration_sec = excluded.duration_sec,
                        size_bytes = excluded.size_bytes,
                        peak_motion = excluded.peak_motion,
                        active_sec = excluded.active_sec,
                        scores_json = excluded.scores_json
                    """,
                    (
                        date_str,
                        file_name,
                        float(start_ts),
                        float(end_ts),
                        round(float(duration_sec), 2),
                        int(size_bytes),
                        int(fps),
                        int(bitrate_kbps),
                        peak,
                        int(active_sec),
                        scores_json,
                    ),
                )
                conn.commit()
                return int(cur.lastrowid)

    def resolve_continuous_file(self, date_str: str, file_name: str) -> Path | None:
        if len(date_str) != 10 or "/" in date_str or "\\" in date_str or ".." in date_str:
            return None
        safe_name = Path(file_name).name
        if not safe_name.endswith(".mp4"):
            return None
        day_dir = (self.continuous_dir / date_str).resolve()
        target = (day_dir / safe_name).resolve()
        if target.parent != day_dir or target.parent.parent != self.continuous_dir.resolve():
            return None
        return target if target.is_file() else None

    def list_continuous_days(self) -> list[dict]:
        cfg = self.get_settings()
        keep_days = int(cfg.get("full_replay_days", 3))
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT date_str,
                           COUNT(*) AS segment_count,
                           COALESCE(SUM(duration_sec), 0) AS recorded_sec,
                           COALESCE(SUM(size_bytes), 0) AS total_bytes,
                           COALESCE(SUM(active_sec), 0) AS active_sec,
                           COALESCE(MAX(peak_motion), 0) AS peak_motion
                    FROM continuous_segments
                    GROUP BY date_str
                    ORDER BY date_str DESC
                    """
                ).fetchall()
        by_date = {r["date_str"]: dict(r) for r in rows}
        today = datetime.date.today()
        result: list[dict] = []
        seen: set[str] = set()
        for offset in range(keep_days):
            ds = (today - datetime.timedelta(days=offset)).strftime("%Y-%m-%d")
            seen.add(ds)
            info = by_date.get(ds) or {
                "date_str": ds,
                "segment_count": 0,
                "recorded_sec": 0.0,
                "total_bytes": 0,
                "active_sec": 0,
                "peak_motion": 0.0,
            }
            info["total_mb"] = round(info["total_bytes"] / (1024 * 1024), 1)
            result.append(info)
        for ds, info in by_date.items():
            if ds not in seen:
                info["total_mb"] = round(info["total_bytes"] / (1024 * 1024), 1)
                result.append(info)
        result.sort(key=lambda x: x["date_str"], reverse=True)
        return result

    def get_continuous_timeline(self, date_str: str, motion_threshold: float = 3.2) -> dict:
        try:
            day_dt = datetime.datetime.strptime(date_str, "%Y-%m-%d")
        except ValueError:
            day_dt = datetime.datetime.combine(datetime.date.today(), datetime.time.min)
            date_str = day_dt.strftime("%Y-%m-%d")
        day_start = day_dt.timestamp()
        day_end = day_start + 86400.0

        with self._lock:
            with self._connect() as conn:
                seg_rows = conn.execute(
                    """
                    SELECT id, date_str, file_name, start_ts, end_ts, duration_sec,
                           size_bytes, fps, bitrate_kbps, peak_motion, active_sec, scores_json
                    FROM continuous_segments
                    WHERE date_str = ?
                    ORDER BY start_ts ASC
                    """,
                    (date_str,),
                ).fetchall()
                ev_rows = conn.execute(
                    """
                    SELECT id, ts, category, message, media_type, media_file, thumb_file, duration_sec, meta_json
                    FROM events
                    WHERE ts >= ? AND ts < ?
                    ORDER BY ts ASC
                    """,
                    (day_start, day_end),
                ).fetchall()

        segments: list[dict] = []
        total_bytes = 0
        recorded_sec = 0.0
        active_sec = 0
        peak_motion = 0.0
        hourly_active = [0] * 24
        gap_count = 0
        prev_end = None

        for r in seg_rows:
            p = self.continuous_dir / r["date_str"] / r["file_name"]
            if not p.is_file():
                continue
            scores = json.loads(r["scores_json"] or "[]")
            seg = {
                "id": r["id"],
                "date_str": r["date_str"],
                "file_name": r["file_name"],
                "url": f"/media/continuous/{r['date_str']}/{r['file_name']}",
                "start_ts": r["start_ts"],
                "end_ts": r["end_ts"],
                "duration_sec": r["duration_sec"],
                "size_bytes": r["size_bytes"],
                "fps": r["fps"],
                "bitrate_kbps": r["bitrate_kbps"],
                "peak_motion": r["peak_motion"],
                "active_sec": r["active_sec"],
                "scores": scores,
            }
            segments.append(seg)
            total_bytes += r["size_bytes"]
            recorded_sec += r["duration_sec"]
            active_sec += r["active_sec"]
            if r["peak_motion"] > peak_motion:
                peak_motion = r["peak_motion"]
            hr = max(0, min(23, int((r["start_ts"] - day_start) // 3600)))
            hourly_active[hr] += r["active_sec"]
            if prev_end is not None and (r["start_ts"] - prev_end) > 8.0:
                gap_count += 1
            prev_end = r["end_ts"]

        events: list[dict] = []
        for er in ev_rows:
            ev = dict(er)
            ev["meta"] = json.loads(ev.pop("meta_json") or "{}")
            events.append(ev)

        now = time.time()
        elapsed_in_day = max(1.0, min(86400.0, now - day_start)) if day_start <= now < day_end else 86400.0
        coverage_pct = min(100.0, round((recorded_sec / elapsed_in_day) * 100.0, 1)) if recorded_sec > 0 else 0.0
        peak_hour = max(range(24), key=lambda h: hourly_active[h]) if active_sec > 0 else None

        return {
            "date": date_str,
            "day_start": day_start,
            "day_end": day_end,
            "threshold_pct": motion_threshold,
            "segments": segments,
            "events": events,
            "stats": {
                "segment_count": len(segments),
                "recorded_sec": round(recorded_sec, 1),
                "coverage_pct": coverage_pct,
                "total_mb": round(total_bytes / (1024 * 1024), 1),
                "active_sec": active_sec,
                "peak_motion": round(peak_motion, 1),
                "peak_hour": peak_hour,
                "hourly_active": hourly_active,
                "gap_count": gap_count,
            },
        }

    def get_continuous_segments_in_range(self, start_ts: float, end_ts: float) -> list[dict]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT date_str, file_name, start_ts, end_ts, duration_sec
                    FROM continuous_segments
                    WHERE end_ts > ? AND start_ts < ?
                    ORDER BY start_ts ASC
                    """,
                    (float(start_ts), float(end_ts)),
                ).fetchall()
        out = []
        for r in rows:
            p = self.resolve_continuous_file(r["date_str"], r["file_name"])
            if p is not None:
                d = dict(r)
                d["path"] = str(p)
                out.append(d)
        return out

    def continuous_stats(self) -> dict:
        cfg = self.get_settings()
        preset_key = cfg.get("full_replay_preset", "economy")
        preset = FULL_REPLAY_PRESETS.get(preset_key, FULL_REPLAY_PRESETS["economy"])
        est_gb_per_day = round(preset["bitrate_kbps"] * 1000 * 86400 / 8 / (1024 ** 3), 2)
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    """
                    SELECT COUNT(*) AS cnt,
                           COALESCE(SUM(size_bytes), 0) AS total_bytes,
                           COALESCE(SUM(duration_sec), 0) AS total_sec,
                           MIN(start_ts) AS oldest_ts,
                           MAX(end_ts) AS newest_ts
                    FROM continuous_segments
                    """
                ).fetchone()
        total_bytes = int(row["total_bytes"]) if row else 0
        total_gb = round(total_bytes / (1024 ** 3), 2)
        max_gb = int(cfg.get("full_replay_max_gb", 16))
        min_free_gb = int(cfg.get("full_replay_min_free_gb", 8))
        days = int(cfg.get("full_replay_days", 3))
        du = shutil.disk_usage(str(self.continuous_dir))
        disk_free_gb = round(du.free / (1024 ** 3), 1)
        return {
            "enabled": bool(cfg.get("full_replay_enabled", True)),
            "preset": preset_key,
            "fps": preset["fps"],
            "bitrate_kbps": preset["bitrate_kbps"],
            "days": days,
            "segment_count": int(row["cnt"]) if row else 0,
            "total_mb": round(total_bytes / (1024 * 1024), 1),
            "total_gb": total_gb,
            "total_hours": round((float(row["total_sec"]) if row else 0.0) / 3600.0, 2),
            "oldest_ts": row["oldest_ts"] if row else None,
            "newest_ts": row["newest_ts"] if row else None,
            "max_gb": max_gb,
            "usage_pct": min(100.0, round((total_gb / max(1, max_gb)) * 100.0, 1)),
            "min_free_gb": min_free_gb,
            "disk_free_gb": disk_free_gb,
            "est_gb_per_day": est_gb_per_day,
            "est_total_gb": round(est_gb_per_day * days, 2),
        }

    def enforce_continuous_quota(
        self, days: int | None = None, max_gb: int | None = None, min_free_gb: int | None = None
    ) -> list[str]:
        """FIFO eviction by retention days, dedicated GB quota, and disk free-space floor."""
        cfg = self.get_settings()
        keep_days = int(days if days is not None else cfg.get("full_replay_days", 3))
        cap_bytes = int(max_gb if max_gb is not None else cfg.get("full_replay_max_gb", 16)) * (1024 ** 3)
        min_free_bytes = int(min_free_gb if min_free_gb is not None else cfg.get("full_replay_min_free_gb", 8)) * (1024 ** 3)
        cutoff_ts = time.time() - keep_days * 86400.0

        # Prune stale export temp clips older than 1 hour
        exp_cutoff = time.time() - 3600.0
        for p in self.exports_dir.glob("*"):
            try:
                if p.is_file() and p.stat().st_mtime < exp_cutoff:
                    p.unlink(missing_ok=True)
            except OSError:
                pass

        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT id, date_str, file_name, end_ts, size_bytes FROM continuous_segments ORDER BY start_ts ASC"
                ).fetchall()

        total_bytes = sum(int(r["size_bytes"]) for r in rows)
        du_free = shutil.disk_usage(str(self.continuous_dir)).free
        removed_ids: list[int] = []
        removed_names: list[str] = []

        for r in rows:
            expired = float(r["end_ts"]) < cutoff_ts
            over_quota = total_bytes > cap_bytes
            low_disk = du_free < min_free_bytes
            if not (expired or over_quota or low_disk):
                break
            p = self.continuous_dir / r["date_str"] / r["file_name"]
            freed = 0
            try:
                if p.is_file():
                    freed = p.stat().st_size
                    p.unlink(missing_ok=True)
            except OSError:
                freed = int(r["size_bytes"])
            total_bytes = max(0, total_bytes - max(freed, int(r["size_bytes"])))
            du_free += freed
            removed_ids.append(int(r["id"]))
            removed_names.append(r["file_name"])

        if removed_ids:
            with self._lock:
                with self._connect() as conn:
                    conn.executemany(
                        "DELETE FROM continuous_segments WHERE id = ?",
                        [(rid,) for rid in removed_ids],
                    )
                    conn.commit()

        # Remove empty date directories
        for d in self.continuous_dir.iterdir():
            if d.is_dir() and d.name != ".staging":
                try:
                    if not any(d.iterdir()):
                        d.rmdir()
                except OSError:
                    pass
        return removed_names

    # --- Daily Motion Digest storage helpers ---

    def get_motion_clips_in_range(self, start_ts: float, end_ts: float) -> list[dict]:
        """Return existing motion video clips within [start_ts, end_ts), ordered chronologically."""
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT id, ts, media_file, thumb_file, duration_sec, meta_json
                    FROM events
                    WHERE category = 'motion'
                      AND media_type = 'video'
                      AND media_file IS NOT NULL
                      AND ts >= ?
                      AND ts < ?
                    ORDER BY ts ASC, id ASC
                    """,
                    (float(start_ts), float(end_ts)),
                ).fetchall()
        clips: list[dict] = []
        for r in rows:
            p = self.recordings_dir / r["media_file"]
            if not p.is_file() or p.stat().st_size < 1024:
                continue
            meta = {}
            try:
                meta = json.loads(r["meta_json"] or "{}")
            except Exception:
                pass
            thumb_path = (
                str(self.recordings_dir / r["thumb_file"])
                if r["thumb_file"] and (self.recordings_dir / r["thumb_file"]).is_file()
                else None
            )
            clips.append(
                {
                    "id": int(r["id"]),
                    "ts": float(r["ts"]),
                    "file_name": r["media_file"],
                    "path": str(p),
                    "thumb_path": thumb_path,
                    "duration_sec": float(r["duration_sec"] or 5.0),
                    "peak_score": float(meta.get("peak_score", meta.get("score", 0.0)) or 0.0),
                }
            )
        return clips

    def has_daily_digest(self, digest_key: str) -> bool:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT 1 FROM daily_digests WHERE digest_key = ?",
                    (digest_key,),
                ).fetchone()
        return row is not None

    def save_daily_digest(
        self,
        *,
        digest_key: str,
        label: str,
        start_ts: float,
        end_ts: float,
        file_name: str | None,
        thumb_name: str | None,
        clip_count: int,
        source_duration_sec: float,
        output_duration_sec: float,
        speed_factor: float,
        size_bytes: int,
        peak_score: float,
        hourly_counts: list[dict],
        status: str = "ready",
    ) -> dict:
        now = time.time()
        hourly_json = json.dumps(hourly_counts, ensure_ascii=False)
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO daily_digests (
                        digest_key, label, start_ts, end_ts, created_at,
                        file_name, thumb_name, clip_count, source_duration_sec,
                        output_duration_sec, speed_factor, size_bytes, peak_score,
                        hourly_counts_json, status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(digest_key) DO UPDATE SET
                        label = excluded.label,
                        start_ts = excluded.start_ts,
                        end_ts = excluded.end_ts,
                        created_at = excluded.created_at,
                        file_name = excluded.file_name,
                        thumb_name = excluded.thumb_name,
                        clip_count = excluded.clip_count,
                        source_duration_sec = excluded.source_duration_sec,
                        output_duration_sec = excluded.output_duration_sec,
                        speed_factor = excluded.speed_factor,
                        size_bytes = excluded.size_bytes,
                        peak_score = excluded.peak_score,
                        hourly_counts_json = excluded.hourly_counts_json,
                        status = excluded.status
                    """,
                    (
                        digest_key,
                        label,
                        float(start_ts),
                        float(end_ts),
                        now,
                        file_name,
                        thumb_name,
                        int(clip_count),
                        round(float(source_duration_sec), 1),
                        round(float(output_duration_sec), 1),
                        round(float(speed_factor), 2),
                        int(size_bytes),
                        round(float(peak_score), 2),
                        hourly_json,
                        status,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM daily_digests WHERE digest_key = ?",
                    (digest_key,),
                ).fetchone()
                conn.commit()
        return self._format_digest_row(row)

    def _format_digest_row(self, row: sqlite3.Row) -> dict:
        item = dict(row)
        try:
            item["hourly_counts"] = json.loads(item.pop("hourly_counts_json") or "[]")
        except Exception:
            item["hourly_counts"] = []
        fn = item.get("file_name")
        tn = item.get("thumb_name")
        item["media_exists"] = bool(fn and (self.digests_dir / fn).is_file())
        item["thumb_exists"] = bool(tn and (self.digests_dir / tn).is_file())
        item["video_url"] = f"/media/digests/{fn}" if item["media_exists"] else None
        item["thumb_url"] = f"/media/digests/{tn}" if item["thumb_exists"] else None
        item["size_mb"] = round((item.get("size_bytes") or 0) / (1024 * 1024), 2)
        return item

    def list_daily_digests(self, limit: int = 30) -> list[dict]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM daily_digests ORDER BY end_ts DESC, created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [self._format_digest_row(r) for r in rows]

    def delete_daily_digest(self, digest_id: int) -> bool:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT file_name, thumb_name FROM daily_digests WHERE id = ?",
                    (digest_id,),
                ).fetchone()
                if not row:
                    return False
                if row["file_name"]:
                    (self.digests_dir / row["file_name"]).unlink(missing_ok=True)
                if row["thumb_name"]:
                    (self.digests_dir / row["thumb_name"]).unlink(missing_ok=True)
                conn.execute("DELETE FROM daily_digests WHERE id = ?", (digest_id,))
                conn.commit()
                return True

    def prune_daily_digests(self, keep_days: int = 14) -> list[str]:
        cutoff = time.time() - max(3, int(keep_days)) * 86400.0
        removed: list[str] = []
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT id, file_name, thumb_name FROM daily_digests WHERE end_ts < ?",
                    (cutoff,),
                ).fetchall()
                for r in rows:
                    if r["file_name"]:
                        (self.digests_dir / r["file_name"]).unlink(missing_ok=True)
                        removed.append(r["file_name"])
                    if r["thumb_name"]:
                        (self.digests_dir / r["thumb_name"]).unlink(missing_ok=True)
                    conn.execute("DELETE FROM daily_digests WHERE id = ?", (r["id"],))
                if rows:
                    conn.commit()
        return removed
