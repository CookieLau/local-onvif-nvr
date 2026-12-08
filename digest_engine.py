"""Daily 24-hour motion highlight reel generator and morning scheduler."""

from __future__ import annotations

import datetime
import json
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

from bark_notifier import BarkNotifier
from storage import MonitorStorage


SPARK_BLOCKS = " ▁▂▃▄▅▆▇█"


def _fmt_duration(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}秒"
    mins, rem = divmod(sec, 60)
    if mins < 60:
        return f"{mins}分{rem}秒" if rem else f"{mins}分钟"
    hrs, mins = divmod(mins, 60)
    return f"{hrs}小时{mins}分" if mins else f"{hrs}小时"


def _probe_video_info(ffprobe_bin: str, path: str) -> tuple[int, int, float] | None:
    """Return (width, height, fps) for a video file using ffprobe."""
    if not Path(ffprobe_bin).is_file():
        return None
    try:
        res = subprocess.run(
            [
                ffprobe_bin,
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-show_entries",
                "stream=width,height,avg_frame_rate",
                "-of",
                "csv=s=,:p=0",
                path,
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode == 0 and res.stdout.strip():
            parts = res.stdout.strip().splitlines()[0].split(",")
            w, h = int(parts[0]), int(parts[1])
            fps = 6.0
            if len(parts) >= 3 and parts[2]:
                if "/" in parts[2]:
                    num, den = parts[2].split("/", 1)
                    if float(den) > 0:
                        fps = float(num) / float(den)
                else:
                    fps = float(parts[2])
            fps = max(4.0, min(15.0, round(fps, 2)))
            return (w, h, fps)
    except Exception:
        pass
    return None


def _probe_video_duration(ffprobe_bin: str, path: Path) -> float | None:
    """Return actual duration in seconds via ffprobe."""
    if not Path(ffprobe_bin).is_file():
        return None
    try:
        res = subprocess.run(
            [
                ffprobe_bin,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(path),
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode == 0 and res.stdout.strip():
            return round(max(0.1, float(res.stdout.strip())), 1)
    except Exception:
        pass
    return None


def _compute_hourly_buckets(start_ts: float, end_ts: float, clips: list[dict]) -> list[dict]:
    """Bucket clips into 24 hourly slots aligned to [start_ts, end_ts)."""
    start_dt = datetime.datetime.fromtimestamp(start_ts).replace(minute=0, second=0, microsecond=0)
    buckets: list[dict] = []
    for i in range(24):
        b_dt = start_dt + datetime.timedelta(hours=i)
        buckets.append(
            {
                "hour": b_dt.hour,
                "label": f"{b_dt.hour:02d}:00",
                "count": 0,
                "peak_score": 0.0,
            }
        )
    for c in clips:
        idx = int((c["ts"] - start_ts) // 3600)
        if 0 <= idx < 24:
            buckets[idx]["count"] += 1
            if c["peak_score"] > buckets[idx]["peak_score"]:
                buckets[idx]["peak_score"] = round(float(c["peak_score"]), 1)
    return buckets


def _build_trend_summary(hourly_counts: list[dict]) -> tuple[str, str]:
    """Return (6x4h compact trend line, peak hour label)."""
    if not hourly_counts or len(hourly_counts) < 24:
        return ("", "")
    # Group 24h into six 4-hour blocks for clean mobile readability
    blocks: list[tuple[str, int]] = []
    for i in range(0, 24, 4):
        chunk = hourly_counts[i : i + 4]
        h0 = chunk[0]["hour"]
        h1 = (chunk[-1]["hour"] + 1) % 24
        cnt = sum(x["count"] for x in chunk)
        blocks.append((f"{h0:02d}-{h1:02d}", cnt))
    max_blk = max((cnt for _, cnt in blocks), default=0)
    parts = []
    for lbl, cnt in blocks:
        if max_blk <= 0 or cnt == 0:
            ch = "▁"
        else:
            idx = max(1, min(len(SPARK_BLOCKS) - 1, int(round((cnt / max_blk) * (len(SPARK_BLOCKS) - 1)))))
            ch = SPARK_BLOCKS[idx]
        parts.append(f"{lbl} {ch}")

    peak_bucket = max(hourly_counts, key=lambda x: x["count"])
    peak_label = (
        f"{peak_bucket['hour']:02d}:00–{(peak_bucket['hour'] + 1) % 24:02d}:00（{peak_bucket['count']}次）"
        if peak_bucket["count"] > 0
        else ""
    )
    return (" · ".join(parts), peak_label)


class DailyDigestManager:
    """Schedules and builds daily 24h motion highlight videos (e.g. 08:00 -> next day 08:00)."""

    def __init__(
        self,
        ffmpeg_bin: str,
        storage: MonitorStorage,
        notifier: BarkNotifier | None = None,
    ) -> None:
        self.ffmpeg_bin = ffmpeg_bin
        self.ffprobe_bin = str(Path(ffmpeg_bin).with_name("ffprobe"))
        self.storage = storage
        self.notifier = notifier
        self._lock = threading.Lock()
        self._generating = False
        self._gen_message = ""
        self._last_error = ""
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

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

    def status_snapshot(self) -> dict:
        with self._lock:
            return {
                "generating": self._generating,
                "message": self._gen_message,
                "last_error": self._last_error,
            }

    def _scheduler_loop(self) -> None:
        # Initial brief grace delay after server boot
        self._stop.wait(15.0)
        while not self._stop.is_set():
            try:
                self._check_scheduled_window()
            except Exception as exc:
                print(f"[warn:digest] scheduler error: {exc}", file=sys.stderr)
            self._stop.wait(30.0)

    def _check_scheduled_window(self) -> None:
        cfg = self.storage.get_settings()
        if not cfg.get("daily_digest_enabled", True):
            return
        hour = int(cfg.get("daily_digest_hour", 8))
        now_dt = datetime.datetime.now()
        end_dt = now_dt.replace(hour=hour, minute=0, second=0, microsecond=0)
        if now_dt < end_dt:
            return
        # Only auto-generate within 6 hours of the scheduled time so we don't retroactively spam old days
        if (now_dt - end_dt).total_seconds() > 6 * 3600:
            return

        digest_key = f"{end_dt.strftime('%Y-%m-%d')}_{hour:02d}"
        if self.storage.has_daily_digest(digest_key):
            return

        start_dt = end_dt - datetime.timedelta(hours=24)
        self.generate_digest(
            start_ts=start_dt.timestamp(),
            end_ts=end_dt.timestamp(),
            digest_key=digest_key,
            notify_bark=bool(cfg.get("daily_digest_notify_bark", True)),
            trigger="定时任务",
        )

    def trigger_async(
        self,
        *,
        mode: str = "last24h",
        date_str: str | None = None,
        hour: int | None = None,
        notify_bark: bool = False,
    ) -> dict:
        """Start digest generation in a background thread."""
        with self._lock:
            if self._generating:
                return {"started": False, "error": "当前正在合成精华视频，请稍候"}

        cfg = self.storage.get_settings()
        eff_hour = int(cfg.get("daily_digest_hour", 8)) if hour is None else max(0, min(23, int(hour)))

        if mode == "window" and date_str:
            try:
                d = datetime.date.fromisoformat(date_str)
            except ValueError:
                return {"started": False, "error": "日期格式无效，请使用 YYYY-MM-DD"}
            end_dt = datetime.datetime(d.year, d.month, d.day, eff_hour, 0, 0)
            start_dt = end_dt - datetime.timedelta(hours=24)
            digest_key = f"{d.strftime('%Y-%m-%d')}_{eff_hour:02d}"
        else:
            end_dt = datetime.datetime.now()
            start_dt = end_dt - datetime.timedelta(hours=24)
            digest_key = f"manual_{end_dt.strftime('%Y%m%d_%H%M%S')}"

        def _worker() -> None:
            self.generate_digest(
                start_ts=start_dt.timestamp(),
                end_ts=end_dt.timestamp(),
                digest_key=digest_key,
                notify_bark=notify_bark,
                trigger="手动生成",
            )

        threading.Thread(target=_worker, daemon=True).start()
        return {"started": True, "digest_key": digest_key}

    def generate_digest(
        self,
        *,
        start_ts: float,
        end_ts: float,
        digest_key: str,
        notify_bark: bool = False,
        trigger: str = "定时任务",
    ) -> dict | None:
        with self._lock:
            if self._generating:
                return None
            self._generating = True
            self._gen_message = "正在检索移动侦测片段..."
            self._last_error = ""

        try:
            cfg = self.storage.get_settings()
            max_sec = int(cfg.get("daily_digest_max_sec", 90))
            keep_days = int(cfg.get("daily_digest_keep_days", 14))
            crf = int(cfg.get("record_crf", 26))

            start_dt = datetime.datetime.fromtimestamp(start_ts)
            end_dt = datetime.datetime.fromtimestamp(end_ts)
            label = f"{start_dt.strftime('%m/%d %H:%M')} → {end_dt.strftime('%m/%d %H:%M')}"

            clips = self.storage.get_motion_clips_in_range(start_ts, end_ts)
            hourly_counts = _compute_hourly_buckets(start_ts, end_ts, clips)

            if not clips:
                rec = self.storage.save_daily_digest(
                    digest_key=digest_key,
                    label=label,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    file_name=None,
                    thumb_name=None,
                    clip_count=0,
                    source_duration_sec=0.0,
                    output_duration_sec=0.0,
                    speed_factor=1.0,
                    size_bytes=0,
                    peak_score=0.0,
                    hourly_counts=hourly_counts,
                    status="empty",
                )
                self.storage.add_event("system", f"每日动态精华 ({label})：过去 24 小时无移动录像记录")
                if notify_bark and self.notifier is not None:
                    self.notifier.send_custom(
                        f"每日动态汇总 ({label})",
                        "过去 24 小时未侦测到画面移动，一切平静。",
                        kind="daily_digest",
                    )
                return rec

            total_src_sec = sum(max(1.0, float(c["duration_sec"])) for c in clips)
            peak_clip = max(clips, key=lambda c: c["peak_score"])
            peak_score = float(peak_clip["peak_score"])
            speed_factor = 1.0 if total_src_sec <= max_sec else min(8.0, round(total_src_sec / max_sec, 2))

            with self._lock:
                self._gen_message = f"正在合成 {len(clips)} 段动态录像 ({speed_factor:.1f}x)..."

            out_name = f"digest_{digest_key}.mp4"
            out_path = self.storage.digests_dir / out_name
            tmp_path = self.storage.digests_dir / f".tmp_{digest_key}.mp4"
            thumb_name = f"digest_{digest_key}.jpg"
            thumb_path = self.storage.digests_dir / thumb_name

            self._encode_digest_video(clips, tmp_path, speed_factor=speed_factor, crf=crf)
            tmp_path.replace(out_path)

            # Copy representative peak thumbnail (or extract from video as fallback)
            if peak_clip.get("thumb_path") and Path(peak_clip["thumb_path"]).is_file():
                shutil.copy2(peak_clip["thumb_path"], thumb_path)
            else:
                self._extract_thumbnail(out_path, thumb_path)
            if not thumb_path.is_file():
                thumb_name = None

            probed_dur = _probe_video_duration(self.ffprobe_bin, out_path)
            out_duration = probed_dur if probed_dur is not None else round(total_src_sec / speed_factor, 1)
            size_bytes = out_path.stat().st_size

            rec = self.storage.save_daily_digest(
                digest_key=digest_key,
                label=label,
                start_ts=start_ts,
                end_ts=end_ts,
                file_name=out_name,
                thumb_name=thumb_name,
                clip_count=len(clips),
                source_duration_sec=total_src_sec,
                output_duration_sec=out_duration,
                speed_factor=speed_factor,
                size_bytes=size_bytes,
                peak_score=peak_score,
                hourly_counts=hourly_counts,
                status="ready",
            )
            self.storage.prune_daily_digests(keep_days=keep_days)

            size_mb = round(size_bytes / (1024 * 1024), 2)
            self.storage.add_event(
                "system",
                f"已生成每日动态精华 ({label} · {trigger})：{len(clips)} 段 → {out_duration}s ({speed_factor:.1f}x · {size_mb} MB)",
            )

            if notify_bark and self.notifier is not None:
                trend_str, peak_hour_lbl = _build_trend_summary(hourly_counts)
                lines = [
                    f"• 移动记录：{len(clips)} 次（峰值 {peak_score:.1f}%"
                    + (f" · 最活跃 {peak_hour_lbl}" if peak_hour_lbl else "")
                    + "）",
                    f"• 精华视频：{_fmt_duration(total_src_sec)} → {_fmt_duration(out_duration)}（{speed_factor:.1f}x · {size_mb} MB）",
                ]
                if trend_str:
                    lines.append(f"• 活跃分布：{trend_str}")
                lines.append("请在电脑端打开 NVR「每日精华」观看完整合集。")
                self.notifier.send_custom(
                    f"每日动态汇总 ({label})",
                    "\n".join(lines),
                    kind="daily_digest",
                )
            return rec
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            print(f"[warn:digest] generation failed ({digest_key}): {exc}", file=sys.stderr)
            self.storage.add_event("system", f"每日动态精华合成失败: {exc}")
            return None
        finally:
            with self._lock:
                self._generating = False
                self._gen_message = ""

    def _encode_digest_video(
        self,
        clips: list[dict],
        out_path: Path,
        *,
        speed_factor: float,
        crf: int,
    ) -> None:
        # Probe clip resolutions & fps; always run mpdecimate to drop frozen/identical frames
        resolutions = set()
        fps_values: list[float] = []
        for c in clips:
            info = _probe_video_info(self.ffprobe_bin, c["path"])
            if info:
                resolutions.add((info[0], info[1]))
                fps_values.append(info[2])
        uniform_res = len(resolutions) <= 1
        base_fps = sorted(fps_values)[len(fps_values) // 2] if fps_values else 6.0
        dedup_filter = "mpdecimate=hi=256:lo=128:frac=0.05:max=0"

        if uniform_res:
            list_path = self.storage.digests_dir / f".concat_{int(time.time() * 1000)}.txt"
            lines = []
            for c in clips:
                escaped = c["path"].replace("'", "'\\''")
                lines.append(f"file '{escaped}'")
            list_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            try:
                if speed_factor <= 1.05:
                    vf = f"{dedup_filter},setpts=N/({base_fps:.2f}*TB)"
                    out_fps_args = ["-r", f"{base_fps:.2f}"]
                else:
                    vf = f"{dedup_filter},setpts=N/({base_fps:.2f}*TB),setpts=PTS/{speed_factor:.2f},fps=12"
                    out_fps_args = []
                cmd = [
                    self.ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-f",
                    "concat",
                    "-safe",
                    "0",
                    "-i",
                    str(list_path),
                    "-an",
                    "-vf",
                    vf,
                    *out_fps_args,
                    "-c:v",
                    "libx264",
                    "-preset",
                    "veryfast",
                    "-crf",
                    str(crf),
                    "-pix_fmt",
                    "yuv420p",
                    "-movflags",
                    "+faststart",
                    str(out_path),
                ]
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
                if res.returncode == 0 and out_path.is_file() and out_path.stat().st_size > 1024:
                    return
                raise RuntimeError(res.stderr.strip() or "ffmpeg 合成失败")
            finally:
                list_path.unlink(missing_ok=True)
        else:
            # Mixed resolutions (e.g. user switched between 1080p and 480p): normalize each clip to 1280x720
            norm_dir = self.storage.digests_dir / f".norm_{int(time.time() * 1000)}"
            norm_dir.mkdir(parents=True, exist_ok=True)
            list_path = norm_dir / "concat.txt"
            try:
                norm_lines = []
                for idx, c in enumerate(clips):
                    seg_out = norm_dir / f"seg_{idx:04d}.mp4"
                    vf_parts = [
                        "scale=1280:720:force_original_aspect_ratio=decrease,pad=1280:720:(ow-iw)/2:(oh-ih)/2",
                        dedup_filter,
                        f"setpts=N/({base_fps:.2f}*TB)",
                    ]
                    if speed_factor > 1.05:
                        vf_parts.append(f"setpts=PTS/{speed_factor:.2f}")
                        vf_parts.append("fps=12")
                    else:
                        vf_parts.append(f"fps={base_fps:.2f}")
                    cmd_seg = [
                        self.ffmpeg_bin,
                        "-y",
                        "-hide_banner",
                        "-loglevel",
                        "error",
                        "-i",
                        c["path"],
                        "-an",
                        "-vf",
                        ",".join(vf_parts),
                        "-c:v",
                        "libx264",
                        "-preset",
                        "veryfast",
                        "-crf",
                        str(crf),
                        "-pix_fmt",
                        "yuv420p",
                        str(seg_out),
                    ]
                    r = subprocess.run(cmd_seg, capture_output=True, text=True, timeout=60)
                    if r.returncode == 0 and seg_out.is_file():
                        escaped = str(seg_out).replace("'", "'\\''")
                        norm_lines.append(f"file '{escaped}'")
                if not norm_lines:
                    raise RuntimeError("所有录像片段转码失败")
                list_path.write_text("\n".join(norm_lines) + "\n", encoding="utf-8")
                cmd_cat = [
                    self.ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-f",
                    "concat",
                    "-safe",
                    "0",
                    "-i",
                    str(list_path),
                    "-c:v",
                    "copy",
                    "-movflags",
                    "+faststart",
                    str(out_path),
                ]
                res = subprocess.run(cmd_cat, capture_output=True, text=True, timeout=120)
                if res.returncode != 0 or not out_path.is_file():
                    raise RuntimeError(res.stderr.strip() or "ffmpeg 合并失败")
            finally:
                shutil.rmtree(norm_dir, ignore_errors=True)

    def _extract_thumbnail(self, video_path: Path, thumb_path: Path) -> None:
        try:
            subprocess.run(
                [
                    self.ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(video_path),
                    "-frames:v",
                    "1",
                    "-q:v",
                    "4",
                    str(thumb_path),
                ],
                capture_output=True,
                timeout=15,
            )
        except Exception:
            pass
