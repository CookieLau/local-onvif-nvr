"""RTSP-over-TCP FrameHub, real-time motion detector, MP4 clip recorder, and LAN telemetry."""

import collections
import datetime
import hashlib
import http.cookiejar
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

from storage import FULL_REPLAY_PRESETS, MonitorStorage


GRAY_W = 80
GRAY_H = 60
GRAY_FRAME_BYTES = GRAY_W * GRAY_H


class FrameHub:
    """Pulls RTSP-over-TCP via ffmpeg, broadcasts MJPEG, and optionally runs motion detection + recording."""

    def __init__(
        self,
        ffmpeg_bin: str,
        name: str,
        rtsp_url: str,
        fps: int,
        quality: int,
        storage: MonitorStorage,
        enable_motion: bool = False,
        on_demand: bool = False,
        notifier=None,
    ) -> None:
        self.ffmpeg_bin = ffmpeg_bin
        self.name = name
        self.rtsp_url = rtsp_url
        self.fps = fps
        self.quality = quality
        self.storage = storage
        self.enable_motion = enable_motion
        self.on_demand = on_demand
        self.notifier = notifier

        self._cond = threading.Condition()
        self._latest_frame: bytes | None = None
        self._frame_seq = 0
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._proc: subprocess.Popen[bytes] | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.connected = False
        self.last_frame_ts = 0.0
        self._active_viewers = 0
        self._keep_alive_until = 0.0
        self._corrupt_until = 0.0
        self._viewer_lock = threading.Lock()
        self._frame_stats: collections.deque[tuple[float, int]] = collections.deque(maxlen=64)
        self._stats_lock = threading.Lock()
        self.corrupt_drops = 0
        self.reconnect_count = 0
        self._had_connected = False
        self._disconnect_notified = False
        self._disconnected_at = 0.0

        # Pre-roll buffer and motion/recording state
        self.preroll_sec = 3
        self.postroll_sec = 4.5
        self.max_clip_sec = 45
        self.record_crf = 26
        self.record_maxrate_kbps = 950
        self._ring: collections.deque[tuple[float, bytes]] = collections.deque(
            maxlen=max(10, fps * self.preroll_sec)
        )
        self._rec_lock = threading.Lock()
        self._recording = False
        self._rec_mode = "motion"  # "motion" | "manual"
        self._rec_started_ts = 0.0
        self._rec_last_motion_ts = 0.0
        self._rec_peak_score = 0.0
        self._rec_frames: list[bytes] = []
        self._rec_thumb: bytes | None = None

        self.motion_armed = enable_motion
        self.sensitivity = 65  # 1..100
        self.motion_score = 0.0
        self.motion_history: collections.deque[float] = collections.deque([0.0] * 36, maxlen=36)
        self.suppress_until = 0.0
        self._prev_gray: bytes | None = None
        self._consec_hits = 0

        # Full Replay continuous segmented recording
        self.full_replay_enabled = True
        self.full_replay_fps = 6
        self.full_replay_bitrate_kbps = 450
        self.full_replay_days = 3
        self.full_replay_max_gb = 16
        self.full_replay_min_free_gb = 8
        self._full_replay_seq = 0
        self._sec_lock = threading.Lock()
        self._sec_motion: collections.OrderedDict[int, float] = collections.OrderedDict()

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._proc and self._proc.poll() is None:
            self._proc.terminate()
        with self._cond:
            self._cond.notify_all()

    def touch(self, seconds: float = 20.0) -> None:
        """Keep an on-demand stream alive for at least `seconds`."""
        with self._viewer_lock:
            self._keep_alive_until = max(self._keep_alive_until, time.time() + seconds)
        self._wake.set()

    def add_viewer(self) -> None:
        with self._viewer_lock:
            self._active_viewers += 1
        self._wake.set()

    def remove_viewer(self) -> None:
        with self._viewer_lock:
            self._active_viewers = max(0, self._active_viewers - 1)
            self._keep_alive_until = max(self._keep_alive_until, time.time() + 10.0)

    def _is_needed(self) -> bool:
        if not self.on_demand:
            return True
        with self._viewer_lock:
            return self._active_viewers > 0 or time.time() < self._keep_alive_until

    def apply_settings(self, cfg: dict) -> None:
        self.sensitivity = int(cfg.get("sensitivity", self.sensitivity))
        self.postroll_sec = float(cfg.get("postroll_sec", self.postroll_sec))
        self.max_clip_sec = int(cfg.get("max_clip_sec", self.max_clip_sec))
        self.record_crf = int(cfg.get("record_crf", self.record_crf))
        self.record_maxrate_kbps = int(cfg.get("record_maxrate_kbps", self.record_maxrate_kbps))
        new_pre = int(cfg.get("preroll_sec", self.preroll_sec))
        if new_pre != self.preroll_sec:
            self.preroll_sec = new_pre
            self._ring = collections.deque(self._ring, maxlen=max(10, self.fps * new_pre))

        old_fr = (self.full_replay_enabled, self.full_replay_fps, self.full_replay_bitrate_kbps)
        preset_key = cfg.get("full_replay_preset", "economy")
        preset = FULL_REPLAY_PRESETS.get(preset_key, FULL_REPLAY_PRESETS["economy"])
        self.full_replay_enabled = bool(cfg.get("full_replay_enabled", self.full_replay_enabled))
        self.full_replay_fps = int(preset["fps"])
        self.full_replay_bitrate_kbps = int(preset["bitrate_kbps"])
        self.full_replay_days = int(cfg.get("full_replay_days", self.full_replay_days))
        self.full_replay_max_gb = int(cfg.get("full_replay_max_gb", self.full_replay_max_gb))
        self.full_replay_min_free_gb = int(cfg.get("full_replay_min_free_gb", self.full_replay_min_free_gb))
        new_fr = (self.full_replay_enabled, self.full_replay_fps, self.full_replay_bitrate_kbps)
        if self.enable_motion and new_fr != old_fr and self._proc and self._proc.poll() is None:
            self._proc.terminate()

    def reconfigure_mode(self, enable_motion: bool, on_demand: bool, armed: bool) -> None:
        mode_changed = self.enable_motion != enable_motion
        self.enable_motion = enable_motion
        self.on_demand = on_demand
        self.motion_armed = armed if enable_motion else False
        if not enable_motion:
            self._prev_gray = None
            self._consec_hits = 0
            self.motion_score = 0.0
        self._wake.set()
        if mode_changed and self._proc and self._proc.poll() is None:
            self._proc.terminate()

    def suppress_motion(self, seconds: float = 2.8) -> None:
        """Pause motion triggers briefly during/after PTZ rotation."""
        self.suppress_until = max(self.suppress_until, time.time() + seconds)
        self._prev_gray = None
        self._consec_hits = 0

    def threshold_pct(self) -> float:
        # sensitivity 10 -> 7.6%, 65 -> 3.2%, 85 -> 1.6%, 95 -> 0.8%
        return round(max(0.5, (105 - self.sensitivity) * 0.08), 2)

    def get_latest(self) -> bytes | None:
        with self._cond:
            return self._latest_frame

    def wait_next_frame(self, last_seq: int, timeout: float = 5.0) -> tuple[int, bytes | None]:
        with self._cond:
            if self._frame_seq == last_seq and not self._stop.is_set():
                self._cond.wait(timeout=timeout)
            return self._frame_seq, self._latest_frame

    def status_snapshot(self) -> dict:
        now = time.time()
        with self._rec_lock:
            rec_active = self._recording
            rec_mode = self._rec_mode if rec_active else None
            rec_elapsed = round(now - self._rec_started_ts, 1) if rec_active else 0.0
        with self._stats_lock:
            recent = [(ts, sz) for ts, sz in self._frame_stats if now - ts <= 4.0]
        actual_fps = 0.0
        recv_kbps = 0.0
        avg_gap_ms = 0.0
        max_gap_ms = 0.0
        if len(recent) >= 2:
            span = max(0.2, recent[-1][0] - recent[0][0])
            actual_fps = round((len(recent) - 1) / span, 1)
            recv_kbps = round(sum(sz for _, sz in recent[1:]) / span / 1024.0, 1)
            gaps = [(recent[i][0] - recent[i - 1][0]) * 1000.0 for i in range(1, len(recent))]
            avg_gap_ms = round(sum(gaps) / len(gaps), 0)
            max_gap_ms = round(max(gaps), 0)
        age_ms = round((now - self.last_frame_ts) * 1000.0, 0) if self.last_frame_ts > 0 else None
        return {
            "stream": self.name,
            "connected": self.connected and (now - self.last_frame_ts < 5.0),
            "active_viewers": self._active_viewers,
            "actual_fps": actual_fps,
            "recv_kbps": recv_kbps,
            "last_frame_age_ms": age_ms,
            "avg_gap_ms": avg_gap_ms,
            "max_gap_ms": max_gap_ms,
            "corrupt_drops": self.corrupt_drops,
            "reconnect_count": self.reconnect_count,
            "motion_armed": self.motion_armed,
            "sensitivity": self.sensitivity,
            "threshold_pct": self.threshold_pct(),
            "motion_score": self.motion_score,
            "motion_history": list(self.motion_history),
            "suppressed": now < self.suppress_until,
            "recording": rec_active,
            "recording_mode": rec_mode,
            "recording_elapsed": rec_elapsed,
        }

    def start_manual_recording(self) -> bool:
        with self._rec_lock:
            if self._recording:
                return False
            self._recording = True
            self._rec_mode = "manual"
            self._rec_started_ts = time.time()
            self._rec_last_motion_ts = self._rec_started_ts
            self._rec_peak_score = self.motion_score
            self._rec_frames = [f for _, f in self._ring][-max(1, self.fps) :]
            self._rec_thumb = self._rec_frames[-1] if self._rec_frames else self._latest_frame
        self.storage.add_event("record", "手动开始录像")
        return True

    def stop_manual_recording(self) -> bool:
        payload = None
        with self._rec_lock:
            if not self._recording:
                return False
            payload = self._pop_recording_locked()
        if payload:
            self._spawn_finalize(*payload)
        return True

    def _pop_recording_locked(self) -> tuple[str, float, float, float, list[bytes], bytes | None]:
        mode = self._rec_mode
        started = self._rec_started_ts
        duration = max(0.5, time.time() - started)
        peak = self._rec_peak_score
        frames = list(self._rec_frames)
        thumb = self._rec_thumb
        self._recording = False
        self._rec_frames.clear()
        self._rec_thumb = None
        return mode, started, duration, peak, frames, thumb

    def _publish(self, frame: bytes) -> None:
        now = time.time()
        if now < self._corrupt_until:
            self.corrupt_drops += 1
            return
        self.last_frame_ts = now
        self.connected = True
        if self.enable_motion:
            if self._disconnect_notified:
                downtime = max(1, int(now - self._disconnected_at))
                self._disconnect_notified = False
                if self.notifier is not None:
                    self.notifier.notify(
                        "reconnect",
                        "摄像头已重连恢复",
                        f"视频流 ({self.name}) 已恢复正常（中断约 {downtime} 秒）",
                    )
            self._had_connected = True
        with self._stats_lock:
            self._frame_stats.append((now, len(frame)))
        with self._cond:
            self._latest_frame = frame
            self._frame_seq += 1
            self._cond.notify_all()

        if self.enable_motion:
            self._ring.append((now, frame))
            finalize_args = None
            with self._rec_lock:
                if self._recording:
                    if not self._rec_thumb:
                        self._rec_thumb = frame
                    self._rec_frames.append(frame)
                    elapsed = now - self._rec_started_ts
                    if (self._rec_mode == "motion" and (now - self._rec_last_motion_ts) >= self.postroll_sec) or elapsed >= self.max_clip_sec:
                        finalize_args = self._pop_recording_locked()
            if finalize_args:
                self._spawn_finalize(*finalize_args)

    def _record_sec_motion(self, ts: float, score: float) -> None:
        sec = int(ts)
        with self._sec_lock:
            if score > self._sec_motion.get(sec, -1.0):
                self._sec_motion[sec] = score
            while len(self._sec_motion) > 900:
                self._sec_motion.popitem(last=False)

    def _handle_gray_frame(self, gray: bytes) -> None:
        now = time.time()
        if now < self.suppress_until:
            self._prev_gray = gray
            self._consec_hits = 0
            self.motion_score = 0.0
            self.motion_history.append(0.0)
            self._record_sec_motion(now, 0.0)
            return

        if self._prev_gray is None:
            self._prev_gray = gray
            return

        changed = sum(1 for a, b in zip(self._prev_gray, gray) if abs(a - b) > 20)
        self._prev_gray = gray
        score = round((changed / GRAY_FRAME_BYTES) * 100.0, 2)
        self.motion_score = score
        self.motion_history.append(score)
        self._record_sec_motion(now, score)

        if not self.motion_armed:
            self._consec_hits = 0
            return

        if score >= self.threshold_pct():
            self._consec_hits += 1
        else:
            self._consec_hits = 0

        if self._consec_hits >= 2:
            started_new = False
            with self._rec_lock:
                if self._recording:
                    self._rec_last_motion_ts = now
                    if score > self._rec_peak_score:
                        self._rec_peak_score = score
                else:
                    self._recording = True
                    self._rec_mode = "motion"
                    self._rec_started_ts = now
                    self._rec_last_motion_ts = now
                    self._rec_peak_score = score
                    self._rec_frames = [f for _, f in self._ring]
                    self._rec_thumb = self._rec_frames[-1] if self._rec_frames else self._latest_frame
                    started_new = True
            if started_new:
                self.storage.add_event(
                    "motion",
                    f"侦测到画面移动 (变化 {score:.1f}%)，正在录制...",
                    meta={"score": score},
                )
                if self.notifier is not None:
                    self.notifier.notify(
                        "motion",
                        "侦测到画面移动",
                        f"画面变化 {score:.1f}%，已自动开始录制告警短片。",
                    )

    def _spawn_finalize(
        self,
        mode: str,
        started_ts: float,
        duration: float,
        peak_score: float,
        frames: list[bytes],
        thumb: bytes | None,
    ) -> None:
        threading.Thread(
            target=self._encode_clip,
            args=(mode, started_ts, duration, peak_score, frames, thumb),
            daemon=True,
        ).start()

    def _encode_clip(
        self,
        mode: str,
        started_ts: float,
        duration: float,
        peak_score: float,
        frames: list[bytes],
        thumb: bytes | None,
    ) -> None:
        if len(frames) < 4:
            return
        stamp = datetime.datetime.fromtimestamp(started_ts).strftime("%Y%m%d_%H%M%S")
        prefix = "motion" if mode == "motion" else "manual"
        video_name = f"{prefix}_{stamp}.mp4"
        thumb_name = f"{prefix}_{stamp}.jpg"
        video_path = self.storage.recordings_dir / video_name
        thumb_path = self.storage.snapshots_dir / thumb_name
        # Keep thumbnails alongside recordings too for uniform deletion
        rec_thumb_path = self.storage.recordings_dir / thumb_name

        if thumb:
            rec_thumb_path.write_bytes(thumb)

        est_fps = max(4, min(15, round(len(frames) / max(1.0, duration))))
        maxrate = max(300, int(self.record_maxrate_kbps))
        bufsize = maxrate * 2
        res_tag = "1080p" if self.name == "stream1" else "480p"
        cmd = [
            self.ffmpeg_bin,
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "image2pipe",
            "-vcodec",
            "mjpeg",
            "-framerate",
            str(est_fps),
            "-i",
            "pipe:0",
            "-vf",
            "scale=trunc(iw/2)*2:trunc(ih/2)*2",
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            str(self.record_crf),
            "-g",
            "16",
            "-maxrate",
            f"{maxrate}k",
            "-bufsize",
            f"{bufsize}k",
            "-pix_fmt",
            "yuv420p",
            "-movflags",
            "+faststart",
            str(video_path),
        ]
        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
            assert proc.stdin is not None
            for frame in frames:
                proc.stdin.write(frame)
            proc.stdin.close()
            stderr_out = proc.stderr.read().decode("utf-8", "ignore") if proc.stderr else ""
            rc = proc.wait(timeout=45)
            if rc != 0 or not video_path.is_file():
                self.storage.add_event("system", f"录像编码失败 ({video_name}): {stderr_out[:120]}")
                return
            size_kb = round(video_path.stat().st_size / 1024, 1)
            real_dur = round(len(frames) / est_fps, 1)
            if mode == "motion":
                msg = f"移动录像已保存 [{res_tag}] ({real_dur:.1f}s · {size_kb} KB · 峰值 {peak_score:.1f}%)"
                cat = "motion"
            else:
                msg = f"手动录像已保存 [{res_tag}] ({real_dur:.1f}s · {size_kb} KB)"
                cat = "record"
            self.storage.add_event(
                cat,
                msg,
                media_type="video",
                media_file=video_name,
                thumb_file=thumb_name if rec_thumb_path.is_file() else None,
                duration_sec=real_dur,
                meta={"size_kb": size_kb, "peak_score": peak_score, "frames": len(frames)},
            )
            rotated = self.storage.enforce_storage_quota()
            if rotated:
                self.storage.add_event(
                    "system", f"已触发存储轮替清理 {len(rotated)} 个旧录像/截图文件"
                )
        except Exception as exc:
            self.storage.add_event("system", f"保存录像异常: {exc}")

    def _commit_continuous_segment(
        self,
        staged_path: Path,
        start_ts: float,
        end_ts: float,
        dur: float,
        fps: int,
        kbps: int,
    ) -> None:
        if not staged_path.is_file():
            return
        size_bytes = staged_path.stat().st_size
        if size_bytes < 2048 or dur < 0.5:
            staged_path.unlink(missing_ok=True)
            return
        date_str = datetime.datetime.fromtimestamp(start_ts).strftime("%Y-%m-%d")
        day_dir = self.storage.continuous_dir / date_str
        day_dir.mkdir(parents=True, exist_ok=True)
        dest_path = day_dir / staged_path.name
        shutil.move(str(staged_path), str(dest_path))

        sec_start = int(start_ts)
        sec_end = max(sec_start, int(end_ts))
        with self._sec_lock:
            scores = [round(self._sec_motion.get(s, 0.0), 1) for s in range(sec_start, sec_end + 1)]

        self.storage.add_continuous_segment(
            date_str=date_str,
            file_name=dest_path.name,
            start_ts=start_ts,
            end_ts=end_ts,
            duration_sec=dur,
            size_bytes=dest_path.stat().st_size,
            fps=fps,
            bitrate_kbps=kbps,
            scores=scores,
            motion_threshold=self.threshold_pct(),
        )
        self.storage.enforce_continuous_quota(
            days=self.full_replay_days,
            max_gb=self.full_replay_max_gb,
            min_free_gb=self.full_replay_min_free_gb,
        )

    def _read_segment_pipe(self, seg_r_fd: int, fps: int, kbps: int) -> None:
        with os.fdopen(seg_r_fd, "r", encoding="utf-8", errors="ignore") as pipe:
            for raw_line in pipe:
                line = raw_line.strip()
                if not line:
                    continue
                parts = line.split(",")
                if len(parts) < 3:
                    continue
                fname = Path(parts[0].strip()).name
                try:
                    dur = max(0.5, float(parts[2]) - float(parts[1]))
                except ValueError:
                    continue
                end_ts = time.time()
                start_ts = end_ts - dur
                staged = self.storage.continuous_staging_dir / fname
                try:
                    self._commit_continuous_segment(staged, start_ts, end_ts, dur, fps, kbps)
                except Exception as exc:
                    print(f"[{self.name}] segment commit error ({fname}): {exc}", file=sys.stderr)

    def rescue_staging_segments(self) -> None:
        """Index valid orphaned staging files or remove corrupt incomplete fragments on startup."""
        ffprobe_bin = str(Path(self.ffmpeg_bin).with_name("ffprobe"))
        if not os.path.isfile(ffprobe_bin):
            ffprobe_bin = shutil.which("ffprobe") or "ffprobe"
        for p in sorted(self.storage.continuous_staging_dir.glob("*.mp4")):
            try:
                out = subprocess.check_output(
                    [
                        ffprobe_bin,
                        "-v",
                        "error",
                        "-show_entries",
                        "format=duration",
                        "-of",
                        "default=noprint_wrappers=1:nokey=1",
                        str(p),
                    ],
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                ).decode().strip()
                dur = float(out)
                if dur < 1.0:
                    p.unlink(missing_ok=True)
                    continue
                end_ts = p.stat().st_mtime
                start_ts = end_ts - dur
                self._commit_continuous_segment(
                    p, start_ts, end_ts, dur, self.full_replay_fps, self.full_replay_bitrate_kbps
                )
            except Exception:
                p.unlink(missing_ok=True)

    def _read_gray_pipe(self, r_fd: int) -> None:
        buf = bytearray()
        with os.fdopen(r_fd, "rb", buffering=0) as pipe:
            while not self._stop.is_set():
                chunk = pipe.read(GRAY_FRAME_BYTES)
                if not chunk:
                    break
                buf.extend(chunk)
                while len(buf) >= GRAY_FRAME_BYTES:
                    frame = bytes(buf[:GRAY_FRAME_BYTES])
                    del buf[:GRAY_FRAME_BYTES]
                    self._handle_gray_frame(frame)

    def _read_stderr(self, pipe) -> None:
        corrupt_tokens = (
            "corrupt decoded frame",
            "no start code",
            "decoding error",
            "error during demuxing",
        )
        try:
            for raw_line in iter(pipe.readline, b""):
                line = raw_line.decode("utf-8", "ignore").strip()
                if not line:
                    continue
                low = line.lower()
                if any(tok in low for tok in corrupt_tokens):
                    self._corrupt_until = time.time() + 0.5
                print(f"[{self.name}] {line}", file=sys.stderr)
        except Exception:
            pass

    def _run(self) -> None:
        while not self._stop.is_set():
            if self.on_demand and not self._is_needed():
                self._wake.wait(timeout=1.0)
                self._wake.clear()
                continue

            r_fd = None
            w_fd = None
            seg_r_fd = None
            seg_w_fd = None
            gray_thread = None
            seg_thread = None
            err_thread = None
            idle_watcher = None
            try:
                if self.enable_motion:
                    r_fd, w_fd = os.pipe()
                    pass_list = [w_fd]
                    cmd = [
                        self.ffmpeg_bin,
                        "-hide_banner",
                        "-loglevel",
                        "warning",
                        "-fflags",
                        "+discardcorrupt",
                        "-analyzeduration",
                        "1200000",
                        "-probesize",
                        "524288",
                        "-rtsp_transport",
                        "tcp",
                        "-timeout",
                        "25000000",
                        "-i",
                        self.rtsp_url,
                        "-an",
                        "-map",
                        "0:v:0",
                        "-f",
                        "mjpeg",
                        "-q:v",
                        str(self.quality),
                        "-r",
                        str(self.fps),
                        "pipe:1",
                        "-map",
                        "0:v:0",
                        "-vf",
                        f"scale={GRAY_W}:{GRAY_H},format=gray",
                        "-f",
                        "rawvideo",
                        "-r",
                        str(self.fps),
                        f"pipe:{w_fd}",
                    ]
                    fr_fps = self.full_replay_fps
                    fr_kbps = self.full_replay_bitrate_kbps
                    if self.full_replay_enabled:
                        self._full_replay_seq += 1
                        seg_r_fd, seg_w_fd = os.pipe()
                        pass_list.append(seg_w_fd)
                        self.storage.continuous_staging_dir.mkdir(parents=True, exist_ok=True)
                        seg_pattern = str(
                            self.storage.continuous_staging_dir / f"c{self._full_replay_seq}_%Y%m%d_%H%M%S.mp4"
                        )
                        cmd.extend(
                            [
                                "-map",
                                "0:v:0",
                                "-r",
                                str(fr_fps),
                                "-c:v",
                                "h264_videotoolbox",
                                "-b:v",
                                f"{fr_kbps}k",
                                "-maxrate",
                                f"{int(fr_kbps * 1.35)}k",
                                "-bufsize",
                                f"{fr_kbps * 2}k",
                                "-pix_fmt",
                                "yuv420p",
                                "-color_range",
                                "tv",
                                "-g",
                                str(max(6, fr_fps * 2)),
                                "-f",
                                "segment",
                                "-segment_time",
                                "60",
                                "-segment_atclocktime",
                                "1",
                                "-segment_format",
                                "mp4",
                                "-segment_format_options",
                                "movflags=+faststart",
                                "-reset_timestamps",
                                "1",
                                "-strftime",
                                "1",
                                "-segment_list",
                                f"pipe:{seg_w_fd}",
                                "-segment_list_type",
                                "csv",
                                seg_pattern,
                            ]
                        )
                    self._proc = subprocess.Popen(
                        cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        pass_fds=tuple(pass_list),
                        bufsize=0,
                    )
                    os.close(w_fd)
                    w_fd = None
                    gray_thread = threading.Thread(
                        target=self._read_gray_pipe, args=(r_fd,), daemon=True
                    )
                    gray_thread.start()
                    r_fd = None
                    if seg_w_fd is not None and seg_r_fd is not None:
                        os.close(seg_w_fd)
                        seg_w_fd = None
                        seg_thread = threading.Thread(
                            target=self._read_segment_pipe, args=(seg_r_fd, fr_fps, fr_kbps), daemon=True
                        )
                        seg_thread.start()
                        seg_r_fd = None
                else:
                    cmd = [
                        self.ffmpeg_bin,
                        "-hide_banner",
                        "-loglevel",
                        "warning",
                        "-fflags",
                        "+discardcorrupt",
                        "-analyzeduration",
                        "1200000",
                        "-probesize",
                        "524288",
                        "-rtsp_transport",
                        "tcp",
                        "-timeout",
                        "25000000",
                        "-i",
                        self.rtsp_url,
                        "-an",
                        "-f",
                        "mjpeg",
                        "-q:v",
                        str(self.quality),
                        "-r",
                        str(self.fps),
                        "pipe:1",
                    ]
                    self._proc = subprocess.Popen(
                        cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        bufsize=0,
                    )

                if self._proc.stderr is not None:
                    err_thread = threading.Thread(
                        target=self._read_stderr, args=(self._proc.stderr,), daemon=True
                    )
                    err_thread.start()

                if self.on_demand:
                    proc_ref = self._proc

                    def _watch_idle() -> None:
                        while not self._stop.is_set() and proc_ref.poll() is None:
                            if not self._is_needed():
                                proc_ref.terminate()
                                break
                            time.sleep(1.0)

                    idle_watcher = threading.Thread(target=_watch_idle, daemon=True)
                    idle_watcher.start()

                assert self._proc.stdout is not None
                buf = bytearray()
                while not self._stop.is_set():
                    chunk = self._proc.stdout.read(65536)
                    if not chunk:
                        break
                    buf.extend(chunk)
                    while True:
                        start = buf.find(b"\xff\xd8")
                        if start == -1:
                            if len(buf) > 1048576:
                                buf.clear()
                            break
                        if start > 0:
                            del buf[:start]
                        end = buf.find(b"\xff\xd9", 2)
                        if end == -1:
                            break
                        frame = bytes(buf[: end + 2])
                        del buf[: end + 2]
                        self._publish(frame)
            except OSError as exc:
                print(f"[warn:{self.name}] ffmpeg error: {exc}", file=sys.stderr)
            finally:
                self.connected = False
                if (
                    self.enable_motion
                    and self._had_connected
                    and not self._stop.is_set()
                    and not self._disconnect_notified
                ):
                    self._disconnect_notified = True
                    self._disconnected_at = time.time()
                    if self.notifier is not None:
                        self.notifier.notify(
                            "disconnect",
                            "摄像头连接中断",
                            f"主监控视频流 ({self.name}) 已断开，正在尝试自动重连...",
                        )
                if self.on_demand:
                    with self._cond:
                        self._latest_frame = None
                if w_fd is not None:
                    os.close(w_fd)
                if r_fd is not None:
                    os.close(r_fd)
                if seg_w_fd is not None:
                    os.close(seg_w_fd)
                if seg_r_fd is not None:
                    os.close(seg_r_fd)
                if self._proc and self._proc.poll() is None:
                    self._proc.terminate()
                    try:
                        self._proc.wait(timeout=1.5)
                    except subprocess.TimeoutExpired:
                        self._proc.kill()
                self._proc = None
                if gray_thread is not None:
                    gray_thread.join(timeout=2.0)
                if seg_thread is not None:
                    seg_thread.join(timeout=3.0)
                if err_thread is not None:
                    err_thread.join(timeout=1.0)

            if not self._stop.is_set() and (not self.on_demand or self._is_needed()):
                self.reconnect_count += 1
                time.sleep(1.5)


def _detect_default_iface() -> str:
    try:
        out = subprocess.check_output(
            ["route", "-n", "get", "default"],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2,
        )
        m = re.search(r"interface:\s*(\S+)", out)
        if m:
            return m.group(1)
    except Exception:
        pass
    return "en0"


class NetworkTelemetry:
    """Periodically probes camera and gateway LAN RTT, jitter, and packet loss."""

    def __init__(self, host: str, gateway: str = "192.168.1.1") -> None:
        self.host = host
        self.gateway = gateway
        self.loss_pct: float | None = None
        self.rtt_ms: float | None = None
        self.rtt_min_ms: float | None = None
        self.rtt_max_ms: float | None = None
        self.rtt_jitter_ms: float | None = None
        self.router_loss_pct: float | None = None
        self.router_rtt_ms: float | None = None
        self.loss_history: collections.deque[float] = collections.deque([0.0] * 20, maxlen=20)
        self.rtt_history: collections.deque[float] = collections.deque([0.0] * 20, maxlen=20)
        self.updated_at = 0.0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def snapshot(self) -> dict:
        return {
            "host": self.host,
            "gateway": self.gateway,
            "loss_pct": self.loss_pct,
            "rtt_ms": self.rtt_ms,
            "rtt_min_ms": self.rtt_min_ms,
            "rtt_max_ms": self.rtt_max_ms,
            "rtt_jitter_ms": self.rtt_jitter_ms,
            "router_loss_pct": self.router_loss_pct,
            "router_rtt_ms": self.router_rtt_ms,
            "loss_history": list(self.loss_history),
            "rtt_history": list(self.rtt_history),
            "updated_at": self.updated_at,
        }

    def _probe(self, target: str, count: int) -> tuple[float | None, float | None, float | None, float | None, float | None]:
        res = subprocess.run(
            ["ping", "-c", str(count), "-i", "0.2", "-W", "1000", target],
            capture_output=True,
            text=True,
            timeout=6,
        )
        out = res.stdout
        m_loss = re.search(r"([0-9.]+)%\s+packet loss", out)
        m_rtt = re.search(r"=\s*([0-9.]+)/([0-9.]+)/([0-9.]+)/([0-9.]+)", out)
        loss = float(m_loss.group(1)) if m_loss else None
        if m_rtt:
            return loss, float(m_rtt.group(2)), float(m_rtt.group(1)), float(m_rtt.group(3)), float(m_rtt.group(4))
        return loss, None, None, None, None

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                loss, avg, rmin, rmax, jit = self._probe(self.host, 4)
                if loss is not None:
                    self.loss_pct = loss
                    self.loss_history.append(loss)
                if avg is not None:
                    self.rtt_ms = avg
                    self.rtt_min_ms = rmin
                    self.rtt_max_ms = rmax
                    self.rtt_jitter_ms = jit
                    self.rtt_history.append(avg)
                rloss, ravg, _, _, _ = self._probe(self.gateway, 3)
                if rloss is not None:
                    self.router_loss_pct = rloss
                if ravg is not None:
                    self.router_rtt_ms = ravg
                self.updated_at = time.time()
            except Exception:
                pass
            self._stop.wait(10.0)


class SystemMetrics:
    """Samples process-tree CPU/RAM and Wi-Fi NIC throughput every 3 seconds."""

    def __init__(self, iface: str = "") -> None:
        self.iface = iface.strip() or _detect_default_iface()
        self.root_pid = os.getpid()
        self.cpu_pct = 0.0
        self.mem_mb = 0.0
        self.procs = 1
        self.nic_rx_kbps = 0.0
        self.nic_tx_kbps = 0.0
        self._last_net: tuple[float, int, int] | None = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def snapshot(self) -> dict:
        return {
            "cpu_pct": self.cpu_pct,
            "mem_mb": self.mem_mb,
            "procs": self.procs,
            "nic_rx_kbps": self.nic_rx_kbps,
            "nic_tx_kbps": self.nic_tx_kbps,
        }

    def _sample_ps(self) -> None:
        res = subprocess.run(
            ["ps", "-Ao", "pid,ppid,%cpu,rss"],
            capture_output=True,
            text=True,
            timeout=3,
        )
        cpu = 0.0
        rss_kb = 0
        count = 0
        for line in res.stdout.splitlines()[1:]:
            parts = line.split()
            if len(parts) < 4:
                continue
            try:
                pid, ppid = int(parts[0]), int(parts[1])
                if pid == self.root_pid or ppid == self.root_pid:
                    cpu += float(parts[2])
                    rss_kb += int(parts[3])
                    count += 1
            except ValueError:
                continue
        if count > 0:
            self.cpu_pct = round(cpu, 1)
            self.mem_mb = round(rss_kb / 1024.0, 1)
            self.procs = count

    def _sample_net(self) -> None:
        res = subprocess.run(
            ["netstat", "-ibn"],
            capture_output=True,
            text=True,
            timeout=3,
        )
        now = time.time()
        for line in res.stdout.splitlines():
            parts = line.split()
            if len(parts) >= 10 and parts[0] == self.iface and "<Link#" in parts[2]:
                try:
                    ibytes = int(parts[6])
                    obytes = int(parts[9])
                except ValueError:
                    continue
                if self._last_net is not None:
                    prev_t, prev_in, prev_out = self._last_net
                    dt = max(0.5, now - prev_t)
                    self.nic_rx_kbps = round(max(0, ibytes - prev_in) / dt / 1024.0, 1)
                    self.nic_tx_kbps = round(max(0, obytes - prev_out) / dt / 1024.0, 1)
                self._last_net = (now, ibytes, obytes)
                break

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._sample_ps()
                self._sample_net()
            except Exception:
                pass
            self._stop.wait(3.0)


class WifiHealer:
    """Performs a safe 3s ZTE MAC soft-kick to recover wedged camera Wi-Fi without touching router RF."""

    def __init__(
        self,
        get_motion_hub,
        storage: MonitorStorage,
        router_ip: str = "192.168.1.1",
        router_pwd: str = "",
        cam_mac: str = "",
        cam_name: str = "IPC",
        notifier=None,
    ) -> None:
        self.get_motion_hub = get_motion_hub
        self.storage = storage
        self.router_ip = router_ip
        self.router_pwd = router_pwd
        self.cam_mac = cam_mac
        self.cam_name = cam_name
        self.notifier = notifier
        self.auto_heal = True
        self.outage_sec = 45
        self.last_kick_ts = 0.0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._watchdog_loop, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def kick_camera(self, reason: str = "手动触发无线重连") -> dict:
        if not self.router_pwd or not self.cam_mac:
            return {"ok": False, "error": "未配置 ROUTER_PASSWORD 或 CAM_MAC，无法执行无线踢线重连"}
        if not self._lock.acquire(blocking=False):
            return {"ok": False, "error": "正在执行重连，请稍候"}
        try:
            cj = http.cookiejar.CookieJar()
            op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
            sha = lambda s: hashlib.sha256(s.encode("utf-8")).hexdigest().upper()
            hdr = {"Referer": f"http://{self.router_ip}/index.html"}

            ld = json.loads(
                op.open(
                    urllib.request.Request(
                        f"http://{self.router_ip}/goform/goform_get_cmd_process?isTest=false&cmd=LD",
                        headers=hdr,
                    ),
                    timeout=5,
                )
                .read()
                .decode()
            )["LD"]
            h2 = sha(sha(self.router_pwd) + ld)
            op.open(
                urllib.request.Request(
                    f"http://{self.router_ip}/goform/goform_set_cmd_process",
                    data=urllib.parse.urlencode(
                        {"isTest": "false", "goformId": "LOGIN", "password": h2}
                    ).encode(),
                    headers=hdr,
                ),
                timeout=5,
            ).read()

            info = json.loads(
                op.open(
                    urllib.request.Request(
                        f"http://{self.router_ip}/goform/goform_get_cmd_process?isTest=false&multi_data=1&cmd=Language,cr_version,wa_inner_version",
                        headers=hdr,
                    ),
                    timeout=5,
                )
                .read()
                .decode()
            )
            rd0 = info.get("wa_inner_version", "")
            rd1 = info.get("cr_version", "")

            def get_ad() -> str:
                rd = json.loads(
                    op.open(
                        urllib.request.Request(
                            f"http://{self.router_ip}/goform/goform_get_cmd_process?isTest=false&cmd=RD",
                            headers=hdr,
                        ),
                        timeout=5,
                    )
                    .read()
                    .decode()
                )["RD"]
                return sha(sha(rd0 + rd1) + rd)

            acl = json.loads(
                op.open(
                    urllib.request.Request(
                        f"http://{self.router_ip}/goform/goform_get_cmd_process?isTest=false&cmd=queryDeviceAccessControlList",
                        headers=hdr,
                    ),
                    timeout=5,
                )
                .read()
                .decode()
            )
            orig_mac = acl.get("BlackMacList", "")
            orig_name = acl.get("BlackNameList", "")
            acl_mode = acl.get("AclMode", "2")

            if self.cam_mac not in orig_mac:
                kick_payload = {
                    "isTest": "false",
                    "goformId": "setDeviceAccessControlList",
                    "AclMode": acl_mode,
                    "WhiteMacList": "",
                    "BlackMacList": orig_mac + self.cam_mac + ";",
                    "WhiteNameList": "",
                    "BlackNameList": orig_name + self.cam_name + ";",
                    "AD": get_ad(),
                }
                op.open(
                    urllib.request.Request(
                        f"http://{self.router_ip}/goform/goform_set_cmd_process",
                        data=urllib.parse.urlencode(kick_payload).encode(),
                        headers=hdr,
                    ),
                    timeout=5,
                ).read()
                time.sleep(3.0)

            restore_payload = {
                "isTest": "false",
                "goformId": "setDeviceAccessControlList",
                "AclMode": acl_mode,
                "WhiteMacList": "",
                "BlackMacList": orig_mac,
                "WhiteNameList": "",
                "BlackNameList": orig_name,
                "AD": get_ad(),
            }
            res = (
                op.open(
                    urllib.request.Request(
                        f"http://{self.router_ip}/goform/goform_set_cmd_process",
                        data=urllib.parse.urlencode(restore_payload).encode(),
                        headers=hdr,
                    ),
                    timeout=5,
                )
                .read()
                .decode()
            )
            self.last_kick_ts = time.time()
            self.get_motion_hub().suppress_motion(5.0)
            self.storage.add_event("system", f"{reason}，已触发 3 秒无线软重连 ({res})")
            if self.notifier is not None:
                self.notifier.notify(
                    "disconnect",
                    "已触发无线软重连",
                    f"{reason}，已自动踢线重连摄像头 ({res})。",
                )
            return {"ok": True, "result": res}
        except Exception as exc:
            self.storage.add_event("system", f"无线软重连失败: {exc}")
            return {"ok": False, "error": str(exc)}
        finally:
            self._lock.release()

    def _watchdog_loop(self) -> None:
        started_at = time.time()
        while not self._stop.is_set():
            self._stop.wait(10.0)
            if not self.auto_heal or not self.router_pwd or not self.cam_mac or self._stop.is_set():
                continue
            now = time.time()
            ref_ts = max(started_at, self.get_motion_hub().last_frame_ts)
            if (now - ref_ts) >= self.outage_sec and (now - self.last_kick_ts) >= 300.0:
                self.kick_camera(reason=f"检测到画面中断超 {self.outage_sec} 秒")


def export_continuous_clip(
    ffmpeg_bin: str, storage: MonitorStorage, start_ts: float, end_ts: float
) -> dict:
    """Concatenate and stream-copy a requested continuous replay time window into a downloadable MP4."""
    if end_ts <= start_ts:
        raise ValueError("结束时间必须晚于开始时间")
    if end_ts - start_ts > 1800.0:
        raise ValueError("单次导出区间最长支持 30 分钟")
    segs = storage.get_continuous_segments_in_range(start_ts, end_ts)
    if not segs:
        raise ValueError("所选时间范围内暂无连续录像片段")

    storage.exports_dir.mkdir(parents=True, exist_ok=True)
    stamp_s = datetime.datetime.fromtimestamp(start_ts).strftime("%Y%m%d_%H%M%S")
    stamp_e = datetime.datetime.fromtimestamp(end_ts).strftime("%H%M%S")
    out_name = f"clip_{stamp_s}_{stamp_e}.mp4"
    out_path = storage.exports_dir / out_name
    list_path = storage.exports_dir / f"concat_{int(time.time() * 1000)}.txt"

    lines = []
    for s in segs:
        escaped = s["path"].replace("'", "'\\''")
        lines.append(f"file '{escaped}'")
    list_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    first_start = float(segs[0]["start_ts"])
    eff_start = max(start_ts, first_start)
    offset = max(0.0, eff_start - first_start)
    span = max(1.0, end_ts - eff_start)

    cmd = [
        ffmpeg_bin,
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
        "-ss",
        f"{offset:.2f}",
        "-t",
        f"{span:.2f}",
        "-c:v",
        "copy",
        "-avoid_negative_ts",
        "make_zero",
        "-movflags",
        "+faststart",
        str(out_path),
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=45)
        if res.returncode != 0 or not out_path.is_file():
            raise RuntimeError(res.stderr.strip() or "ffmpeg 导出失败")
        size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
        return {
            "file": out_name,
            "url": f"/media/exports/{out_name}",
            "size_mb": size_mb,
            "segments": len(segs),
            "duration_sec": round(span, 1),
        }
    finally:
        list_path.unlink(missing_ok=True)
