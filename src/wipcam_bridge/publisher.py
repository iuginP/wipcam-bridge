from __future__ import annotations

import os
import subprocess
import time
from typing import Protocol

from .camera_runtime import LowStreamConfig
from .h264 import iter_annex_b_nalus


VIDEO_PIPE_BUFFER_LIMIT = 4 * 1024 * 1024
BOOTSTRAP_VIDEO_MAX_BYTES = 1024 * 1024


class StreamPublisher(Protocol):
    def write(self, payload: bytes) -> None: ...
    def write_audio(self, payload: bytes) -> None: ...
    def is_running(self) -> bool: ...
    def stop(self) -> None: ...


class FfmpegRtspPublisher:
    def __init__(
        self,
        publish_url: str,
        *,
        enable_audio: bool = False,
        audio_format: str = "s16le",
        audio_sample_rate: int = 8000,
        audio_channels: int = 1,
        audio_codec: str = "aac",
        audio_bitrate: str = "32k",
        ffmpeg_log_level: str = "error",
        low_stream: LowStreamConfig | None = None,
    ) -> None:
        if low_stream is not None and enable_audio:
            raise ValueError("low stream publishing does not support audio")
        self.publish_url = publish_url
        self.enable_audio = enable_audio
        self.audio_format = audio_format
        self.audio_sample_rate = audio_sample_rate
        self.audio_channels = audio_channels
        self.audio_codec = audio_codec
        self.audio_bitrate = audio_bitrate
        self.ffmpeg_log_level = ffmpeg_log_level
        self.low_stream = low_stream
        self.process: subprocess.Popen[bytes] | None = None
        self.last_start_attempt = 0.0
        self.audio_write_fd: int | None = None
        self.pending_video = bytearray()
        self.bootstrap_video: bytes | None = None
        self.needs_bootstrap = False

    def _build_command(self, audio_read_fd: int | None = None) -> list[str]:
        command = [
            "ffmpeg",
            "-hide_banner",
            "-loglevel",
            self.ffmpeg_log_level,
            "-fflags",
            "+genpts",
            "-analyzeduration",
            "0",
            "-probesize",
            "32768",
            "-f",
            "h264",
            "-framerate",
            "25",
            "-use_wallclock_as_timestamps",
            "1",
            "-i",
            "pipe:0",
        ]
        if self.low_stream is not None:
            low = self.low_stream
            video_filter = (
                f"scale={low.width}:{low.height}:"
                "force_original_aspect_ratio=decrease,"
                f"pad={low.width}:{low.height}:(ow-iw)/2:(oh-ih)/2,"
                f"fps={low.fps}"
            )
            command.extend([
                "-an",
                "-vf",
                video_filter,
                "-c:v",
                "libx264",
                "-preset",
                low.preset,
                "-tune",
                "zerolatency",
                "-b:v",
                low.bitrate,
                "-maxrate",
                low.bitrate,
                "-bufsize",
                f"{int(low.bitrate[:-1]) * 2}k",
                "-g",
                str(low.fps * 2),
            ])
        elif self.enable_audio:
            if audio_read_fd is None:
                raise ValueError("audio_read_fd is required when audio publishing is enabled")
            command.extend([
                "-f",
                self.audio_format,
                "-ar",
                str(self.audio_sample_rate),
                "-ac",
                str(self.audio_channels),
                "-i",
                f"pipe:{audio_read_fd}",
                "-map",
                "0:v:0",
                "-map",
                "1:a:0",
                "-c:v",
                "copy",
                "-c:a",
                self.audio_codec,
            ])
            if self.audio_bitrate:
                command.extend(["-b:a", self.audio_bitrate])
        else:
            command.extend([
                "-an",
                "-c:v",
                "copy",
            ])
        command.extend([
            "-rtsp_transport",
            "tcp",
            "-muxdelay",
            "0",
            "-muxpreload",
            "0",
            "-f",
            "rtsp",
            self.publish_url,
        ])
        return command

    def _close_audio_pipe(self) -> None:
        if self.audio_write_fd is None:
            return
        try:
            os.close(self.audio_write_fd)
        except OSError:
            pass
        self.audio_write_fd = None

    def _reset_process(self) -> None:
        if self.process is None:
            self._close_audio_pipe()
            self.pending_video.clear()
            return
        try:
            if self.process.stdin is not None:
                self.process.stdin.close()
        except OSError:
            pass
        self._close_audio_pipe()
        self.pending_video.clear()
        try:
            self.process.terminate()
        except OSError:
            pass
        try:
            self.process.wait(timeout=1)
        except Exception:
            try:
                self.process.kill()
            except OSError:
                pass
        self.process = None

    def start(self) -> None:
        if self.process is not None and self.process.poll() is None:
            return
        now = time.monotonic()
        if now - self.last_start_attempt < 1.0:
            return
        self.last_start_attempt = now
        if self.process is not None:
            self._reset_process()
        audio_read_fd = None
        pass_fds: tuple[int, ...] = ()
        try:
            if self.enable_audio:
                audio_read_fd, self.audio_write_fd = os.pipe()
                os.set_blocking(self.audio_write_fd, False)
                pass_fds = (audio_read_fd,)
            command = self._build_command(audio_read_fd)
            self.process = subprocess.Popen(command, stdin=subprocess.PIPE, pass_fds=pass_fds)
            if self.process.stdin is not None:
                os.set_blocking(self.process.stdin.fileno(), False)
            self.needs_bootstrap = True
        except Exception:
            self._reset_process()
            raise
        finally:
            if audio_read_fd is not None:
                try:
                    os.close(audio_read_fd)
                except OSError:
                    pass

    def write(self, payload: bytes) -> None:
        payload_is_bootstrap = self._remember_bootstrap(payload)
        if self.process is None or self.process.poll() is not None:
            self.start()
        if self.process is None or self.process.stdin is None:
            return
        if self.needs_bootstrap and self.bootstrap_video is not None:
            if not payload_is_bootstrap:
                payload = self.bootstrap_video + payload
            self.needs_bootstrap = False
        remaining_capacity = VIDEO_PIPE_BUFFER_LIMIT - len(self.pending_video)
        if remaining_capacity > 0:
            self.pending_video.extend(payload[:remaining_capacity])
        if not self.pending_video:
            return
        try:
            written = os.write(
                self.process.stdin.fileno(),
                self.pending_video,
            )
            del self.pending_video[:written]
        except BlockingIOError:
            return
        except BrokenPipeError:
            self._reset_process()
        except OSError:
            self._reset_process()

    def _remember_bootstrap(self, payload: bytes) -> bool:
        nal_types: set[int] = set()
        for nal in iter_annex_b_nalus(payload):
            if nal:
                nal_types.add(nal[0] & 0x1F)
        is_bootstrap = {5, 7, 8}.issubset(nal_types)
        if (
            is_bootstrap
            and self.bootstrap_video is None
            and len(payload) <= BOOTSTRAP_VIDEO_MAX_BYTES
        ):
            # Preserve the exact known-decodable byte sequence. Individual
            # camera NAL units can span UDP fragments, so slicing out SPS/PPS
            # from one fragment can create invalid codec extradata.
            self.bootstrap_video = bytes(payload)
        return is_bootstrap

    def write_audio(self, payload: bytes) -> None:
        if not self.enable_audio or not payload:
            return
        if self.process is None or self.process.poll() is not None:
            self.start()
        if self.process is None or self.process.poll() is not None or self.audio_write_fd is None:
            return
        try:
            os.write(self.audio_write_fd, payload)
        except BlockingIOError:
            # FFmpeg probes its video input before consuming the second audio
            # input. A blocking audio pipe can therefore stop the gateway from
            # feeding the video pipe that FFmpeg is waiting on. Dropping one
            # live audio packet is preferable to deadlocking both inputs.
            return
        except BrokenPipeError:
            self._reset_process()
        except OSError:
            self._reset_process()

    def is_running(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def stop(self) -> None:
        self._reset_process()


class DualRtspPublisher:
    """Fan one camera stream into independently supervised RTSP branches."""

    def __init__(
        self,
        *,
        high: StreamPublisher,
        low: StreamPublisher,
        low_enabled: bool = True,
    ) -> None:
        self.high = high
        self.low = low
        self.low_enabled = low_enabled
        self.low_waiting_for_bootstrap = False
        self.high_error: str | None = None
        self.low_error: str | None = None

    def write(self, payload: bytes) -> None:
        branches = [("high", self.high)]
        write_low = self.low_enabled
        if write_low and self.low_waiting_for_bootstrap:
            nal_types = {
                nal[0] & 0x1F
                for nal in iter_annex_b_nalus(payload)
                if nal
            }
            if {5, 7, 8}.issubset(nal_types):
                self.low_waiting_for_bootstrap = False
            else:
                write_low = False
        if write_low:
            branches.append(("low", self.low))
        for name, branch in branches:
            try:
                branch.write(payload)
            except Exception as exc:
                setattr(self, f"{name}_error", str(exc))
            else:
                setattr(self, f"{name}_error", None)

    def set_low_enabled(self, enabled: bool) -> None:
        if enabled == self.low_enabled:
            return
        self.low_enabled = enabled
        if enabled:
            self.low_waiting_for_bootstrap = True
            return
        self.low_waiting_for_bootstrap = False
        try:
            self.low.stop()
        except Exception as exc:
            self.low_error = str(exc)
        else:
            self.low_error = None

    def write_audio(self, payload: bytes) -> None:
        try:
            self.high.write_audio(payload)
        except Exception as exc:
            self.high_error = str(exc)

    def is_running(self) -> bool:
        return self.high.is_running()

    def low_is_running(self) -> bool:
        return self.low_enabled and self.low.is_running()

    def stop(self) -> None:
        for branch in (self.high, self.low):
            try:
                branch.stop()
            except Exception:
                pass
