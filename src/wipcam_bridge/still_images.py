from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Callable
from typing import Protocol
from urllib.parse import quote


class StillImageError(RuntimeError):
    pass


class StillImageSource(Protocol):
    async def capture(self, stream_key: str) -> bytes: ...


class FfmpegStillImages:
    """Capture a fresh JPEG from a locally published MediaMTX stream."""

    def __init__(
        self,
        *,
        rtsp_port: int,
        username: str | None = None,
        password: str | None = None,
        timeout: float = 8.0,
        runner: Callable[
            ..., subprocess.CompletedProcess[bytes]
        ] = subprocess.run,
    ) -> None:
        self.rtsp_port = rtsp_port
        self.username = username
        self.password = password
        self.timeout = timeout
        self.runner = runner

    def _source_url(self, stream_key: str) -> str:
        credentials = ""
        if self.username is not None and self.password is not None:
            credentials = (
                f"{quote(self.username, safe='')}:"
                f"{quote(self.password, safe='')}@"
            )
        return (
            f"rtsp://{credentials}127.0.0.1:{self.rtsp_port}/"
            f"{quote(stream_key, safe='')}"
        )

    async def capture(self, stream_key: str) -> bytes:
        source_url = self._source_url(stream_key)
        command = [
            "ffmpeg",
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-rtsp_transport",
            "tcp",
            "-rw_timeout",
            str(int(self.timeout * 1_000_000)),
            "-i",
            source_url,
            "-map",
            "0:v:0",
            "-frames:v",
            "1",
            "-f",
            "image2pipe",
            "-c:v",
            "mjpeg",
        ]
        try:
            completed = await asyncio.to_thread(
                self.runner,
                command,
                capture_output=True,
                timeout=self.timeout,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise StillImageError("still image capture failed") from exc

        if completed.returncode != 0 or not completed.stdout:
            detail = completed.stderr.decode("utf-8", errors="replace").strip()
            if source_url:
                detail = detail.replace(source_url, "<RTSP stream>")
            if self.password:
                detail = detail.replace(self.password, "<redacted>")
                detail = detail.replace(
                    quote(self.password, safe=""),
                    "<redacted>",
                )
            detail = detail[-500:] if detail else "ffmpeg produced no image"
            raise StillImageError(f"still image capture failed: {detail}")
        return completed.stdout
