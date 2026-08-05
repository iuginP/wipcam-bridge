from __future__ import annotations

import asyncio
import subprocess
import time
from collections.abc import Callable
from typing import Protocol
from urllib.parse import quote


class StillImageError(RuntimeError):
    pass


class StillImageSource(Protocol):
    async def capture(self, stream_key: str) -> bytes: ...


class CachedStillImages:
    """Coalesce captures and briefly reuse a recently generated image."""

    def __init__(
        self,
        source: StillImageSource,
        *,
        max_age_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_age_seconds <= 0:
            raise ValueError("still image cache age must be positive")
        self.source = source
        self.max_age_seconds = max_age_seconds
        self.clock = clock
        self._entries: dict[str, tuple[float, bytes]] = {}
        self._in_flight: dict[str, asyncio.Task[bytes]] = {}

    def _fresh(self, stream_key: str) -> bytes | None:
        entry = self._entries.get(stream_key)
        if entry is None:
            return None
        captured_at, content = entry
        if self.clock() - captured_at >= self.max_age_seconds:
            return None
        return content

    async def capture(self, stream_key: str) -> bytes:
        if (content := self._fresh(stream_key)) is not None:
            return content
        task = self._in_flight.get(stream_key)
        if task is None:
            task = asyncio.create_task(self._capture(stream_key))
            self._in_flight[stream_key] = task
        try:
            return await asyncio.shield(task)
        finally:
            if task.done() and self._in_flight.get(stream_key) is task:
                del self._in_flight[stream_key]

    async def _capture(self, stream_key: str) -> bytes:
        content = await self.source.capture(stream_key)
        self._entries[stream_key] = (self.clock(), content)
        return content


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
            "pipe:1",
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
