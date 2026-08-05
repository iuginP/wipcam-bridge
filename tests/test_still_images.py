from __future__ import annotations

import asyncio
import subprocess
import unittest

from wipcam_bridge.still_images import (
    CachedStillImages,
    FfmpegStillImages,
    StillImageError,
)


class FfmpegStillImagesTests(unittest.TestCase):
    def test_capture_reads_one_jpeg_from_the_loopback_rtsp_stream(self) -> None:
        calls: list[tuple[list[str], dict[str, object]]] = []

        def run(command: list[str], **kwargs: object):
            calls.append((command, kwargs))
            return subprocess.CompletedProcess(
                command,
                0,
                stdout=b"\xff\xd8jpeg\xff\xd9",
                stderr=b"",
            )

        images = FfmpegStillImages(
            rtsp_port=8554,
            username="viewer@example.test",
            password="p:a/ss",
            runner=run,
        )

        image = asyncio.run(images.capture("front-door"))

        self.assertEqual(image, b"\xff\xd8jpeg\xff\xd9")
        command, kwargs = calls[0]
        self.assertIn(
            "rtsp://viewer%40example.test:p%3Aa%2Fss@127.0.0.1:8554/front-door",
            command,
        )
        self.assertEqual(
            command[-7:],
            [
                "-frames:v",
                "1",
                "-f",
                "image2pipe",
                "-c:v",
                "mjpeg",
                "pipe:1",
            ],
        )
        self.assertNotIn("-rw_timeout", command)
        self.assertEqual(kwargs["capture_output"], True)
        self.assertEqual(kwargs["check"], False)

    def test_capture_reports_ffmpeg_failure_without_leaking_credentials(self) -> None:
        def run(command: list[str], **kwargs: object):
            del kwargs
            return subprocess.CompletedProcess(
                command,
                1,
                stdout=b"",
                stderr=b"input failed",
            )

        images = FfmpegStillImages(
            rtsp_port=8554,
            username="viewer",
            password="secret",
            runner=run,
        )

        with self.assertRaisesRegex(StillImageError, "input failed") as raised:
            asyncio.run(images.capture("front-door"))

        self.assertNotIn("secret", str(raised.exception))


class CachedStillImagesTests(unittest.TestCase):
    def test_capture_is_reused_only_inside_the_freshness_window(self) -> None:
        class Source:
            def __init__(self) -> None:
                self.calls = 0

            async def capture(self, stream_key: str) -> bytes:
                self.calls += 1
                return f"{stream_key}-{self.calls}".encode()

        now = [10.0]
        source = Source()
        images = CachedStillImages(
            source,
            max_age_seconds=5.0,
            clock=lambda: now[0],
        )

        async def exercise() -> tuple[bytes, bytes, bytes]:
            first = await images.capture("front-door")
            now[0] = 14.9
            cached = await images.capture("front-door")
            now[0] = 15.0
            refreshed = await images.capture("front-door")
            return first, cached, refreshed

        first, cached, refreshed = asyncio.run(exercise())

        self.assertEqual(first, b"front-door-1")
        self.assertEqual(cached, first)
        self.assertEqual(refreshed, b"front-door-2")
        self.assertEqual(source.calls, 2)

    def test_concurrent_requests_share_one_capture(self) -> None:
        class BlockingSource:
            def __init__(self) -> None:
                self.calls = 0
                self.started = asyncio.Event()
                self.release = asyncio.Event()

            async def capture(self, stream_key: str) -> bytes:
                self.calls += 1
                self.started.set()
                await self.release.wait()
                return stream_key.encode()

        async def exercise() -> tuple[list[bytes], int]:
            source = BlockingSource()
            images = CachedStillImages(source, max_age_seconds=5.0)
            first = asyncio.create_task(images.capture("front-door"))
            await source.started.wait()
            second = asyncio.create_task(images.capture("front-door"))
            await asyncio.sleep(0)
            source.release.set()
            return list(await asyncio.gather(first, second)), source.calls

        results, calls = asyncio.run(exercise())

        self.assertEqual(results, [b"front-door", b"front-door"])
        self.assertEqual(calls, 1)

    def test_concurrent_requests_share_one_capture_failure(self) -> None:
        class FailingSource:
            def __init__(self) -> None:
                self.calls = 0
                self.started = asyncio.Event()
                self.release = asyncio.Event()

            async def capture(self, stream_key: str) -> bytes:
                del stream_key
                self.calls += 1
                self.started.set()
                await self.release.wait()
                raise StillImageError("camera offline")

        async def exercise() -> tuple[list[object], int]:
            source = FailingSource()
            images = CachedStillImages(source, max_age_seconds=5.0)
            first = asyncio.create_task(images.capture("front-door"))
            await source.started.wait()
            second = asyncio.create_task(images.capture("front-door"))
            await asyncio.sleep(0)
            source.release.set()
            results = await asyncio.gather(
                first,
                second,
                return_exceptions=True,
            )
            return list(results), source.calls

        results, calls = asyncio.run(exercise())

        self.assertEqual(calls, 1)
        self.assertEqual(
            [str(result) for result in results],
            ["camera offline", "camera offline"],
        )


if __name__ == "__main__":
    unittest.main()
