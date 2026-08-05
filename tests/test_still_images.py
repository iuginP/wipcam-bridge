from __future__ import annotations

import asyncio
import subprocess
import unittest

from wipcam_bridge.still_images import FfmpegStillImages, StillImageError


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
        self.assertEqual(command[-6:], ["-frames:v", "1", "-f", "image2pipe", "-c:v", "mjpeg"])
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


if __name__ == "__main__":
    unittest.main()
