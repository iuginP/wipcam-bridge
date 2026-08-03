from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor

from wipcam_bridge.camera_runtime import LowStreamConfig
from wipcam_bridge.publisher import DualRtspPublisher, FfmpegRtspPublisher


@unittest.skipUnless(
    os.environ.get("WIPCAM_RUN_MEDIAMTX_INTEGRATION") == "1",
    "requires the Docker MediaMTX integration environment",
)
class DualStreamMediaMtxTests(unittest.TestCase):
    def test_one_source_publishes_high_and_low_with_failure_isolation(
        self,
    ) -> None:
        stream_key = f"dual-{uuid.uuid4().hex[:10]}"
        high_url = f"rtsp://127.0.0.1:8554/{stream_key}"
        low_url = f"{high_url}-sub"
        source = subprocess.run(
            [
                "ffmpeg",
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                "smptebars=size=1280x720:rate=15",
                "-t",
                "2",
                "-an",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-tune",
                "zerolatency",
                "-x264-params",
                "keyint=15:repeat-headers=1",
                "-f",
                "h264",
                "pipe:1",
            ],
            check=True,
            stdout=subprocess.PIPE,
            timeout=15,
        ).stdout
        high = FfmpegRtspPublisher(high_url, ffmpeg_log_level="fatal")
        low = FfmpegRtspPublisher(
            low_url,
            ffmpeg_log_level="fatal",
            low_stream=LowStreamConfig(),
        )
        publisher = DualRtspPublisher(high=high, low=low)
        stop = threading.Event()

        def feed() -> None:
            while not stop.is_set():
                for offset in range(0, len(source), 4096):
                    publisher.write(source[offset : offset + 4096])
                    # Pace the elementary stream close to real time so this
                    # exercises publishing rather than the overflow policy.
                    time.sleep(0.2)
                    if stop.is_set():
                        return

        def probe(url: str) -> dict[str, object]:
            result = subprocess.run(
                [
                    "ffprobe",
                    "-v",
                    "error",
                    "-rtsp_transport",
                    "tcp",
                    "-show_entries",
                    "stream=codec_name,width,height",
                    "-of",
                    "json",
                    url,
                ],
                check=True,
                stdout=subprocess.PIPE,
                timeout=15,
                text=True,
            )
            return json.loads(result.stdout)["streams"][0]

        feeder = threading.Thread(target=feed, daemon=True)
        feeder.start()
        try:
            time.sleep(2)
            with ThreadPoolExecutor(max_workers=2) as executor:
                high_result = executor.submit(probe, high_url)
                low_result = executor.submit(probe, low_url)
                self.assertEqual(
                    high_result.result(),
                    {"codec_name": "h264", "width": 1280, "height": 720},
                )
                self.assertEqual(
                    low_result.result(),
                    {"codec_name": "h264", "width": 640, "height": 360},
                )

            assert low.process is not None
            low.process.kill()
            low.process.wait(timeout=3)
            self.assertEqual(
                probe(high_url),
                {"codec_name": "h264", "width": 1280, "height": 720},
            )

            assert high.process is not None
            high.process.kill()
            high.process.wait(timeout=3)
            self.assertEqual(
                probe(low_url),
                {"codec_name": "h264", "width": 640, "height": 360},
            )
        finally:
            stop.set()
            feeder.join(timeout=3)
            publisher.stop()


if __name__ == "__main__":
    unittest.main()
