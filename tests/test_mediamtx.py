from __future__ import annotations

import json
import unittest
from urllib.error import HTTPError

from wipcam_bridge.mediamtx import MediaMtxClient, MediaPathStatus


class MediaMtxClientTests(unittest.TestCase):
    def test_reachability_uses_bounded_path_listing(self) -> None:
        requested: list[str] = []

        def http_get(url: str, timeout: float) -> bytes:
            del timeout
            requested.append(url)
            return b'{"items":[],"itemCount":0}'

        MediaMtxClient(
            "http://127.0.0.1:9997",
            http_get=http_get,
        ).reachable()

        self.assertEqual(
            requested,
            [
                "http://127.0.0.1:9997/v3/paths/list"
                "?page=0&itemsPerPage=1"
            ],
        )

    def test_missing_dynamic_path_is_reported_as_offline(self) -> None:
        def http_get(url: str, timeout: float) -> bytes:
            del timeout
            raise HTTPError(url, 404, "not found", {}, None)

        status = MediaMtxClient(
            "http://127.0.0.1:9997",
            http_get=http_get,
        ).path_status("removed-camera")

        self.assertEqual(
            status,
            MediaPathStatus(stream_key="removed-camera", online=False),
        )

    def test_online_path_status_includes_source_and_track_metadata(self) -> None:
        requested: list[tuple[str, float]] = []

        def http_get(url: str, timeout: float) -> bytes:
            requested.append((url, timeout))
            return json.dumps(
                {
                    "name": "front-door",
                    "online": True,
                    "source": {"type": "rtspSession", "id": "publisher-1"},
                    "tracks2": [
                        {
                            "codec": "H264",
                            "codecProps": {
                                "width": 1920,
                                "height": 1080,
                            },
                        },
                        {"codec": "MPEG-4 Audio", "codecProps": {}},
                    ],
                }
            ).encode()

        client = MediaMtxClient(
            "http://127.0.0.1:9997",
            timeout=0.75,
            http_get=http_get,
        )

        status = client.path_status("front-door")

        self.assertEqual(
            status,
            MediaPathStatus(
                stream_key="front-door",
                online=True,
                source_type="rtspSession",
                video_codec="H264",
                width=1920,
                height=1080,
                audio_codec="MPEG-4 Audio",
            ),
        )
        self.assertEqual(
            requested,
            [
                (
                    "http://127.0.0.1:9997/v3/paths/get/front-door",
                    0.75,
                )
            ],
        )


if __name__ == "__main__":
    unittest.main()
