from __future__ import annotations

import unittest

from wipcam_bridge.video_quality import (
    MAPPED_PERSISTENT_QUALITIES,
    mapped_persistent_quality,
)


class PersistentVideoQualityTests(unittest.TestCase):
    def test_gmapp2_quality_mapping_is_complete(self) -> None:
        self.assertEqual(
            [quality.value for quality in MAPPED_PERSISTENT_QUALITIES],
            [2, 4, 6, 5],
        )
        self.assertEqual(
            {
                quality.value: (
                    quality.main.width,
                    quality.main.height,
                    quality.main.fps,
                    quality.main.bitrate_kbps,
                    quality.sub.width,
                    quality.sub.height,
                    quality.sub.fps,
                    quality.sub.bitrate_kbps,
                )
                for quality in MAPPED_PERSISTENT_QUALITIES
            },
            {
                2: (1280, 720, 20, 1536, 640, 480, 20, 256),
                4: (1280, 720, 20, 1536, 640, 480, 20, 768),
                6: (1280, 720, 20, 1536, 640, 480, 20, 768),
                5: (1280, 720, 10, 1024, 640, 480, 20, 256),
            },
        )

        with self.assertRaisesRegex(ValueError, "2, 4, 6, 5"):
            mapped_persistent_quality(3)


if __name__ == "__main__":
    unittest.main()
