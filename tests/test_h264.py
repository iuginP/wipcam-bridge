from __future__ import annotations

import unittest

from wipcam_bridge.h264 import FrameCadence, StreamHealth, parse_sps_resolution


class H264Tests(unittest.TestCase):
    def test_frame_cadence_reports_observed_fps_gap_and_age(self) -> None:
        cadence = FrameCadence(window_seconds=2.0)

        for observed_at in (10.0, 10.1, 10.2, 10.5):
            cadence.observe(observed_at)

        snapshot = cadence.snapshot(10.55)

        self.assertEqual(snapshot.sample_count, 4)
        self.assertAlmostEqual(snapshot.fps or 0.0, 6.0)
        self.assertAlmostEqual(snapshot.max_gap_ms or 0.0, 300.0)
        self.assertAlmostEqual(snapshot.frame_age_ms or 0.0, 50.0)

    def test_parse_camera_sps_resolution(self) -> None:
        sps = bytes.fromhex("6742001ee901407b5c48005265c00cdfe600d8810940")

        self.assertEqual(parse_sps_resolution(sps), (640, 480))

    def test_stream_health_records_resolution_from_annex_b_sps(self) -> None:
        health = StreamHealth()

        health.observe(
            bytes.fromhex("000000016742001ee901407b5c48005265c00cdfe600d8810940")
            + bytes.fromhex("0000000168ce3152")
            + bytes.fromhex("00000001658884")
        )

        self.assertTrue(health.ready)
        self.assertEqual(health.width, 640)
        self.assertEqual(health.height, 480)


if __name__ == "__main__":
    unittest.main()
