from __future__ import annotations

import unittest

from wipcam_bridge.wai import WAI0_REQUEST, parse_wai1


class WaiTests(unittest.TestCase):
    def test_wai0_matches_capture(self) -> None:
        self.assertEqual(
            WAI0_REQUEST.hex(),
            "574149300020000000000000000000000000000000000000a89eb6cf00000000",
        )

    def test_parse_synthetic_wai1_payload(self) -> None:
        did = "TEST-000001-CAM01"
        label = "synthetic-camera"
        payload = (
            b"WAI1"
            + b"\x00\x7c\x00\x00"
            + bytes(8)
            + did.encode("ascii").ljust(32, b"\x00")
            + label.encode("ascii").ljust(64, b"\x00")
            + bytes(12)
        )
        response = parse_wai1(
            payload,
            source_ip="192.0.2.10",
            source_port=54027,
        )
        self.assertEqual(response.did, did)
        self.assertEqual(response.label, label)
        self.assertEqual(response.payload_length, 124)
        self.assertEqual(response.source_ip, "192.0.2.10")
        self.assertEqual(response.source_port, 54027)


if __name__ == "__main__":
    unittest.main()
