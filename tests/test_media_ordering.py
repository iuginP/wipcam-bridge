from __future__ import annotations

import unittest

from wipcam_bridge.media_ordering import MediaPacketOrder


class MediaPacketOrderTests(unittest.TestCase):
    def test_expired_gap_discards_unsafe_fragments_and_resumes_after_them(
        self,
    ) -> None:
        order = MediaPacketOrder()

        self.assertEqual(
            order.receive(10, b"first", observed_at=1.0).payloads,
            (b"first",),
        )
        self.assertEqual(
            order.receive(12, b"unsafe", observed_at=1.01).payloads,
            (),
        )

        expired = order.expire_gap(now=1.21, max_age=0.15)

        assert expired is not None
        self.assertEqual(expired.skipped_packets, 1)
        self.assertEqual(expired.discarded_packets, 1)
        self.assertEqual(
            order.receive(13, b"recovery", observed_at=1.22).payloads,
            (b"recovery",),
        )
