from __future__ import annotations

import unittest

from wipcam_bridge.recovery import _send_line


class FakeSocket:
    def __init__(self) -> None:
        self.sent = bytearray()

    def sendall(self, payload: bytes) -> None:
        self.sent.extend(payload)


class RecoveryTests(unittest.TestCase):
    def test_send_line_uses_telnet_crlf_line_ending(self) -> None:
        sock = FakeSocket()

        _send_line(sock, "reboot")  # type: ignore[arg-type]

        self.assertEqual(bytes(sock.sent), b"reboot\r\n")
