from __future__ import annotations

import unittest

from wipcam_bridge.crypto import (
    build_auth_response_token,
    derive_session_key,
    encrypt_ioctrl_message,
    decrypt_ioctrl_message,
)
from wipcam_bridge.pppp import build_lan_search, build_punch, build_punch_to, build_ready


class GatewayCryptoTests(unittest.TestCase):
    def test_auth_response_matches_synthetic_vector(self) -> None:
        challenge = bytes(range(16))
        token = build_auth_response_token("synthetic-auth-code", challenge)
        self.assertEqual(token.hex(), "328d5ad670e7328a04555b22c544cff5")

    def test_session_key_derivation_matches_synthetic_vector(self) -> None:
        auth_ok = bytes(range(16, 32))
        session_key = derive_session_key("synthetic-auth-code", auth_ok)
        self.assertEqual(session_key.hex(), "ca0474a8499f89540050ad5fbb689bcb")

    def test_build_f140_matches_expected_local_target(self) -> None:
        packet = build_punch_to("192.0.2.40", 12688)
        self.assertEqual(
            packet.hex(),
            "f140001000029031280200c00000000000000000",
        )

    def test_build_lan_search_matches_app_capture(self) -> None:
        self.assertEqual(build_lan_search().hex(), "f1300000")

    def test_build_f141_matches_synthetic_vector(self) -> None:
        packet = build_punch("TEST-000001-CAM01")
        self.assertEqual(
            packet.hex(),
            "f141001454455354000000000000000143414d3031000000",
        )

    def test_build_f141_encodes_the_full_did_serial(self) -> None:
        self.assertEqual(
            build_punch("TEST-000002-CAM02").hex(),
            "f141001454455354000000000000000243414d3032000000",
        )

    def test_build_f142_matches_synthetic_vector(self) -> None:
        packet = build_ready("TEST-000001-CAM01")
        self.assertEqual(
            packet.hex(),
            "f142001454455354000000000000000143414d3031000000",
        )

    def test_encrypt_decrypt_ioctrl_roundtrip(self) -> None:
        session_key = bytes.fromhex("9a10a30f6d627577946ebf35559d9017")
        app = encrypt_ioctrl_message(1, bytes.fromhex("0000000000000000"), session_key, xor_key=0x0E)
        message = decrypt_ioctrl_message(app, session_key)
        self.assertEqual(message.ioctrl_type, 1)
        self.assertEqual(message.body.hex(), "0000000000000000")
        self.assertEqual(message.xor_key, 0x0E)


if __name__ == "__main__":
    unittest.main()
