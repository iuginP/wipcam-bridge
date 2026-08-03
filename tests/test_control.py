from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from wipcam_bridge.camera_runtime import GatewayRuntimeConfig
from wipcam_bridge.control import (
    ControlSession,
    build_security_code_change_body,
    encode_security_code_field,
)
from wipcam_bridge.crypto import decrypt_ioctrl_message, encrypt_ioctrl_message
from wipcam_bridge.pppp import iter_app_stream_messages


def make_control_session(tmp_path: Path, *, new_security_code: str | None) -> ControlSession:
    del tmp_path
    runtime = GatewayRuntimeConfig(
        did="TEST-000001-CAM01",
        security_code="old-test-code",
        camera_ip="192.0.2.151",
        local_ip="192.0.2.131",
        local_port=12688,
        broadcast_ip="255.255.255.255",
        publish_url=None,
        rendezvous_enabled=True,
        rendezvous_bind_ip="0.0.0.0",
        rendezvous_port=32100,
        lan_rendezvous_enabled=True,
        status_interval=0.0,
        run_seconds=20.0,
        stream_stall_seconds=0.0,
    )
    return ControlSession(
        runtime,
        new_security_code=new_security_code,
    )


class ControlTests(unittest.TestCase):
    def test_security_code_change_body_uses_fixed_width_fields(self) -> None:
        body = build_security_code_change_body("old-test-code", "new-test-code")

        self.assertEqual(len(body), 64)
        self.assertEqual(body[:32], b"old-test-code" + (b"\x00" * 19))
        self.assertEqual(body[32:], b"new-test-code" + (b"\x00" * 19))
        self.assertEqual(
            body.hex(),
            "6f6c642d746573742d636f646500000000000000000000000000000000000000"
            "6e65772d746573742d636f646500000000000000000000000000000000000000",
        )

    def test_security_code_field_rejects_empty_or_too_long(self) -> None:
        with self.assertRaises(ValueError):
            encode_security_code_field("")
        with self.assertRaises(ValueError):
            encode_security_code_field("1" * 17)

    def test_control_validation_waits_for_devinfo_response(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_control_session(Path(tmp), new_security_code=None)
            session.session_key = bytes.fromhex("b63f7216c20a0c40acba2fc4d6d3d885")
            sent: list[bytes] = []
            closed: list[bool] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]
            session.close_peer = lambda: closed.append(True)  # type: ignore[method-assign]

            session.send_startup_ioctrls()

            startup_types = [
                decrypt_ioctrl_message(message.raw, session.session_key).ioctrl_type
                for message in iter_app_stream_messages(sent[0])
            ]
            self.assertEqual(startup_types, [17, 53])
            self.assertFalse(session.completed)

            session.handle_channel0(
                encrypt_ioctrl_message(
                    18,
                    bytes.fromhex("0001000100000000"),
                    session.session_key,
                    xor_key=0x44,
                )
            )
            devinfo_req = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[1])[0].raw,
                session.session_key,
            )
            self.assertEqual(devinfo_req.ioctrl_type, 5)
            self.assertFalse(session.completed)

            session.handle_channel0(
                encrypt_ioctrl_message(
                    6,
                    bytes.fromhex(
                        "474d41505000000000000000000000004a535700000000000000000000000000"
                    ),
                    session.session_key,
                    xor_key=0x44,
                )
            )

            self.assertTrue(session.completed)
            self.assertEqual(session.result_detail, "authenticated and devinfo verified")
            self.assertEqual(closed, [True])

    def test_pin_change_is_sent_after_devinfo_response(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_control_session(Path(tmp), new_security_code="new-test-code")
            session.session_key = bytes.fromhex("b63f7216c20a0c40acba2fc4d6d3d885")
            sent: list[bytes] = []
            closed: list[bool] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]
            session.close_peer = lambda: closed.append(True)  # type: ignore[method-assign]

            session.send_startup_ioctrls()
            session.handle_channel0(
                encrypt_ioctrl_message(
                    18,
                    bytes.fromhex("0001000100000000"),
                    session.session_key,
                    xor_key=0x44,
                )
            )
            session.handle_channel0(
                encrypt_ioctrl_message(
                    6,
                    bytes.fromhex(
                        "474d41505000000000000000000000004a535700000000000000000000000000"
                    ),
                    session.session_key,
                    xor_key=0x44,
                )
            )

            change_req = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[2])[0].raw,
                session.session_key,
            )
            self.assertEqual(change_req.ioctrl_type, 21)
            self.assertEqual(change_req.xor_key, 0x0E)
            self.assertEqual(change_req.body, build_security_code_change_body("old-test-code", "new-test-code"))
            self.assertFalse(session.completed)

            session.handle_channel0(
                encrypt_ioctrl_message(
                    22,
                    bytes.fromhex("0000000000000000"),
                    session.session_key,
                    xor_key=0x03,
                )
            )

            self.assertFalse(session.completed)
            self.assertTrue(session.changed)
            self.assertTrue(session.waiting_for_first_video)
            self.assertEqual(session.result_detail, "security code changed; waiting for first video")
            self.assertEqual(closed, [])

            session.pending_video_start_at = time.monotonic() - 1.0
            session.maybe_send_pending_video_start()
            video_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[3])[0].raw,
                session.session_key,
            )
            self.assertEqual(video_start.ioctrl_type, 1)
            self.assertEqual(video_start.xor_key, 0x0E)
            self.assertEqual(video_start.body, bytes(8))

            session.stats["video_packets"] = 1
            session.maybe_complete_first_time_setup()
            self.assertTrue(session.completed)
            self.assertEqual(session.result_detail, "security code changed and first video verified")
            self.assertEqual(closed, [True])


if __name__ == "__main__":
    unittest.main()
