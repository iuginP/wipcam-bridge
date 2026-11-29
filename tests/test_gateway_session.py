from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, call, patch

from wipcam_bridge.camera_runtime import (
    GatewayEventKind,
    GatewayPhase,
    GatewayRuntimeConfig,
    LowStreamConfig,
)
from wipcam_bridge.crypto import (
    AUTH_TYPE_OK,
    AUTH_TYPE_REQ,
    build_auth_message,
    decrypt_ioctrl_message,
    encrypt_ioctrl_message,
)
from wipcam_bridge.gateway import GatewaySession
from wipcam_bridge.pppp import (
    MSG_DEV_LGN,
    MSG_HELLO,
    build_close,
    build_punch,
    build_pppp_packet,
    iter_app_stream_messages,
)


class BinarySink:
    def __init__(self) -> None:
        self.data = bytearray()

    def write(self, payload: bytes) -> int:
        self.data.extend(payload)
        return len(payload)

    def flush(self) -> None:
        return None


def make_runtime(**overrides: object) -> GatewayRuntimeConfig:
    runtime = GatewayRuntimeConfig(
        did="TEST-000000-CAMERA",
        security_code="fake-test-code",
        camera_ip="192.0.2.151",
        local_ip="192.0.2.131",
        local_port=12688,
        broadcast_ip="255.255.255.255",
        publish_url=None,
        rendezvous_enabled=False,
        lan_rendezvous_enabled=False,
        status_interval=0,
    )
    return replace(runtime, **overrides)


def make_session(tmp_path: Path, **overrides: object) -> GatewaySession:
    del tmp_path
    return GatewaySession(make_runtime(**overrides))


class GatewaySessionTests(unittest.TestCase):
    def test_gateway_session_accepts_in_memory_runtime_config(self) -> None:
        runtime = GatewayRuntimeConfig(
            did="TEST-000000-CAMERA",
            security_code="fake-test-code",
            camera_ip="192.0.2.10",
            local_ip="127.0.0.1",
            local_port=0,
        )

        session = GatewaySession(runtime)

        self.assertEqual(session.did, "TEST-000000-CAMERA")
        self.assertEqual(session.camera_ip, "192.0.2.10")
        self.assertEqual(session.local_ip, "127.0.0.1")
        self.assertEqual(session.local_port, 0)

    def test_default_quality_starts_with_the_substream_disabled(self) -> None:
        high = Mock()
        low = Mock()
        with (
            patch(
                "wipcam_bridge.gateway.FfmpegRtspPublisher",
                side_effect=[high, low],
            ),
            patch("wipcam_bridge.gateway.DualRtspPublisher") as dual,
        ):
            make_session(
                Path("."),
                video_profile="default",
                publish_url="rtsp://127.0.0.1:8554/front-door",
                low_publish_url="rtsp://127.0.0.1:8554/front-door-sub",
                low_stream=LowStreamConfig(),
            )

        dual.assert_called_once_with(
            high=high,
            low=low,
            low_enabled=False,
        )

    def test_open_and_close_emit_structured_lifecycle_status(self) -> None:
        events = []
        session = GatewaySession(
            make_runtime(local_ip="127.0.0.1", local_port=0),
            events.append,
        )
        udp_socket = Mock()

        with patch("wipcam_bridge.gateway.socket.socket", return_value=udp_socket):
            session.open()
            session.close()

        self.assertEqual(
            [
                event.phase
                for event in events
                if event.kind == GatewayEventKind.TRANSITION
            ],
            [
                GatewayPhase.STARTING,
                GatewayPhase.CONNECTING,
                GatewayPhase.STOPPING,
                GatewayPhase.STOPPED,
            ],
        )

    def test_authentication_and_media_emit_structured_status_transitions(self) -> None:
        events = []
        session = GatewaySession(make_runtime(), events.append)
        session.send_channel0 = Mock()  # type: ignore[method-assign]

        session.handle_auth_message(build_auth_message(AUTH_TYPE_REQ, bytes(16)))
        session.handle_auth_message(build_auth_message(AUTH_TYPE_OK, bytes(16)))
        session.handle_video_fragment(
            bytes.fromhex("000000016742001e0000000168ce315200000001658888")
        )

        self.assertEqual(
            [
                event.phase
                for event in events
                if event.kind == GatewayEventKind.TRANSITION
            ],
            [
                GatewayPhase.AUTHENTICATING,
                GatewayPhase.AUTHENTICATED,
                GatewayPhase.STREAMING,
            ],
        )

    def test_close_releases_sockets_files_and_ffmpeg_once(self) -> None:
        publisher = Mock()
        with patch("wipcam_bridge.gateway.FfmpegRtspPublisher", return_value=publisher):
            session = GatewaySession(
                make_runtime(publish_url="rtsp://127.0.0.1:8554/test-camera")
            )
        session.main_socket = Mock()
        session.rendezvous_socket = Mock()
        session.output_binary = Mock()
        session.audio_output_binary = Mock()

        session.close()
        session.close()

        publisher.stop.assert_called_once_with()
        session.main_socket.close.assert_called_once_with()
        session.rendezvous_socket.close.assert_called_once_with()
        session.output_binary.close.assert_called_once_with()
        session.audio_output_binary.close.assert_called_once_with()

    def test_close_notifies_an_authenticated_streaming_camera(self) -> None:
        session = GatewaySession(make_runtime())
        session.main_socket = Mock()
        session.peer_addr = ("192.0.2.151", 25113)
        session.session_key = bytes(range(16))
        session.video_start_sent = True

        session.close()

        sent = session.main_socket.sendto.call_args_list
        self.assertGreaterEqual(len(sent), 2)
        self.assertEqual(sent[-1].args, (build_close(), session.peer_addr))

    def test_run_cleans_up_when_open_fails(self) -> None:
        main_socket = Mock()
        rendezvous_socket = Mock()
        rendezvous_socket.bind.side_effect = OSError("port unavailable")
        session = GatewaySession(
            make_runtime(
                local_ip="127.0.0.1",
                local_port=0,
                rendezvous_enabled=True,
                rendezvous_bind_ip="127.0.0.1",
                rendezvous_port=0,
            )
        )

        with patch(
            "wipcam_bridge.gateway.socket.socket",
            side_effect=[main_socket, rendezvous_socket],
        ):
            with self.assertRaisesRegex(OSError, "port unavailable"):
                session.run()

        main_socket.close.assert_called_once_with()
        rendezvous_socket.close.assert_called_once_with()

    def test_prequeued_worker_stop_avoids_opening_network_resources(self) -> None:
        events = []
        session = GatewaySession(make_runtime(), events.append)

        with patch(
            "wipcam_bridge.gateway.socket.socket",
            side_effect=AssertionError("socket should not be opened"),
        ):
            exit_code = session.run(stop_requested=lambda: True)

        self.assertEqual(exit_code, 0)
        transitions = [
            event.phase
            for event in events
            if event.kind == GatewayEventKind.TRANSITION
        ]
        self.assertEqual(
            transitions,
            [GatewayPhase.STOPPING, GatewayPhase.STOPPED],
        )

    def test_rendezvous_replies_preserve_observed_packet_bytes(self) -> None:
        session = GatewaySession(
            make_runtime(local_ip="192.0.2.131", local_port=12688)
        )
        session.main_socket = Mock()
        sender = ("192.0.2.151", 32100)

        session.handle_rendezvous(build_pppp_packet(MSG_HELLO), sender)
        session.handle_rendezvous(build_pppp_packet(MSG_DEV_LGN), sender)

        self.assertEqual(
            session.main_socket.sendto.call_args_list,
            [
                ((bytes.fromhex("f101001000029031830200c00000000000000000"), sender),),
                ((bytes.fromhex("f111000400000000"), sender),),
                ((bytes.fromhex("f140001000029031830200c00000000000000000"), sender),),
                ((bytes.fromhex("f140001000029031830200c00000000000000000"), sender),),
            ],
        )

    def test_gateway_session_does_not_acquire_a_process_global_logger(self) -> None:
        with patch(
            "wipcam_bridge.gateway.logging.getLogger",
            side_effect=AssertionError("engine requested global logger"),
        ):
            session = GatewaySession(make_runtime())

        self.assertEqual(session.current_phase, GatewayPhase.CREATED)

    def test_peer_close_transitions_a_streaming_session_back_to_connecting(self) -> None:
        events = []
        session = GatewaySession(make_runtime(), events.append)
        session.emit_status(GatewayPhase.STREAMING)

        session.handle_peer_packet(build_close(), ("192.0.2.151", 25113))

        transitions = [
            event.phase
            for event in events
            if event.kind == GatewayEventKind.TRANSITION
        ]
        self.assertEqual(
            transitions,
            [GatewayPhase.STREAMING, GatewayPhase.CONNECTING],
        )

    def test_camera_punch_receives_only_the_observed_punch_reply(self) -> None:
        """The camera, not the bridge, sends READY after the peer punch."""
        session = GatewaySession(make_runtime(did="TEST-000001-CAM01"))
        sent: list[tuple[bytes, tuple[str, int]]] = []
        session.send_main = lambda payload, target: sent.append((payload, target))  # type: ignore[method-assign]
        sender = ("192.0.2.151", 25113)

        session.handle_peer_packet(build_punch(session.did), sender)

        self.assertEqual(sent, [(build_punch(session.did), sender)])
        self.assertEqual(session.peer_addr, sender)

    def test_periodic_status_is_emitted_as_an_immutable_snapshot(self) -> None:
        events = []
        session = GatewaySession(make_runtime(status_interval=1.0), events.append)
        session.stats["video_packets"] = 7
        session.last_video_frame_at = 4.5
        session.publisher = Mock()
        session.publisher.is_running.return_value = True

        with patch("wipcam_bridge.gateway.time.monotonic", return_value=5.0):
            session.maybe_log_status()
        session.stats["video_packets"] = 8

        snapshots = [
            event for event in events if event.kind == GatewayEventKind.SNAPSHOT
        ]
        self.assertEqual(len(snapshots), 1)
        self.assertEqual(dict(snapshots[0].counters)["video_packets"], 7)
        self.assertEqual(snapshots[0].last_frame_at, 4.5)
        self.assertTrue(snapshots[0].publisher_running)

    def test_duplicate_video_index_is_not_emitted_twice(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            sink = BinarySink()
            session.output_binary = sink
            first_chunk = b"\x00" * 20 + bytes.fromhex(
                "000000016742001e0000000168ce315200000001658888"
            )
            retransmit_chunk = b"\x00" * 20 + b"duplicate-continuation"
            next_chunk = b"next-continuation"

            session.handle_channel1(10, first_chunk)
            session.handle_channel1(10, retransmit_chunk)
            session.handle_channel1(11, next_chunk)

            self.assertEqual(
                bytes(sink.data),
                first_chunk[20:] + next_chunk,
            )
            self.assertEqual(session.stats["video_packets"], 3)
            self.assertEqual(session.stats["video_duplicate_packets"], 1)
            self.assertEqual(session.stats["video_emitted_bytes"], len(first_chunk[20:]) + len(next_chunk))
            self.assertEqual(session.stats["sps"], 1)
            self.assertEqual(session.stats["pps"], 1)
            self.assertEqual(session.stats["idr"], 1)

    def test_channel1_demuxes_fragmented_video_app_stream(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            sink = BinarySink()
            session.output_binary = sink
            h264 = bytes.fromhex("000000016742001e0000000168ce315200000001658888")
            frame_header = b"\x00" * 16
            payload_size = len(frame_header) + len(h264)
            app_header = payload_size.to_bytes(3, "little") + b"\x02"
            first = app_header + frame_header + h264[:8]
            second = h264[8:]

            session.handle_channel1(10, first)
            self.assertEqual(bytes(sink.data), b"")
            session.handle_channel1(11, second)

            self.assertEqual(bytes(sink.data), h264)
            self.assertEqual(session.stats["video_packets"], 2)
            self.assertEqual(session.stats["video_emitted_bytes"], len(h264))
            self.assertEqual(session.stats["sps"], 1)
            self.assertEqual(session.stats["pps"], 1)
            self.assertEqual(session.stats["idr"], 1)

    def test_channel1_reorders_fragments_before_emitting_video(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            sink = BinarySink()
            session.output_binary = sink
            h264 = bytes.fromhex(
                "000000016742001e"
                "0000000168ce3152"
                "000000016588820026637f"
            )
            frame_header = b"\x00" * 16
            payload_size = len(frame_header) + len(h264)
            app_header = payload_size.to_bytes(3, "little") + b"\x02"
            first = app_header + frame_header + h264[:8]
            second = h264[8:16]
            third = h264[16:]

            session.handle_channel1(10, first)
            session.handle_channel1(12, third)
            session.handle_channel1(11, second)

            self.assertEqual(bytes(sink.data), h264)

    def test_expired_video_gap_waits_for_clean_bootstrap_before_resuming(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            sink = BinarySink()
            session.output_binary = sink
            publisher = Mock()
            publisher.is_running.return_value = True
            session.publisher = publisher
            session.publisher_started = True
            h264 = bytes.fromhex(
                "000000016742001e"
                "0000000168ce3152"
                "000000016588820026637f"
            )
            frame_header = b"\x00" * 16
            payload_size = len(frame_header) + len(h264)
            bootstrap = (
                payload_size.to_bytes(3, "little")
                + b"\x02"
                + frame_header
                + h264
            )

            with patch(
                "wipcam_bridge.gateway.time.monotonic",
                side_effect=[1.0, 1.0, 1.0, 1.01],
            ):
                session.handle_channel1(10, bootstrap)
                session.handle_channel1(12, b"unsafe continuation")
            session.maybe_expire_media_gaps(now=1.51)
            with patch(
                "wipcam_bridge.gateway.time.monotonic",
                side_effect=[1.22, 1.23, 1.23, 1.23],
            ):
                session.handle_channel1(13, b"more continuation")
                session.handle_channel1(14, bootstrap)

            self.assertEqual(bytes(sink.data), h264 + h264)
            self.assertEqual(session.stats["video_sequence_gaps"], 1)
            self.assertEqual(session.stats["video_missing_packets"], 1)
            self.assertEqual(session.stats["video_discarded_packets"], 1)
            publisher.stop.assert_called_once_with()

    def test_status_reports_completed_source_frame_cadence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            events = []
            session = GatewaySession(
                make_session(Path(tmp)).runtime,
                events.append,
            )
            h264 = bytes.fromhex("000000014101")
            frame_header = b"\x00" * 16
            payload_size = len(frame_header) + len(h264)
            app_message = (
                payload_size.to_bytes(3, "little")
                + b"\x02"
                + frame_header
                + h264
            )

            with patch(
                "wipcam_bridge.gateway.time.monotonic",
                side_effect=[
                    9.99,
                    10.0,
                    10.0,
                    10.09,
                    10.1,
                    10.1,
                    10.2,
                ],
            ):
                session.handle_channel1(10, app_message)
                session.handle_channel1(11, app_message)
                session.emit_status(GatewayPhase.CONNECTING, "cadence")

            self.assertAlmostEqual(events[-1].source_fps or 0.0, 10.0)
            self.assertAlmostEqual(
                events[-1].source_max_gap_ms or 0.0,
                100.0,
            )
            self.assertAlmostEqual(
                events[-1].source_frame_age_ms or 0.0,
                100.0,
            )

    def test_channel1_demuxes_audio_app_stream_to_audio_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            sink = BinarySink()
            session.audio_output_binary = sink
            pcm = b"\x01\x02\x03\x04\x05\x06"
            frame_header = b"\x11" * 16
            payload_size = len(frame_header) + len(pcm)
            app_message = payload_size.to_bytes(3, "little") + b"\x03" + frame_header + pcm

            session.handle_channel1(10, app_message)

            self.assertEqual(bytes(sink.data), pcm)
            self.assertEqual(session.stats["audio_packets"], 1)
            self.assertEqual(session.stats["audio_bytes"], len(pcm))
            self.assertEqual(session.stats["audio_emitted_bytes"], len(pcm))

    def test_channel1_order_routes_interleaved_audio_and_video(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            video_sink = BinarySink()
            audio_sink = BinarySink()
            session.output_binary = video_sink
            session.audio_output_binary = audio_sink
            pcm = b"\x01\x02\x03\x04\x05\x06"
            frame_header = b"\x11" * 16
            audio_size = len(frame_header) + len(pcm)
            audio_message = audio_size.to_bytes(3, "little") + b"\x03" + frame_header + pcm
            h264 = bytes.fromhex("000000016742001e0000000168ce315200000001658888")

            session.handle_channel1(10, audio_message)
            session.handle_channel1(11, h264)

            self.assertEqual(bytes(audio_sink.data), pcm)
            self.assertEqual(bytes(video_sink.data), h264)
            self.assertEqual(session.stats["audio_packets"], 1)
            self.assertEqual(session.stats["video_packets"], 1)
            self.assertEqual(session.stats["video_duplicate_packets"], 0)

    def test_audio_fragment_is_buffered_until_video_publisher_starts(self) -> None:
        class FakePublisher:
            def __init__(self) -> None:
                self.video = bytearray()
                self.audio = bytearray()

            def write(self, payload: bytes) -> None:
                self.video.extend(payload)

            def write_audio(self, payload: bytes) -> None:
                self.audio.extend(payload)

        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            publisher = FakePublisher()
            session.publisher = publisher  # type: ignore[assignment]
            pcm = b"\x01\x02\x03\x04\x05\x06"
            frame_header = b"\x11" * 16
            payload_size = len(frame_header) + len(pcm)
            app_message = payload_size.to_bytes(3, "little") + b"\x03" + frame_header + pcm

            session.handle_channel1(10, app_message)

            self.assertEqual(bytes(publisher.audio), b"")
            self.assertEqual(bytes(session.publisher_audio_buffer), pcm)

            h264 = bytes.fromhex("000000016742001e0000000168ce315200000001658888")
            session.handle_channel1(11, h264)

            self.assertEqual(bytes(publisher.video), h264)
            self.assertEqual(bytes(publisher.audio), pcm)
            self.assertEqual(bytes(session.publisher_audio_buffer), b"")

    def test_startup_sends_video_start_after_devinfo_response(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]

            session.send_startup_ioctrls()

            self.assertEqual(len(sent), 1)
            startup_messages = iter_app_stream_messages(sent[0])
            self.assertEqual(len(startup_messages), 2)
            startup_types = [
                decrypt_ioctrl_message(message.raw, session.session_key).ioctrl_type
                for message in startup_messages
            ]
            self.assertEqual(startup_types, [17, 53])

            onoff_response = encrypt_ioctrl_message(
                18,
                bytes.fromhex("0001000100000000"),
                session.session_key,
                xor_key=0x44,
            )
            session.handle_channel0(onoff_response)

            self.assertEqual(len(sent), 2)
            devinfo = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[1])[0].raw,
                session.session_key,
            )
            self.assertEqual(devinfo.ioctrl_type, 5)
            self.assertEqual(devinfo.xor_key, 0x1A)
            self.assertFalse(session.video_start_sent)

            devinfo_response = encrypt_ioctrl_message(
                6,
                bytes.fromhex(
                    "474d41505000000000000000000000004a535700000000000000000000000000"
                ),
                session.session_key,
                xor_key=0x44,
            )
            session.handle_channel0(devinfo_response)

            self.assertEqual(len(sent), 2)
            self.assertFalse(session.video_start_sent)
            self.assertGreater(session.pending_video_start_at, 0)

            session.pending_video_start_at = 0.0
            session.send_video_start()

            self.assertEqual(len(sent), 3)
            video_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[2])[0].raw,
                session.session_key,
            )
            self.assertEqual(video_start.ioctrl_type, 1)
            self.assertEqual(video_start.xor_key, 0x0E)
            self.assertEqual(video_start.body.hex(), "0000000000000000")
            self.assertTrue(session.video_start_sent)

    def test_audio_start_is_sent_after_video_stream_is_established_when_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), enable_audio=True)
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]

            session.send_video_start()

            self.assertEqual(len(sent), 1)
            video_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[0])[0].raw,
                session.session_key,
            )
            self.assertEqual(video_start.ioctrl_type, 1)
            self.assertFalse(session.audio_start_sent)

            session.handle_video_fragment(bytes.fromhex("000000016742001e0000000168ce315200000001658888"))

            self.assertEqual(len(sent), 2)
            audio_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[1])[0].raw,
                session.session_key,
            )
            self.assertEqual(audio_start.ioctrl_type, 3)
            self.assertEqual(audio_start.body, b"")
            self.assertTrue(session.audio_start_sent)

    def test_audio_output_path_requests_audio_start_after_video_stream_is_established(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), audio_output_path=Path(tmp) / "audio.raw")
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]

            session.send_video_start()
            session.handle_video_fragment(bytes.fromhex("000000016742001e0000000168ce315200000001658888"))

            audio_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[1])[0].raw,
                session.session_key,
            )
            self.assertEqual(audio_start.ioctrl_type, 3)

    def test_high_profile_video_start_payload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]
            session.send_video_start(profile="high")

            video_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[0])[0].raw,
                session.session_key,
            )
            self.assertEqual(video_start.ioctrl_type, 1)
            self.assertEqual(video_start.body.hex(), "0000000002000000")

    def test_persistent_quality_write_is_confirmed_before_stream_restart(
        self,
    ) -> None:
        results: list[tuple[str, bool, str]] = []
        with tempfile.TemporaryDirectory() as tmp:
            session = GatewaySession(
                make_runtime(stream_restart_delay=0.25),
                control_result_sink=lambda request_id, accepted, detail: (
                    results.append((request_id, accepted, detail))
                ),
            )
            session.session_key = bytes.fromhex(
                "58c6aac83226d5a7202cd33e49cdbe05"
            )
            session.video_start_sent = True
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]

            session.set_persistent_video_quality(4, request_id="quality-1")

            request = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[0])[0].raw,
                session.session_key,
            )
            self.assertEqual(request.ioctrl_type, 0x0017)
            self.assertEqual(request.body, bytes.fromhex("0001040000000000"))
            self.assertEqual(results, [])
            self.assertTrue(session.video_start_sent)

            response = encrypt_ioctrl_message(
                0x0018,
                bytes.fromhex("0001040000000000"),
                session.session_key,
                xor_key=0x44,
            )
            session.handle_channel0(response)

            self.assertEqual(
                results,
                [("quality-1", True, "persistent quality 4 confirmed")],
            )
            self.assertFalse(session.video_start_sent)
            self.assertGreater(session.pending_video_start_at, 0)

    def test_persistent_quality_mismatch_is_rejected_without_restart(
        self,
    ) -> None:
        results: list[tuple[str, bool, str]] = []
        session = GatewaySession(
            make_runtime(),
            control_result_sink=lambda request_id, accepted, detail: (
                results.append((request_id, accepted, detail))
            ),
        )
        session.pending_persistent_quality = ("quality-1", 4)
        session.video_start_sent = True

        session.handle_persistent_video_quality_response(
            bytes.fromhex("0001060000000000")
        )

        self.assertEqual(
            results,
            [
                (
                    "quality-1",
                    False,
                    "camera confirmed persistent quality 6, expected 4",
                )
            ],
        )
        self.assertTrue(session.video_start_sent)
        self.assertEqual(session.pending_video_start_at, 0)

    def test_select_profile_restarts_video_and_resets_observed_resolution(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            session.session_key = bytes.fromhex(
                "58c6aac83226d5a7202cd33e49cdbe05"
            )
            session.peer_addr = ("192.0.2.10", 20100)
            session.video_start_sent = True
            session.stream_health.width = 640
            session.stream_health.height = 480
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]

            session.select_video_profile("high")

            self.assertEqual(session.video_profile, "high")
            self.assertEqual(session.stats["video_profile_selector"], 2)
            self.assertIsNone(session.stream_health.width)
            self.assertIsNone(session.stream_health.height)
            self.assertGreater(session.pending_video_start_at, 0)

    def test_select_profile_toggles_the_substream_with_high_quality(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            publisher = Mock()
            session.publisher = publisher

            session.select_video_profile("high")
            session.select_video_profile("default")

            self.assertEqual(
                publisher.set_low_enabled.call_args_list,
                [call(True), call(False)],
            )

    def test_raw_video_profile_selector_overrides_profile(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            session.video_profile_selector = 7
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]
            session.send_video_start(profile="high")

            video_start = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[0])[0].raw,
                session.session_key,
            )
            self.assertEqual(video_start.body.hex(), "0000000007000000")

    def test_busy_response_marks_connection_full_without_retry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]

            busy_response = encrypt_ioctrl_message(
                101,
                bytes.fromhex("0403000000000000000000000000000000000000000000000000000000000000"),
                session.session_key,
                xor_key=0x44,
            )
            session.handle_channel0(busy_response)

            self.assertTrue(session.connection_full)
            self.assertEqual(session.stats["connection_full"], 1)
            self.assertEqual(sent, [])

    def test_busy_response_can_reboot_camera_when_rule_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), connection_full_action="reboot")
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            resets: list[str] = []
            session.reset_stream_session = resets.append  # type: ignore[method-assign]

            busy_response = encrypt_ioctrl_message(
                101,
                bytes.fromhex("0403000000000000000000000000000000000000000000000000000000000000"),
                session.session_key,
                xor_key=0x44,
            )
            with patch("wipcam_bridge.gateway.telnet_reboot_camera") as reboot:
                session.handle_channel0(busy_response)

            reboot.assert_called_once_with(
                "192.0.2.151",
                username="root",
                password=None,
                command="reboot",
                timeout=5.0,
            )
            self.assertEqual(session.stats["connection_full_recovery"], 1)
            self.assertEqual(session.stats["connection_full_recovery_failed"], 0)
            self.assertEqual(resets, ["camera reboot requested after connection-full response"])

    def test_connection_full_reboot_failure_is_recorded_without_reset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), connection_full_action="reboot")
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            resets: list[str] = []
            session.reset_stream_session = resets.append  # type: ignore[method-assign]

            busy_response = encrypt_ioctrl_message(
                101,
                bytes.fromhex("0403000000000000000000000000000000000000000000000000000000000000"),
                session.session_key,
                xor_key=0x44,
            )
            with patch("wipcam_bridge.gateway.telnet_reboot_camera", side_effect=OSError("offline")):
                session.handle_channel0(busy_response)

            self.assertEqual(session.stats["connection_full_recovery"], 1)
            self.assertEqual(session.stats["connection_full_recovery_failed"], 1)
            self.assertEqual(resets, [])

    def test_low_resolution_rule_restarts_with_max_selector(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), low_resolution_action="set-max")
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            session.peer_addr = ("192.0.2.151", 25113)
            session.video_start_sent = True
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]
            session.stream_health.width = 640
            session.stream_health.height = 480

            session.handle_video_fragment(b"\x00\x00\x00\x01\x65\x88\x88")

            self.assertEqual(session.stats["video_width"], 640)
            self.assertEqual(session.stats["video_height"], 480)
            self.assertEqual(session.stats["low_resolution"], 1)
            self.assertEqual(session.stats["low_resolution_recovery"], 1)
            self.assertEqual(session.video_profile_selector, 2)
            self.assertFalse(session.video_start_sent)
            self.assertGreater(session.pending_video_start_at, 0)
            stop = decrypt_ioctrl_message(
                iter_app_stream_messages(sent[0])[0].raw,
                session.session_key,
            )
            self.assertEqual(stop.ioctrl_type, 2)

    def test_low_resolution_rule_does_not_restart_when_max_selector_is_active(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), low_resolution_action="set-max")
            session.video_profile = "high"
            session.video_profile_selector = 2
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            session.peer_addr = ("192.0.2.151", 25113)
            session.video_start_sent = True
            sent: list[bytes] = []
            session.send_channel0 = sent.append  # type: ignore[method-assign]
            session.stream_health.width = 640
            session.stream_health.height = 480

            session.handle_video_fragment(b"\x00\x00\x00\x01\x65\x88\x88")

            self.assertEqual(session.stats["low_resolution"], 1)
            self.assertEqual(session.stats["low_resolution_recovery"], 0)
            self.assertTrue(session.video_start_sent)
            self.assertEqual(session.pending_video_start_at, 0.0)
            self.assertEqual(sent, [])

    def test_stream_watchdog_restarts_stalled_video(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp), stream_stall_seconds=1.0)
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")
            session.peer_addr = ("192.0.2.151", 25113)
            session.video_start_sent = True
            session.active_video_start_profile = "default"
            session.last_video_packet = 1.0
            session.last_stream_recovery = 0.0
            sent: list[tuple[bytes, tuple[str, int]]] = []
            session.send_main = lambda payload, target: sent.append((payload, target))  # type: ignore[method-assign]
            channel0: list[bytes] = []
            session.send_channel0 = channel0.append  # type: ignore[method-assign]

            session.maybe_send_stream_maintenance()

            self.assertFalse(session.video_start_sent)
            self.assertEqual(session.last_video_packet, 0.0)
            self.assertGreater(session.pending_video_start_at, 0)
            self.assertEqual(session.stats["stream_restarts"], 1)
            stop = decrypt_ioctrl_message(
                iter_app_stream_messages(channel0[0])[0].raw,
                session.session_key,
            )
            self.assertEqual(stop.ioctrl_type, 2)

    def test_continuous_video_traffic_acks_from_first_queued_packet(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            target = ("192.0.2.151", 25113)
            sent: list[tuple[bytes, tuple[str, int]]] = []
            session.send_main = lambda payload, peer: sent.append(  # type: ignore[method-assign]
                (payload, peer)
            )

            with patch(
                "wipcam_bridge.gateway.time.monotonic",
                side_effect=[10.000, 10.011, 10.012],
            ):
                session.queue_video_ack(1, target)
                session.queue_video_ack(2, target)
                session.maybe_flush_video_acks()

            self.assertEqual(len(sent), 1)
            self.assertEqual(sent[0][1], target)
            self.assertEqual(session.video_ack_indices, [])

    def test_channel0_reassembles_fragmented_app_message(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            session = make_session(Path(tmp))
            session.session_key = bytes.fromhex("58c6aac83226d5a7202cd33e49cdbe05")

            devinfo_response = encrypt_ioctrl_message(
                6,
                bytes.fromhex(
                    "474d41505000000000000000000000004a535700000000000000000000000000"
                ),
                session.session_key,
                xor_key=0x44,
            )
            session.handle_channel0(devinfo_response[:4])

            self.assertEqual(session.stats["ioctrl_rx"], 0)
            self.assertEqual(bytes(session.channel0_rx_buffer), devinfo_response[:4])

            session.handle_channel0(devinfo_response[4:])

            self.assertEqual(session.stats["ioctrl_rx"], 1)
            self.assertGreater(session.pending_video_start_at, 0)
            self.assertEqual(session.channel0_rx_buffer, bytearray())


if __name__ == "__main__":
    unittest.main()


class SessionStartTests(unittest.TestCase):
    """Cameras that wait for the client before issuing the auth challenge."""

    # Captured from the official app talking to a Visortech NX4362 (DID prefix COPG):
    # the first DRW packet the app sends after READY.
    OFFICIAL_APP_SESSION_START = bytes.fromhex(
        "f1d00018" "d1000000" "10000006" "00000000000000000000000000000000"
    )

    def _session(self):
        session = GatewaySession(make_runtime(did="TEST-000001-CAM01"))
        sent: list[tuple[bytes, tuple[str, int]]] = []
        session.send_main = lambda payload, target: sent.append((payload, target))  # type: ignore[method-assign]
        return session, sent

    def test_session_start_matches_the_official_app_packet(self) -> None:
        session, sent = self._session()
        sender = ("192.0.2.151", 10001)
        session.handle_peer_packet(build_punch(session.did), sender)
        sent.clear()

        session.maybe_send_session_start(now=session.peer_established_at + 0.5)

        self.assertEqual(sent, [(self.OFFICIAL_APP_SESSION_START, sender)])
        self.assertEqual(session.output_index, 1)

    def test_session_start_waits_for_grace_period_and_retransmits_same_packet(self) -> None:
        session, sent = self._session()
        sender = ("192.0.2.151", 10001)
        session.handle_peer_packet(build_punch(session.did), sender)
        sent.clear()
        t0 = session.peer_established_at

        session.maybe_send_session_start(now=t0 + 0.1)
        self.assertEqual(sent, [])
        session.maybe_send_session_start(now=t0 + 0.4)
        session.maybe_send_session_start(now=t0 + 0.9)
        session.maybe_send_session_start(now=t0 + 1.5)

        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[0], sent[1])
        self.assertEqual(session.output_index, 1)

    def test_no_session_start_once_camera_sent_its_own_challenge(self) -> None:
        session, sent = self._session()
        session.send_channel0 = Mock()  # type: ignore[method-assign]
        sender = ("192.0.2.151", 10001)
        session.handle_peer_packet(build_punch(session.did), sender)
        session.handle_auth_message(build_auth_message(AUTH_TYPE_REQ, b"\x00" * 16))
        sent.clear()

        session.maybe_send_session_start(now=session.peer_established_at + 5)

        self.assertEqual(sent, [])

    def test_silent_peer_is_forgotten_so_rendezvous_restarts(self) -> None:
        session, sent = self._session()
        sender = ("192.0.2.151", 10019)
        session.handle_peer_packet(build_punch(session.did), sender)
        last_rx = session.last_peer_rx

        session.maybe_reset_silent_peer(now=last_rx + 5)
        self.assertEqual(session.peer_addr, sender)
        session.maybe_reset_silent_peer(now=last_rx + 11)

        self.assertIsNone(session.peer_addr)
        self.assertIsNone(session.peer_established_at)
        self.assertEqual(session.stats["peer_silence_resets"], 1)


class DevinfoFallbackTests(unittest.TestCase):
    def _authenticated_session(self):
        session = GatewaySession(make_runtime(did="TEST-000001-CAM01"))
        session.peer_addr = ("192.0.2.151", 10001)
        session.session_key = b"k" * 16
        session.send_main = Mock()  # type: ignore[method-assign]
        session.send_ioctrl = Mock()  # type: ignore[method-assign]
        session.send_startup_ioctrls()
        return session

    def test_devinfo_is_requested_when_get_on_off_value_is_ignored(self) -> None:
        session = self._authenticated_session()
        armed = session.devinfo_fallback_at

        session.maybe_send_devinfo_fallback(now=armed - 0.5)
        self.assertFalse(session.devinfo_req_sent)
        session.maybe_send_devinfo_fallback(now=armed + 0.01)

        self.assertTrue(session.devinfo_req_sent)
        self.assertEqual(session.stats["devinfo_fallback"], 1)
        session.send_ioctrl.assert_called_once()
        self.assertEqual(session.send_ioctrl.call_args.args[0], 5)  # DEVINFO_REQ

    def test_no_fallback_when_camera_answered_normally(self) -> None:
        session = self._authenticated_session()
        session.send_devinfo_req()  # what the GET_ON_OFF_VALUE_RESP handler does
        session.send_ioctrl.reset_mock()

        session.maybe_send_devinfo_fallback(now=session.devinfo_fallback_at + 5)

        session.send_ioctrl.assert_not_called()
        self.assertEqual(session.stats["devinfo_fallback"], 0)
