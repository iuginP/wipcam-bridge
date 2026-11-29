from __future__ import annotations

import ipaddress
import json
import logging
import select
import socket
import time
from typing import Callable

from .camera_runtime import (
    GatewayEventKind,
    GatewayPhase,
    GatewayRuntimeConfig,
    GatewayStatusEvent,
    StatusSink,
)
from .crypto import (
    AUTH_TYPE_FAILED,
    AUTH_TYPE_OK,
    AUTH_TYPE_REQ,
    AUTH_TYPE_RESP,
    STREAM_TYPE_AUTH,
    STREAM_TYPE_IOCTRL,
    build_auth_message,
    build_session_start_message,
    build_auth_response_token,
    decrypt_ioctrl_message,
    derive_session_key,
    encrypt_ioctrl_message,
    parse_auth_message,
)
from .h264 import (
    FrameCadence,
    StreamHealth,
    extract_h264_payload,
    iter_annex_b_nalus,
)
from .media_ordering import MediaPacketOrder
from .pppp import (
    CHANNEL_IOCTRL,
    CHANNEL_VIDEO,
    MSG_ALIVE,
    MSG_CLOSE,
    MSG_DEV_LGN,
    MSG_DRW,
    MSG_HELLO,
    MSG_PUNCH,
    MSG_PUNCH_TO,
    MSG_READY,
    build_alive,
    build_alive_ack,
    build_close,
    build_drw_ack,
    build_drw_data,
    build_hello_ack,
    build_lan_search,
    build_pppp_packet,
    build_punch,
    build_punch_to,
    iter_app_stream_messages,
    parse_drw_packet,
    parse_pppp_packet,
)
from .publisher import (
    DualRtspPublisher,
    FfmpegRtspPublisher,
    StreamPublisher,
)
from .recovery import telnet_reboot_camera
from .video_quality import mapped_persistent_quality

IOCTRL_TYPE_VIDEO_START = 1
IOCTRL_TYPE_VIDEO_STOP = 2
IOCTRL_TYPE_AUDIO_START = 3
IOCTRL_TYPE_AUDIO_STOP = 4
IOCTRL_TYPE_DEVINFO_REQ = 5
IOCTRL_TYPE_DEVINFO_RESP = 6
IOCTRL_TYPE_GET_ON_OFF_VALUE_REQ = 17
IOCTRL_TYPE_GET_ON_OFF_VALUE_RESP = 18
IOCTRL_TYPE_SET_VIDEO_PARAMETER_REQ = 0x0017
IOCTRL_TYPE_SET_VIDEO_PARAMETER_RESP = 0x0018
IOCTRL_TYPE_PUSH_APP_UTC_TIME = 53
IOCTRL_TYPE_VIDEO_BUSY_RESP = 101

VIDEO_ACK_FLUSH_INTERVAL = 0.010
VIDEO_ACK_MAX_BATCH = 17
VIDEO_REORDER_GAP_MAX_AGE = 0.500
PUBLISHER_BUFFER_LIMIT = 1024 * 1024
AUDIO_PUBLISHER_BUFFER_LIMIT = 256 * 1024
DEVINFO_TO_VIDEO_START_DELAY = 1.65
STREAM_STALL_SECONDS = 8.0
STREAM_RESTART_DELAY = 1.0
SESSION_RESET_AFTER_STREAM_RESTARTS = 3
DEVINFO_FALLBACK_SECONDS = 1.0
SESSION_START_GRACE_SECONDS = 0.3
SESSION_START_RETRY_SECONDS = 1.0
PEER_SILENCE_TIMEOUT_SECONDS = 10.0
APP_STREAM_TYPE_VIDEO = 2
APP_STREAM_TYPE_AUDIO = 3
APP_STREAM_FRAME_HEADER_SIZE = 16
MAX_CHANNEL1_APP_PAYLOAD_SIZE = 4 * 1024 * 1024


def _subnet_broadcast(local_ip: str) -> str:
    try:
        network = ipaddress.ip_network(f"{local_ip}/24", strict=False)
    except ValueError:
        return "255.255.255.255"
    return str(network.broadcast_address)


class LoggingStatusSink:
    """Render structured gateway events through the service logger."""

    def __init__(self, logger: logging.Logger) -> None:
        self.logger = logger

    def __call__(self, event: GatewayStatusEvent) -> None:
        if event.kind == GatewayEventKind.LOG:
            log = getattr(self.logger, event.level or "info")
            log("%s", event.detail or "")
            return
        if event.kind == GatewayEventKind.SNAPSHOT:
            self.logger.debug("status %s", json.dumps(dict(event.counters), sort_keys=True))
            return
        log = self.logger.error if event.phase == GatewayPhase.ERROR else self.logger.info
        if event.detail:
            log("gateway phase=%s detail=%s", event.phase.value, event.detail)
        else:
            log("gateway phase=%s", event.phase.value)


class _StatusLogger:
    """Internal compatibility facade that emits events instead of global logs."""

    def __init__(self, emit: Callable[[str, str], None]) -> None:
        self.emit = emit

    def _write(self, level: str, message: str, *args: object) -> None:
        self.emit(level, message % args if args else message)

    def debug(self, message: str, *args: object) -> None:
        self._write("debug", message, *args)

    def info(self, message: str, *args: object) -> None:
        self._write("info", message, *args)

    def warning(self, message: str, *args: object) -> None:
        self._write("warning", message, *args)

    def error(self, message: str, *args: object) -> None:
        self._write("error", message, *args)


class GatewaySession:
    def __init__(
        self,
        runtime: GatewayRuntimeConfig,
        status_sink: StatusSink | None = None,
        control_result_sink: Callable[[str, bool, str], None] | None = None,
    ) -> None:
        self.runtime = runtime
        self.status_sink = status_sink
        self.control_result_sink = control_result_sink
        self.current_phase = GatewayPhase.CREATED
        self._closed = False
        self.logger = _StatusLogger(self.emit_log)
        self.camera_ip = runtime.camera_ip
        self.local_ip = runtime.local_ip
        self.local_port = runtime.local_port
        self.camera_ports = runtime.camera_ports
        self.did = runtime.did
        self.security_code = runtime.security_code
        self.video_profile = runtime.video_profile
        self.video_profile_selector = runtime.video_profile_selector
        self.low_resolution_max_video_profile_selector = runtime.low_resolution_max_video_profile_selector
        self.main_socket: socket.socket | None = None
        self.rendezvous_socket: socket.socket | None = None
        self.peer_addr: tuple[str, int] | None = None
        self.peer_ready = False
        self.auth_started = False
        self.session_key: bytes | None = None
        self.peer_established_at: float | None = None
        self.last_peer_rx = 0.0
        self.session_start_packet: bytes | None = None
        self.last_session_start_tx = 0.0
        self.devinfo_fallback_at = 0.0
        self.output_index = 0
        self.output_xor_key = 0x1A
        self.last_activity = time.monotonic()
        self.last_status = 0.0
        self.last_direct_punch = 0.0
        self.last_lan_rendezvous = 0.0
        self.last_stream_keepalive = 0.0
        self.last_video_restart = 0.0
        self.last_video_packet = 0.0
        self.last_video_frame_at: float | None = None
        self.video_start_sent = False
        self.audio_start_sent = False
        self.devinfo_req_sent = False
        self.pending_video_start_at = 0.0
        self.pending_video_start_profile: str | None = None
        self.pending_persistent_quality: tuple[str, int] | None = None
        self.active_video_start_profile = self.video_profile
        self.connection_full = False
        self.connection_full_recovery_attempted = False
        self.last_connection_full_recovery = 0.0
        self.low_resolution_recovery_attempted = False
        self.low_resolution_seen = False
        self.last_low_resolution_recovery = 0.0
        self.video_restart_count = 0
        self.last_stream_recovery = 0.0
        self.last_video_start_at = 0.0
        self.channel1_packet_order = MediaPacketOrder()
        self.video_recovering = False
        self.channel0_rx_buffer = bytearray()
        self.video_ack_indices: list[int] = []
        self.video_ack_target: tuple[str, int] | None = None
        self.video_ack_first_queue = 0.0
        self.channel1_stream_type: int | None = None
        self.channel1_stream_remaining = 0
        self.channel1_frame_header_remaining = 0
        self.channel1_frame_payload = bytearray()
        self.stream_health = StreamHealth()
        self.source_cadence = FrameCadence()
        self.publisher = self._create_publisher()
        self.publisher_started = False
        self.publisher_buffer = bytearray()
        self.publisher_audio_buffer = bytearray()
        self.output_binary = None
        self.audio_output_binary = None
        self.stats = {
            "pppp_rx": 0,
            "pppp_tx": 0,
            "video_packets": 0,
            "source_frames": 0,
            "video_duplicate_packets": 0,
            "video_sequence_gaps": 0,
            "video_missing_packets": 0,
            "video_discarded_packets": 0,
            "video_recovery_discarded_packets": 0,
            "video_sequence_recoveries": 0,
            "video_bytes": 0,
            "video_emitted_bytes": 0,
            "audio_packets": 0,
            "audio_bytes": 0,
            "audio_emitted_bytes": 0,
            "video_ack_tx": 0,
            "sps": 0,
            "pps": 0,
            "idr": 0,
            "ioctrl_rx": 0,
            "auth_rx": 0,
            "f140_tx": 0,
            "connection_full": 0,
            "connection_full_recovery": 0,
            "connection_full_recovery_failed": 0,
            "low_resolution": 0,
            "low_resolution_recovery": 0,
            "stream_restarts": 0,
            "session_resets": 0,
            "video_width": 0,
            "video_height": 0,
            "video_profile_selector": self.selected_video_profile_selector(),
            "lan_rendezvous_tx": 0,
            "session_start_tx": 0,
            "peer_silence_resets": 0,
            "devinfo_fallback": 0,
        }

    def _create_publisher(self) -> StreamPublisher | None:
        if self.runtime.publish_url is None:
            return None
        high = FfmpegRtspPublisher(
            self.runtime.publish_url,
            enable_audio=self.runtime.publish_audio,
            audio_format=self.runtime.audio_format,
            audio_sample_rate=self.runtime.audio_sample_rate,
            audio_channels=self.runtime.audio_channels,
            audio_codec=self.runtime.audio_codec,
            audio_bitrate=self.runtime.audio_bitrate,
            ffmpeg_log_level=self.runtime.ffmpeg_log_level,
        )
        if (
            self.runtime.low_publish_url is None
            or self.runtime.low_stream is None
        ):
            return high
        low = FfmpegRtspPublisher(
            self.runtime.low_publish_url,
            ffmpeg_log_level=self.runtime.ffmpeg_log_level,
            low_stream=self.runtime.low_stream,
        )
        return DualRtspPublisher(
            high=high,
            low=low,
            low_enabled=self.video_profile == "high",
        )

    def emit_status(self, phase: GatewayPhase, detail: str | None = None) -> None:
        if phase == self.current_phase and detail is None:
            return
        self.current_phase = phase
        if self.status_sink is None:
            return
        cadence = self.source_cadence.snapshot(time.monotonic())
        self.status_sink(
            GatewayStatusEvent(
                protocol_version=1,
                kind=GatewayEventKind.TRANSITION,
                phase=phase,
                timestamp=time.time(),
                detail=detail,
                counters=tuple(sorted(self.stats.items())),
                last_frame_at=self.last_video_frame_at,
                publisher_running=self.publisher_is_running(),
                low_publisher_running=self.low_publisher_is_running(),
                source_fps=cadence.fps,
                source_max_gap_ms=cadence.max_gap_ms,
                source_frame_age_ms=cadence.frame_age_ms,
            )
        )

    def emit_log(self, level: str, detail: str) -> None:
        if self.status_sink is None:
            return
        self.status_sink(
            GatewayStatusEvent(
                protocol_version=1,
                kind=GatewayEventKind.LOG,
                phase=self.current_phase,
                timestamp=time.time(),
                detail=detail,
                level=level,
            )
        )

    def reset_peer_session(self) -> None:
        self.peer_addr = None
        self.peer_ready = False
        self.auth_started = False
        self.session_key = None
        self.peer_established_at = None
        self.last_peer_rx = 0.0
        self.session_start_packet = None
        self.last_session_start_tx = 0.0
        self.devinfo_fallback_at = 0.0
        self.output_index = 0
        self.output_xor_key = 0x1A
        self.last_stream_keepalive = 0.0
        self.last_video_restart = 0.0
        self.last_video_packet = 0.0
        self.video_start_sent = False
        self.audio_start_sent = False
        self.devinfo_req_sent = False
        self.pending_video_start_at = 0.0
        self.pending_video_start_profile = None
        self.active_video_start_profile = self.video_profile
        self.connection_full = False
        self.video_restart_count = 0
        self.low_resolution_seen = False
        self.last_stream_recovery = 0.0
        self.last_video_start_at = 0.0
        self.channel1_packet_order.clear()
        self.video_recovering = False
        self.channel0_rx_buffer.clear()
        self.video_ack_indices.clear()
        self.video_ack_target = None
        self.video_ack_first_queue = 0.0
        self.channel1_stream_type = None
        self.channel1_stream_remaining = 0
        self.channel1_frame_header_remaining = 0
        self.channel1_frame_payload.clear()
        self.publisher_started = False
        self.publisher_buffer.clear()
        self.publisher_audio_buffer.clear()
        self.stream_health = StreamHealth()
        self.source_cadence.clear()
        if self.publisher is not None:
            self.publisher.stop()
        self.emit_status(GatewayPhase.CONNECTING)

    def open(self) -> None:
        if self._closed:
            raise RuntimeError("gateway session is already closed")
        self.emit_status(GatewayPhase.STARTING)
        self.logger.info("gateway initializing camera=%s local=%s:%s", self.did, self.local_ip, self.local_port)
        self.main_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.main_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.main_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self.main_socket.bind((self.local_ip, self.local_port))
        self.main_socket.settimeout(0.25)
        if self.runtime.rendezvous_enabled:
            self.rendezvous_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.rendezvous_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.rendezvous_socket.bind((self.runtime.rendezvous_bind_ip, self.runtime.rendezvous_port))
            self.rendezvous_socket.settimeout(0.25)
        if self.runtime.output_path is not None:
            output_path = self.runtime.output_path
            output_path.parent.mkdir(parents=True, exist_ok=True)
            self.output_binary = output_path.open("wb")
        if self.runtime.audio_output_path is not None:
            audio_output_path = self.runtime.audio_output_path
            audio_output_path.parent.mkdir(parents=True, exist_ok=True)
            self.audio_output_binary = audio_output_path.open("wb")
        self.logger.info("gateway initialized camera_ip=%s rtsp=%s", self.camera_ip, self.publisher is not None)
        self.emit_status(GatewayPhase.CONNECTING)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.emit_status(GatewayPhase.STOPPING)
        errors: list[Exception] = []
        if self.main_socket is not None and self.peer_addr is not None:
            try:
                if self.session_key is not None and self.video_start_sent:
                    self.send_video_stop()
                self.send_main(build_close(), self.peer_addr)
            except Exception as exc:
                self.logger.warning(
                    "camera session-close notification failed: %s",
                    exc,
                )
        cleanup = [
            (self.audio_output_binary, "close"),
            (self.output_binary, "close"),
            (self.publisher, "stop"),
            (self.main_socket, "close"),
            (self.rendezvous_socket, "close"),
        ]
        for resource, method_name in cleanup:
            if resource is None:
                continue
            try:
                getattr(resource, method_name)()
            except Exception as exc:
                errors.append(exc)
        self.emit_status(
            GatewayPhase.STOPPED,
            "cleanup completed with errors" if errors else None,
        )
        if errors:
            raise errors[0]

    def send_main(self, payload: bytes, target: tuple[str, int]) -> None:
        assert self.main_socket is not None
        self.main_socket.sendto(payload, target)
        self.stats["pppp_tx"] += 1

    def send_rendezvous(self, payload: bytes, target: tuple[str, int]) -> None:
        sock = self.rendezvous_socket or self.main_socket
        assert sock is not None
        sock.sendto(payload, target)

    def maybe_send_direct_punch(self) -> None:
        if self.peer_addr is not None:
            return
        now = time.monotonic()
        self.maybe_send_lan_rendezvous(now)
        if now - self.last_direct_punch < 2.0:
            return
        self.last_direct_punch = now
        target = (self.local_ip, self.local_port)
        f140 = build_punch_to(*target)
        for port in self.camera_ports:
            self.send_main(f140, (self.camera_ip, port))
            self.stats["f140_tx"] += 1
            if self.rendezvous_socket is not None:
                self.send_rendezvous(f140, (self.camera_ip, port))
                self.stats["f140_tx"] += 1

    def maybe_send_lan_rendezvous(self, now: float | None = None) -> None:
        if self.peer_addr is not None or not self.runtime.lan_rendezvous_enabled:
            return
        if now is None:
            now = time.monotonic()
        if now - self.last_lan_rendezvous < 2.0:
            return
        self.last_lan_rendezvous = now
        assert self.main_socket is not None
        payload = build_lan_search()
        destinations = [
            self.runtime.broadcast_ip,
            _subnet_broadcast(self.local_ip),
        ]
        seen: set[str] = set()
        for destination in destinations:
            if destination in seen:
                continue
            seen.add(destination)
            self.main_socket.sendto(payload, (destination, self.runtime.lan_rendezvous_port))
            self.stats["lan_rendezvous_tx"] += 1
            self.stats["pppp_tx"] += 1
            self.logger.debug("sent LAN_RENDEZVOUS to %s:%s", destination, self.runtime.lan_rendezvous_port)

    def handle_rendezvous(self, datagram: bytes, sender: tuple[str, int]) -> None:
        packet = parse_pppp_packet(datagram)
        if packet.message_type == MSG_HELLO:
            reply = build_hello_ack(self.local_ip, self.local_port)
            self.send_rendezvous(reply, sender)
            self.logger.debug("rendezvous HELLO from %s:%s", sender[0], sender[1])
            return
        if packet.message_type == MSG_DEV_LGN:
            self.send_rendezvous(build_pppp_packet(0x11, b"\x00\x00\x00\x00"), sender)
            if self.peer_addr is None and not self.auth_started:
                self.send_rendezvous(build_punch_to(self.local_ip, self.local_port), sender)
                self.send_rendezvous(build_punch_to(self.local_ip, self.local_port), sender)
            self.logger.debug("rendezvous DEV_LGN from %s:%s", sender[0], sender[1])

    def handle_auth_message(self, raw: bytes) -> None:
        message = parse_auth_message(raw)
        self.stats["auth_rx"] += 1
        if message.auth_type == AUTH_TYPE_REQ:
            self.auth_started = True
            self.emit_status(GatewayPhase.AUTHENTICATING)
            token = build_auth_response_token(self.security_code, message.token)
            self.send_channel0(build_auth_message(AUTH_TYPE_RESP, token))
            self.logger.info("authentication challenge answered")
            return
        if message.auth_type == AUTH_TYPE_OK:
            self.session_key = derive_session_key(self.security_code, message.token)
            self.emit_status(GatewayPhase.AUTHENTICATED)
            self.logger.info("authenticated with camera")
            self.send_startup_ioctrls()
            return
        if message.auth_type == AUTH_TYPE_FAILED:
            self.emit_status(GatewayPhase.ERROR, "camera rejected security code")
            self.logger.error("camera rejected security code")
            raise RuntimeError("camera rejected security code")

    def send_channel0(self, app_message: bytes) -> None:
        if self.peer_addr is None:
            raise RuntimeError("peer not established")
        packet = build_drw_data(CHANNEL_IOCTRL, self.output_index, app_message)
        self.output_index = (self.output_index + 1) & 0xFFFF
        self.send_main(packet, self.peer_addr)

    def maybe_send_session_start(self, now: float | None = None) -> None:
        """Ask a silent camera for its auth challenge.

        Cameras that send AUTH_TYPE_REQ on their own answer within the grace
        period, so they never see this message. Others wait for an empty
        stream-type-6 message, which the official app sends right after READY.
        The same DRW packet (same index) is retransmitted until auth starts.
        """
        if self.peer_addr is None or self.auth_started or self.session_key is not None:
            return
        if self.peer_established_at is None:
            return
        if now is None:
            now = time.monotonic()
        if now - self.peer_established_at < SESSION_START_GRACE_SECONDS:
            return
        if now - self.last_session_start_tx < SESSION_START_RETRY_SECONDS:
            return
        if self.session_start_packet is None:
            self.session_start_packet = build_drw_data(
                CHANNEL_IOCTRL, self.output_index, build_session_start_message()
            )
            self.output_index = (self.output_index + 1) & 0xFFFF
            self.logger.info(
                "camera sent no auth challenge; requesting it with session start to %s:%s",
                self.peer_addr[0],
                self.peer_addr[1],
            )
        self.last_session_start_tx = now
        self.send_main(self.session_start_packet, self.peer_addr)
        self.stats["session_start_tx"] += 1

    def maybe_reset_silent_peer(self, now: float | None = None) -> None:
        """Forget a peer that stopped answering (e.g. a camera that went to sleep).

        Without this the session keeps sending ALIVE to a dead port forever and
        never punches again when the camera wakes up on new ports.
        """
        if self.peer_addr is None or self.last_peer_rx == 0.0:
            return
        if now is None:
            now = time.monotonic()
        silent_for = now - self.last_peer_rx
        if silent_for < PEER_SILENCE_TIMEOUT_SECONDS:
            return
        self.logger.warning(
            "peer %s:%s silent for %.0fs; restarting rendezvous",
            self.peer_addr[0],
            self.peer_addr[1],
            silent_for,
        )
        self.stats["peer_silence_resets"] += 1
        self.flush_video_acks()
        self.reset_peer_session()

    def queue_video_ack(self, index: int, target: tuple[str, int]) -> None:
        if self.video_ack_target is not None and self.video_ack_target != target:
            self.flush_video_acks()
        if not self.video_ack_indices:
            self.video_ack_first_queue = time.monotonic()
        self.video_ack_target = target
        self.video_ack_indices.append(index)
        if len(self.video_ack_indices) >= VIDEO_ACK_MAX_BATCH:
            self.flush_video_acks()

    def flush_video_acks(self) -> None:
        if not self.video_ack_indices or self.video_ack_target is None:
            return
        indices = self.video_ack_indices
        target = self.video_ack_target
        self.video_ack_indices = []
        self.video_ack_target = None
        self.video_ack_first_queue = 0.0
        self.send_main(build_drw_ack(CHANNEL_VIDEO, indices), target)
        self.stats["video_ack_tx"] += 1

    def maybe_flush_video_acks(self) -> None:
        if not self.video_ack_indices:
            return
        if (
            time.monotonic() - self.video_ack_first_queue
            >= VIDEO_ACK_FLUSH_INTERVAL
        ):
            self.flush_video_acks()

    def send_channel0_bundle(self, app_messages: list[bytes]) -> None:
        self.send_channel0(b"".join(app_messages))

    def build_ioctrl(self, ioctrl_type: int, body: bytes, *, xor_key: int) -> bytes:
        if self.session_key is None:
            raise RuntimeError("session key not established")
        return encrypt_ioctrl_message(
            ioctrl_type,
            body,
            self.session_key,
            xor_key=xor_key,
        )

    def send_ioctrl(self, ioctrl_type: int, body: bytes, *, xor_key: int | None = None) -> None:
        if xor_key is None:
            xor_key = self.output_xor_key
            self.output_xor_key = (self.output_xor_key + 1) & 0xFF
        app_message = self.build_ioctrl(ioctrl_type, body, xor_key=xor_key)
        self.send_channel0(app_message)

    def video_start_body(self, profile: str | None = None) -> bytes:
        resolution = self.selected_video_profile_selector(profile)
        body = bytes([
            0,
            0,
            0,
            0,
            resolution,
            0,
            0,
            0])
        self.logger.debug("video start body bytes=%s", body.hex())
        return body

    def selected_video_profile_selector(self, profile: str | None = None) -> int:
        if self.video_profile_selector is not None:
            return self.video_profile_selector
        if profile is None:
            profile = self.video_profile
        return 2 if profile == "high" else 0

    def audio_requested(self) -> bool:
        return bool(
            self.runtime.enable_audio
            or self.runtime.audio_output_path is not None
            or self.runtime.publish_audio
        )

    def send_startup_ioctrls(self) -> None:
        startup = [
            self.build_ioctrl(IOCTRL_TYPE_GET_ON_OFF_VALUE_REQ, b"", xor_key=0x00),
            self.build_ioctrl(IOCTRL_TYPE_PUSH_APP_UTC_TIME, int(time.time()).to_bytes(8, "little"), xor_key=0x02),
        ]
        self.send_channel0_bundle(startup)
        now = time.monotonic()
        self.last_stream_keepalive = now
        self.last_video_restart = now
        self.devinfo_fallback_at = now + DEVINFO_FALLBACK_SECONDS

    def maybe_send_devinfo_fallback(self, now: float | None = None) -> None:
        """Request device info from cameras that never answer GET_ON_OFF_VALUE.

        The official app for some firmwares (e.g. Visortech NX4362) never sends
        GET_ON_OFF_VALUE_REQ and those cameras do not answer it, which used to
        leave the session stuck in AUTHENTICATED without ever starting video.
        """
        if self.session_key is None or self.devinfo_req_sent or not self.devinfo_fallback_at:
            return
        if now is None:
            now = time.monotonic()
        if now < self.devinfo_fallback_at:
            return
        self.devinfo_fallback_at = 0.0
        self.stats["devinfo_fallback"] += 1
        self.logger.info("camera did not answer GET_ON_OFF_VALUE; requesting device info directly")
        self.send_devinfo_req()

    def send_devinfo_req(self) -> None:
        if self.devinfo_req_sent:
            return
        self.send_ioctrl(IOCTRL_TYPE_DEVINFO_REQ, b"\x00\x00\x00\x00", xor_key=0x1A)
        self.devinfo_req_sent = True
        self.logger.info("requested camera device info")

    def send_video_start(self, profile: str | None = None) -> None:
        if self.video_start_sent:
            return
        if profile is None:
            profile = self.pending_video_start_profile or self.video_profile
        self.send_ioctrl(IOCTRL_TYPE_VIDEO_START, self.video_start_body(profile), xor_key=0x0E)
        self.video_start_sent = True
        self.pending_video_start_at = 0.0
        self.pending_video_start_profile = None
        self.active_video_start_profile = profile
        self.connection_full = False
        self.last_video_restart = time.monotonic()
        self.last_video_start_at = self.last_video_restart
        self.logger.info("video start requested profile=%s selector=%s", profile, self.selected_video_profile_selector(profile))

    def restart_video_at_max_resolution(self) -> None:
        if self.session_key is None or self.peer_addr is None:
            return
        profile = self.runtime.low_resolution_max_video_profile
        max_selector = self.low_resolution_max_video_profile_selector
        if self.video_profile == profile and self.video_profile_selector == max_selector:
            self.logger.warning(
                "low resolution detected but max profile already active profile=%s selector=%s",
                profile,
                self.selected_video_profile_selector(profile),
            )
            return
        self.video_profile = profile
        self.video_profile_selector = max_selector
        self.stats["video_profile_selector"] = self.selected_video_profile_selector(profile)
        if self.video_start_sent:
            self.send_video_stop()
        self.schedule_video_start(delay=self.runtime.stream_restart_delay, profile=profile)
        self.stats["low_resolution_recovery"] += 1
        self.logger.warning(
            "low resolution recovery requested profile=%s selector=%s",
            profile,
            self.selected_video_profile_selector(profile),
        )

    def select_video_profile(self, profile: str) -> None:
        if profile not in {"default", "high"}:
            raise ValueError("video profile must be 'default' or 'high'")
        self.video_profile = profile
        if self.publisher is not None:
            set_low_enabled = getattr(
                self.publisher,
                "set_low_enabled",
                None,
            )
            if callable(set_low_enabled):
                set_low_enabled(profile == "high")
        self.video_profile_selector = None
        self.stats["video_profile_selector"] = (
            self.selected_video_profile_selector(profile)
        )
        self.stream_health = StreamHealth()
        self.source_cadence.clear()
        for key in ("sps", "pps", "idr", "video_width", "video_height"):
            self.stats[key] = 0
        if self.video_start_sent:
            self.send_video_stop()
        self.schedule_video_start(
            delay=self.runtime.stream_restart_delay,
            profile=profile,
        )

    def set_persistent_video_quality(
        self,
        quality: int,
        *,
        request_id: str,
    ) -> None:
        mapped_persistent_quality(quality)
        if not request_id:
            raise ValueError("persistent quality request ID is required")
        if self.pending_persistent_quality is not None:
            raise RuntimeError(
                "another persistent quality request is awaiting confirmation"
            )
        self.send_ioctrl(
            IOCTRL_TYPE_SET_VIDEO_PARAMETER_REQ,
            bytes((0, 1, quality, 0, 0, 0, 0, 0)),
        )
        self.pending_persistent_quality = (request_id, quality)
        self.logger.info(
            "persistent video quality requested value=%s",
            quality,
        )

    def handle_persistent_video_quality_response(self, body: bytes) -> None:
        pending = self.pending_persistent_quality
        if pending is None:
            self.logger.debug(
                "ignored unsolicited persistent video quality response"
            )
            return
        self.pending_persistent_quality = None
        request_id, expected_quality = pending
        accepted = len(body) >= 3 and body[2] == expected_quality
        if accepted:
            detail = f"persistent quality {expected_quality} confirmed"
            self.stream_health = StreamHealth()
            self.source_cadence.clear()
            for key in ("sps", "pps", "idr", "video_width", "video_height"):
                self.stats[key] = 0
            if self.video_start_sent:
                self.send_video_stop()
            self.schedule_video_start(
                delay=self.runtime.stream_restart_delay,
                profile=self.video_profile,
            )
        elif len(body) < 3:
            detail = "camera returned a malformed persistent quality response"
        else:
            detail = (
                f"camera confirmed persistent quality {body[2]}, "
                f"expected {expected_quality}"
            )
        if self.control_result_sink is not None:
            self.control_result_sink(request_id, accepted, detail)

    def send_audio_start(self) -> None:
        if self.audio_start_sent:
            return
        self.send_ioctrl(IOCTRL_TYPE_AUDIO_START, b"", xor_key=0x10)
        self.audio_start_sent = True
        self.logger.info("audio start requested")

    def send_audio_stop(self) -> None:
        if not self.audio_start_sent:
            return
        self.send_ioctrl(IOCTRL_TYPE_AUDIO_STOP, b"", xor_key=0x12)
        self.audio_start_sent = False
        self.logger.info("audio stop requested")

    def send_video_stop(self) -> None:
        self.send_audio_stop()
        self.send_ioctrl(IOCTRL_TYPE_VIDEO_STOP, bytes(8), xor_key=0x16)
        self.video_start_sent = False
        self.last_video_packet = 0.0
        self.logger.info("video stop requested")

    def schedule_video_start(self, *, delay: float = DEVINFO_TO_VIDEO_START_DELAY, profile: str | None = None) -> None:
        if self.video_start_sent or self.pending_video_start_at:
            return
        self.pending_video_start_profile = profile
        self.pending_video_start_at = time.monotonic() + delay
        scheduled_profile = profile or self.video_profile
        self.logger.info("scheduled video start profile=%s delay=%.2fs", scheduled_profile, delay)

    def maybe_send_pending_video_start(self) -> None:
        if not self.pending_video_start_at:
            return
        if time.monotonic() >= self.pending_video_start_at:
            self.send_video_start()

    def restart_video_stream(self, reason: str) -> None:
        if self.session_key is None or self.peer_addr is None or self.connection_full:
            return
        now = time.monotonic()
        if now - self.last_stream_recovery < max(1.0, self.runtime.stream_restart_delay):
            return
        self.last_stream_recovery = now
        self.video_restart_count += 1
        self.stats["stream_restarts"] += 1
        if self.video_restart_count > self.runtime.session_reset_after_stream_restarts:
            self.reset_stream_session(reason)
            return
        self.send_video_stop()
        self.schedule_video_start(delay=self.runtime.stream_restart_delay, profile=self.active_video_start_profile)
        self.logger.warning("stream restart %s: %s", self.video_restart_count, reason)

    def reset_stream_session(self, reason: str) -> None:
        if self.peer_addr is not None:
            self.send_main(build_close(), self.peer_addr)
        self.stats["session_resets"] += 1
        self.logger.warning("session reset: %s", reason)
        self.reset_peer_session()

    def maybe_handle_connection_full(self) -> None:
        action = self.runtime.connection_full_action
        if action == "none":
            return
        if action == "reboot":
            self.reboot_camera_for_connection_full()

    def reboot_camera_for_connection_full(self) -> None:
        now = time.monotonic()
        cooldown = max(0.0, self.runtime.connection_full_reboot_cooldown)
        if self.connection_full_recovery_attempted and now - self.last_connection_full_recovery < cooldown:
            self.logger.warning("connection-full reboot suppressed by cooldown")
            return
        self.connection_full_recovery_attempted = True
        self.last_connection_full_recovery = now
        self.stats["connection_full_recovery"] += 1
        try:
            telnet_reboot_camera(
                self.camera_ip,
                username=self.runtime.telnet_user,
                password=self.runtime.telnet_password,
                command=self.runtime.telnet_reboot_command,
                timeout=self.runtime.telnet_timeout,
            )
        except Exception as exc:
            self.stats["connection_full_recovery_failed"] += 1
            self.logger.error("connection-full camera reboot failed: %s", exc)
            return
        self.logger.warning("connection-full camera reboot requested via telnet")
        self.reset_stream_session("camera reboot requested after connection-full response")

    def maybe_handle_low_resolution(self) -> None:
        if self.runtime.low_resolution_action == "none":
            return
        width = self.stream_health.width
        height = self.stream_health.height
        if width is None or height is None:
            return
        min_width = self.runtime.low_resolution_min_width
        min_height = self.runtime.low_resolution_min_height
        if width >= min_width and height >= min_height:
            return
        if not self.low_resolution_seen:
            self.low_resolution_seen = True
            self.stats["low_resolution"] += 1
        now = time.monotonic()
        cooldown = max(0.0, self.runtime.low_resolution_retry_cooldown)
        if self.low_resolution_recovery_attempted and now - self.last_low_resolution_recovery < cooldown:
            return
        self.low_resolution_recovery_attempted = True
        self.last_low_resolution_recovery = now
        if self.runtime.low_resolution_action == "set-max":
            self.restart_video_at_max_resolution()

    def maybe_send_stream_maintenance(self) -> None:
        if self.runtime.stream_stall_seconds <= 0:
            return
        if not self.video_start_sent or self.connection_full:
            return
        now = time.monotonic()
        if self.last_video_packet:
            stalled_for = now - self.last_video_packet
            if stalled_for >= self.runtime.stream_stall_seconds:
                self.restart_video_stream(f"no video packet for {stalled_for:.1f}s")
            return
        if self.last_video_start_at and now - self.last_video_start_at >= self.runtime.stream_stall_seconds:
            self.restart_video_stream("no video after start")

    def handle_channel0_app_message(self, raw: bytes) -> None:
        stream_type = raw[3]
        if stream_type == STREAM_TYPE_AUTH:
            self.handle_auth_message(raw)
            return
        if stream_type == STREAM_TYPE_IOCTRL and self.session_key is not None:
            message = decrypt_ioctrl_message(raw, self.session_key)
            self.stats["ioctrl_rx"] += 1
            self.logger.debug(
                "ioctrl type=%s body=%s xor=%02x",
                message.ioctrl_type,
                message.body.hex(),
                message.xor_key,
            )
            if message.ioctrl_type == IOCTRL_TYPE_GET_ON_OFF_VALUE_RESP:
                self.send_devinfo_req()
            if message.ioctrl_type == IOCTRL_TYPE_DEVINFO_RESP:
                self.schedule_video_start()
            if message.ioctrl_type == IOCTRL_TYPE_SET_VIDEO_PARAMETER_RESP:
                self.handle_persistent_video_quality_response(message.body)
            if message.ioctrl_type == IOCTRL_TYPE_VIDEO_BUSY_RESP:
                self.connection_full = True
                self.stats["connection_full"] += 1
                self.logger.error("camera reports live-view connection full")
                self.maybe_handle_connection_full()

    def handle_channel0(self, channel_payload: bytes) -> None:
        self.channel0_rx_buffer.extend(channel_payload)
        while len(self.channel0_rx_buffer) >= 4:
            payload_size = (
                self.channel0_rx_buffer[0]
                | (self.channel0_rx_buffer[1] << 8)
                | (self.channel0_rx_buffer[2] << 16)
            )
            total_length = 4 + payload_size
            if payload_size > 8192:
                self.logger.warning("dropped malformed channel0 buffer raw=%s", self.channel0_rx_buffer.hex())
                self.channel0_rx_buffer.clear()
                return
            if len(self.channel0_rx_buffer) < total_length:
                return
            raw = bytes(self.channel0_rx_buffer[:total_length])
            del self.channel0_rx_buffer[:total_length]
            self.handle_channel0_app_message(raw)

    def iter_channel1_media_fragments(self, channel_payload: bytes) -> list[tuple[int, bytes]]:
        fragments: list[tuple[int, bytes]] = []
        offset = 0
        while offset < len(channel_payload):
            if self.channel1_stream_type is None:
                if not self._start_channel1_app_stream(channel_payload[offset:]):
                    fragments.append((APP_STREAM_TYPE_VIDEO, extract_h264_payload(channel_payload[offset:])))
                    break
                offset += 4
                continue

            take = min(len(channel_payload) - offset, self.channel1_stream_remaining)
            chunk = channel_payload[offset : offset + take]
            offset += take
            self.channel1_stream_remaining -= take

            if self.channel1_frame_header_remaining:
                skip = min(self.channel1_frame_header_remaining, len(chunk))
                self.channel1_frame_header_remaining -= skip
                chunk = chunk[skip:]

            if chunk:
                self.channel1_frame_payload.extend(chunk)

            if self.channel1_stream_remaining == 0:
                if self.channel1_frame_payload:
                    fragments.append(
                        (
                            self.channel1_stream_type,
                            bytes(self.channel1_frame_payload),
                        )
                    )
                self.channel1_stream_type = None
                self.channel1_frame_header_remaining = 0
                self.channel1_frame_payload.clear()

        return fragments

    def _start_channel1_app_stream(self, channel_payload: bytes) -> bool:
        if len(channel_payload) < 4:
            return False
        payload_size = channel_payload[0] | (channel_payload[1] << 8) | (channel_payload[2] << 16)
        stream_type = channel_payload[3]
        if stream_type not in {APP_STREAM_TYPE_VIDEO, APP_STREAM_TYPE_AUDIO}:
            return False
        if not APP_STREAM_FRAME_HEADER_SIZE <= payload_size <= MAX_CHANNEL1_APP_PAYLOAD_SIZE:
            return False
        if stream_type == APP_STREAM_TYPE_VIDEO:
            self.source_cadence.observe(time.monotonic())
            self.stats["source_frames"] += 1
        self.channel1_stream_type = stream_type
        self.channel1_stream_remaining = payload_size
        self.channel1_frame_header_remaining = APP_STREAM_FRAME_HEADER_SIZE
        self.channel1_frame_payload.clear()
        return True

    def handle_video_fragment(self, h264: bytes) -> None:
        if not h264:
            return
        self.last_video_packet = time.monotonic()
        self.last_video_frame_at = time.time()
        self.stats["video_bytes"] += len(h264)
        self.stream_health.observe(h264)
        self.video_restart_count = 0
        self.stats["sps"] = int(self.stream_health.saw_sps)
        self.stats["pps"] = int(self.stream_health.saw_pps)
        self.stats["idr"] = int(self.stream_health.saw_idr)
        self.stats["video_width"] = self.stream_health.width or 0
        self.stats["video_height"] = self.stream_health.height or 0
        if self.video_stream_established() and self.current_phase != GatewayPhase.STREAMING:
            self.emit_status(GatewayPhase.STREAMING)
        self.maybe_handle_low_resolution()
        self.stats["video_emitted_bytes"] += len(h264)
        if self.output_binary is not None:
            self.output_binary.write(h264)
            self.output_binary.flush()
        if self.publisher is not None:
            if not self.publisher_started:
                self.publisher_buffer.extend(h264)
                if len(self.publisher_buffer) > PUBLISHER_BUFFER_LIMIT:
                    del self.publisher_buffer[: len(self.publisher_buffer) - PUBLISHER_BUFFER_LIMIT]
                if self.stream_health.saw_sps and self.stream_health.saw_pps and self.stream_health.saw_idr:
                    payload = bytes(self.publisher_buffer)
                    self.publisher.write(payload)
                    self.publisher_buffer.clear()
                    self.publisher_started = True
                    self.publisher_started = self.publisher_is_running()
                    if self.publisher_started:
                        self.flush_publisher_audio_buffer()
            else:
                self.publisher.write(h264)
                self.publisher_started = True
                self.publisher_started = self.publisher_is_running()
        if self.audio_requested() and not self.audio_start_sent and self.video_stream_established():
            self.send_audio_start()

    def video_stream_established(self) -> bool:
        return self.stream_health.saw_sps and self.stream_health.saw_pps and self.stream_health.saw_idr

    def publisher_is_running(self) -> bool:
        if self.publisher is None:
            return False
        is_running = getattr(self.publisher, "is_running", None)
        if callable(is_running):
            return bool(is_running())
        return self.publisher_started

    def low_publisher_is_running(self) -> bool:
        if self.publisher is None:
            return False
        is_running = getattr(self.publisher, "low_is_running", None)
        return bool(is_running()) if callable(is_running) else False

    def flush_publisher_audio_buffer(self) -> None:
        if not self.publisher_started or self.publisher is None or not self.publisher_audio_buffer:
            return
        audio = bytes(self.publisher_audio_buffer)
        self.publisher_audio_buffer.clear()
        self.publisher.write_audio(audio)

    def handle_audio_fragment(self, audio: bytes) -> None:
        if not audio:
            return
        self.stats["audio_packets"] += 1
        self.stats["audio_bytes"] += len(audio)
        self.stats["audio_emitted_bytes"] += len(audio)
        if self.audio_output_binary is not None:
            self.audio_output_binary.write(audio)
            self.audio_output_binary.flush()
        if self.publisher is not None:
            if not self.publisher_started:
                self.publisher_audio_buffer.extend(audio)
                if len(self.publisher_audio_buffer) > AUDIO_PUBLISHER_BUFFER_LIMIT:
                    del self.publisher_audio_buffer[
                        : len(self.publisher_audio_buffer) - AUDIO_PUBLISHER_BUFFER_LIMIT
                    ]
                return
            self.publisher.write_audio(audio)

    def handle_channel1(self, index: int, channel_payload: bytes) -> None:
        stream_type = self.channel1_dedup_stream_type(channel_payload)
        if stream_type == APP_STREAM_TYPE_VIDEO:
            self.stats["video_packets"] += 1
        ordered = self.channel1_packet_order.receive(
            index,
            channel_payload,
            observed_at=time.monotonic(),
        )
        if ordered.duplicate:
            if stream_type == APP_STREAM_TYPE_VIDEO:
                self.stats["video_duplicate_packets"] += 1
            self.logger.debug("ignored duplicate media index %s stream_type=%s", index, stream_type)
            return
        for ordered_payload in ordered.payloads:
            if self.video_recovering:
                if not self._is_clean_video_bootstrap(ordered_payload):
                    self.stats["video_recovery_discarded_packets"] += 1
                    continue
                self.video_recovering = False
                self.stats["video_sequence_recoveries"] += 1
                self.logger.info(
                    "video publication recovered at clean bootstrap"
                )
            for fragment_type, fragment in self.iter_channel1_media_fragments(
                ordered_payload
            ):
                if fragment_type == APP_STREAM_TYPE_AUDIO:
                    self.handle_audio_fragment(fragment)
                else:
                    self.handle_video_fragment(fragment)

    @staticmethod
    def _is_clean_video_bootstrap(channel_payload: bytes) -> bool:
        if (
            len(channel_payload) < 4 + APP_STREAM_FRAME_HEADER_SIZE
            or channel_payload[3] != APP_STREAM_TYPE_VIDEO
        ):
            return False
        payload_size = int.from_bytes(channel_payload[:3], "little")
        if not (
            APP_STREAM_FRAME_HEADER_SIZE
            <= payload_size
            <= MAX_CHANNEL1_APP_PAYLOAD_SIZE
        ):
            return False
        h264 = channel_payload[4 + APP_STREAM_FRAME_HEADER_SIZE :]
        nal_types = {
            nal[0] & 0x1F
            for nal in iter_annex_b_nalus(h264)
            if nal
        }
        return {5, 7, 8}.issubset(nal_types)

    def maybe_expire_media_gaps(self, *, now: float | None = None) -> None:
        if now is None:
            now = time.monotonic()
        video_gap = self.channel1_packet_order.expire_gap(
            now=now,
            max_age=VIDEO_REORDER_GAP_MAX_AGE,
        )
        if video_gap is not None:
            self.stats["video_sequence_gaps"] += 1
            self.stats["video_missing_packets"] += (
                video_gap.skipped_packets
            )
            self.stats["video_discarded_packets"] += (
                video_gap.discarded_packets
            )
            self.channel1_stream_type = None
            self.channel1_stream_remaining = 0
            self.channel1_frame_header_remaining = 0
            self.channel1_frame_payload.clear()
            self.stream_health = StreamHealth()
            self.source_cadence.clear()
            self.publisher_buffer.clear()
            self.publisher_audio_buffer.clear()
            self.publisher_started = False
            self.video_recovering = True
            if self.publisher is not None:
                self.publisher.stop()
            self.logger.warning(
                "video sequence gap missing=%s discarded=%s; "
                "waiting for clean bootstrap",
                video_gap.skipped_packets,
                video_gap.discarded_packets,
            )

    def channel1_dedup_stream_type(self, channel_payload: bytes) -> int:
        if self.channel1_stream_remaining > 0 and self.channel1_stream_type in {
            APP_STREAM_TYPE_VIDEO,
            APP_STREAM_TYPE_AUDIO,
        }:
            return self.channel1_stream_type
        if len(channel_payload) >= 4 and channel_payload[3] in {APP_STREAM_TYPE_VIDEO, APP_STREAM_TYPE_AUDIO}:
            return channel_payload[3]
        return APP_STREAM_TYPE_VIDEO

    def handle_peer_packet(self, datagram: bytes, sender: tuple[str, int]) -> None:
        packet = parse_pppp_packet(datagram)
        self.last_activity = time.monotonic()
        self.last_peer_rx = self.last_activity
        self.stats["pppp_rx"] += 1
        if self.auth_started and self.peer_addr is not None and sender != self.peer_addr:
            if packet.message_type in (MSG_PUNCH, MSG_READY):
                if sender[0] != self.camera_ip:
                    self.logger.debug("ignored competing peer %s:%s during auth/session", sender[0], sender[1])
                    return
                self.logger.info(
                    "accepted pending peer migration %s:%s -> %s:%s",
                    self.peer_addr[0],
                    self.peer_addr[1],
                    sender[0],
                    sender[1],
                )
        if packet.message_type == MSG_PUNCH:
            self.peer_addr = sender
            if self.peer_established_at is None:
                self.peer_established_at = time.monotonic()
            self.send_main(build_punch(self.did), sender)
            self.logger.info("peer punch from %s:%s", sender[0], sender[1])
            return
        if packet.message_type == MSG_READY:
            self.peer_addr = sender
            self.peer_ready = True
            if self.peer_established_at is None:
                self.peer_established_at = time.monotonic()
            self.logger.info("peer ready from %s:%s", sender[0], sender[1])
            return
        if packet.message_type == MSG_ALIVE:
            self.send_main(build_alive_ack(), sender)
            return
        if packet.message_type == MSG_DRW:
            self.peer_addr = sender
            drw = parse_drw_packet(packet.payload)
            if drw.channel == CHANNEL_IOCTRL:
                self.flush_video_acks()
                self.send_main(build_drw_ack(drw.channel, [drw.index]), sender)
                self.handle_channel0(drw.payload)
            elif drw.channel == CHANNEL_VIDEO:
                self.queue_video_ack(drw.index, sender)
                self.handle_channel1(drw.index, drw.payload)
            return
        if packet.message_type == MSG_CLOSE:
            self.flush_video_acks()
            self.reset_peer_session()
            self.logger.info("peer closed session from %s:%s", sender[0], sender[1])
            return

    def maybe_log_status(self) -> None:
        if self.runtime.status_interval <= 0:
            return
        now = time.monotonic()
        if now - self.last_status < self.runtime.status_interval:
            return
        self.last_status = now
        if self.status_sink is not None:
            cadence = self.source_cadence.snapshot(now)
            self.status_sink(
                GatewayStatusEvent(
                    protocol_version=1,
                    kind=GatewayEventKind.SNAPSHOT,
                    phase=self.current_phase,
                    timestamp=time.time(),
                    counters=tuple(sorted(self.stats.items())),
                    last_frame_at=self.last_video_frame_at,
                    publisher_running=self.publisher_is_running(),
                    low_publisher_running=(
                        self.low_publisher_is_running()
                    ),
                    source_fps=cadence.fps,
                    source_max_gap_ms=cadence.max_gap_ms,
                    source_frame_age_ms=cadence.frame_age_ms,
                )
            )

    def run(
        self,
        stop_requested: Callable[[], bool] | None = None,
    ) -> int:
        start = time.monotonic()
        try:
            if stop_requested is not None and stop_requested():
                return 0
            self.open()
            self.maybe_send_direct_punch()
            while True:
                if stop_requested is not None and stop_requested():
                    self.flush_video_acks()
                    return 0
                if self.runtime.run_seconds and time.monotonic() - start >= self.runtime.run_seconds:
                    self.flush_video_acks()
                    return 0
                self.maybe_log_status()
                self.maybe_send_direct_punch()
                sockets = [sock for sock in (self.main_socket, self.rendezvous_socket) if sock is not None]
                readable, _, _ = select.select(sockets, [], [], 0.025)
                for sock in readable:
                    try:
                        datagram, sender = sock.recvfrom(65535)
                    except (TimeoutError, socket.timeout):
                        continue
                    if sock is self.rendezvous_socket:
                        self.handle_rendezvous(datagram, sender)
                    else:
                        self.handle_peer_packet(datagram, sender)
                self.maybe_flush_video_acks()
                self.maybe_expire_media_gaps()
                self.maybe_reset_silent_peer()
                self.maybe_send_session_start()
                self.maybe_send_devinfo_fallback()
                if self.peer_addr is not None and time.monotonic() - self.last_activity > 1.0:
                    self.send_main(build_alive(), self.peer_addr)
                    self.last_activity = time.monotonic()
                self.maybe_send_pending_video_start()
                self.maybe_send_stream_maintenance()
        except Exception as exc:
            self.emit_status(GatewayPhase.ERROR, str(exc))
            raise
        finally:
            self.flush_video_acks()
            self.close()
