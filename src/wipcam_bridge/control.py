from __future__ import annotations

import select
import socket
import time
from dataclasses import dataclass

from .camera_runtime import GatewayPhase, GatewayRuntimeConfig, StatusSink
from .crypto import STREAM_TYPE_AUTH, STREAM_TYPE_IOCTRL, decrypt_ioctrl_message
from .gateway import (
    DEVINFO_TO_VIDEO_START_DELAY,
    IOCTRL_TYPE_DEVINFO_RESP,
    IOCTRL_TYPE_GET_ON_OFF_VALUE_RESP,
    GatewaySession,
)
from .pppp import build_alive, build_close


IOCTRL_TYPE_CHANGE_SECURITY_CODE_REQ = 21
IOCTRL_TYPE_CHANGE_SECURITY_CODE_RESP = 22


@dataclass(slots=True)
class ControlResult:
    ok: bool
    changed: bool
    detail: str


def encode_security_code_field(security_code: str) -> bytes:
    raw = security_code.encode("ascii", errors="strict")
    if not raw:
        raise ValueError("security code is required")
    if len(raw) > 16:
        raise ValueError("security code must be at most 16 ASCII bytes")
    return raw.ljust(32, b"\x00")


def build_security_code_change_body(old_security_code: str, new_security_code: str) -> bytes:
    return encode_security_code_field(old_security_code) + encode_security_code_field(new_security_code)


class ControlSession(GatewaySession):
    def __init__(
        self,
        runtime: GatewayRuntimeConfig,
        *,
        new_security_code: str | None = None,
        status_sink: StatusSink | None = None,
    ) -> None:
        super().__init__(runtime, status_sink)
        self.new_security_code = new_security_code
        self.completed = False
        self.changed = False
        self.failed_detail = ""
        self.result_detail = ""
        self.waiting_for_first_video = False

    def send_startup_ioctrls(self) -> None:
        super().send_startup_ioctrls()

    def close_peer(self) -> None:
        if self.peer_addr is not None:
            self.send_main(build_close(), self.peer_addr)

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
                return
            if message.ioctrl_type == IOCTRL_TYPE_DEVINFO_RESP:
                if self.new_security_code is None:
                    self.completed = True
                    self.result_detail = "authenticated and devinfo verified"
                    self.logger.info("connection validation complete")
                    self.close_peer()
                    return
                body = build_security_code_change_body(self.security_code, self.new_security_code)
                self.send_ioctrl(IOCTRL_TYPE_CHANGE_SECURITY_CODE_REQ, body, xor_key=0x0E)
                self.logger.info("security code change requested")
                return
            if message.ioctrl_type == IOCTRL_TYPE_CHANGE_SECURITY_CODE_RESP:
                if len(message.body) >= 4 and message.body[:4] == b"\x00\x00\x00\x00":
                    self.changed = True
                    self.waiting_for_first_video = True
                    self.result_detail = "security code changed; waiting for first video"
                    self.schedule_video_start(delay=DEVINFO_TO_VIDEO_START_DELAY)
                    self.logger.info("security code changed; waiting for first video")
                else:
                    self.failed_detail = f"security code change failed: {message.body.hex()}"
                    self.logger.error("%s", self.failed_detail)

    def maybe_complete_first_time_setup(self) -> None:
        if not self.waiting_for_first_video:
            return
        if self.stats["video_packets"] <= 0:
            return
        self.waiting_for_first_video = False
        self.completed = True
        self.result_detail = "security code changed and first video verified"
        self.logger.info("first-time setup complete: first video verified")
        self.close_peer()

    def run(self) -> ControlResult:
        start = time.monotonic()
        self.logger.debug(
            "control session starting camera=%s ip=%s pin_change=%s timeout=%.1fs",
            self.did, self.camera_ip, self.new_security_code is not None, self.runtime.run_seconds,
        )
        try:
            self.open()
            self.maybe_send_direct_punch()
            while True:
                if self.completed:
                    self.logger.debug("control session completed changed=%s packets=%s", self.changed, self.stats["video_packets"])
                    return ControlResult(ok=True, changed=self.changed, detail=self.result_detail)
                if self.failed_detail:
                    self.logger.debug(
                        "control session failed changed=%s video_packets=%s detail=%s",
                        self.changed,
                        self.stats["video_packets"],
                        self.failed_detail,
                    )
                    return ControlResult(ok=False, changed=False, detail=self.failed_detail)
                if time.monotonic() - start >= self.runtime.run_seconds:
                    self.logger.debug("control session timed out changed=%s video_packets=%s", self.changed, self.stats["video_packets"])
                    return ControlResult(ok=False, changed=False, detail="control session timed out")

                self.maybe_send_direct_punch()
                self.maybe_send_session_start()
                self.maybe_send_devinfo_fallback()
                self.maybe_send_pending_video_start()
                self.maybe_complete_first_time_setup()
                sockets = [sock for sock in (self.main_socket, self.rendezvous_socket) if sock is not None]
                readable, _, _ = select.select(sockets, [], [], 0.025)
                for sock in readable:
                    try:
                        datagram, sender = sock.recvfrom(65535)
                    except (TimeoutError, socket.timeout):
                        continue
                    try:
                        if sock is self.rendezvous_socket:
                            self.handle_rendezvous(datagram, sender)
                        else:
                            self.handle_peer_packet(datagram, sender)
                    except RuntimeError as exc:
                        return ControlResult(ok=False, changed=False, detail=str(exc))

                self.maybe_flush_video_acks()
                self.maybe_complete_first_time_setup()
                if self.peer_addr is not None and time.monotonic() - self.last_activity > 1.0:
                    self.send_main(build_alive(), self.peer_addr)
                    self.last_activity = time.monotonic()
        except Exception as exc:
            self.emit_status(GatewayPhase.ERROR, str(exc))
            raise
        finally:
            self.flush_video_acks()
            self.close()
