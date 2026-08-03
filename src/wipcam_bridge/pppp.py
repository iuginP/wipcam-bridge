from __future__ import annotations

import ipaddress
from dataclasses import dataclass


MSG_HELLO = 0x00
MSG_HELLO_ACK = 0x01
MSG_DEV_LGN = 0x10
MSG_DEV_LGN_ACK = 0x11
MSG_LAN_SEARCH = 0x30
MSG_PUNCH_TO = 0x40
MSG_PUNCH = 0x41
MSG_READY = 0x42
MSG_DRW = 0xD0
MSG_DRW_ACK = 0xD1
MSG_ALIVE = 0xE0
MSG_ALIVE_ACK = 0xE1
MSG_CLOSE = 0xF0

CHANNEL_IOCTRL = 0
CHANNEL_VIDEO = 1


@dataclass(slots=True)
class PpppPacket:
    message_type: int
    payload: bytes


@dataclass(slots=True)
class DrwPacket:
    channel: int
    index: int
    payload: bytes


@dataclass(slots=True)
class AppStreamMessage:
    stream_type: int
    payload: bytes
    raw: bytes


def parse_pppp_packet(datagram: bytes) -> PpppPacket:
    if len(datagram) < 4:
        raise ValueError("PPPP packet too short")
    if datagram[0] != 0xF1:
        raise ValueError("invalid PPPP magic")
    message_type = datagram[1]
    payload_length = int.from_bytes(datagram[2:4], "big")
    if len(datagram) != 4 + payload_length:
        raise ValueError("PPPP payload length mismatch")
    return PpppPacket(message_type=message_type, payload=datagram[4:])


def build_pppp_packet(message_type: int, payload: bytes = b"") -> bytes:
    return bytes([0xF1, message_type]) + len(payload).to_bytes(2, "big") + payload


def parse_drw_packet(payload: bytes) -> DrwPacket:
    if len(payload) < 4 or payload[0] != 0xD1:
        raise ValueError("invalid DRW payload")
    channel = payload[1]
    index = int.from_bytes(payload[2:4], "big")
    return DrwPacket(channel=channel, index=index, payload=payload[4:])


def build_drw_data(channel: int, index: int, payload: bytes) -> bytes:
    drw = bytes([0xD1, channel]) + index.to_bytes(2, "big") + payload
    return build_pppp_packet(MSG_DRW, drw)


def build_drw_ack(channel: int, indices: list[int]) -> bytes:
    payload = bytearray([0xD1, channel])
    payload.extend(len(indices).to_bytes(2, "big"))
    for index in indices:
        payload.extend(index.to_bytes(2, "big"))
    return build_pppp_packet(MSG_DRW_ACK, bytes(payload))


def build_alive() -> bytes:
    return build_pppp_packet(MSG_ALIVE)


def build_alive_ack() -> bytes:
    return build_pppp_packet(MSG_ALIVE_ACK)


def build_close() -> bytes:
    return build_pppp_packet(MSG_CLOSE)


def did_peer_payload(did: str) -> bytes:
    parts = did.split("-")
    if len(parts) != 3:
        raise ValueError(f"unexpected DID format: {did}")
    prefix, serial, suffix = parts
    prefix_bytes = prefix.encode("ascii", errors="strict")
    suffix_bytes = suffix.encode("ascii", errors="strict")
    if (
        len(prefix_bytes) != 4
        or len(serial) != 6
        or not serial.isdecimal()
        or len(suffix_bytes) != 5
    ):
        raise ValueError(f"unexpected DID format: {did}")
    # Observed payload: prefix + 6x00 + serial as a big-endian uint16 + suffix + 3x00.
    serial_value = int(serial)
    if serial_value > 0xFFFF:
        raise ValueError(f"unexpected DID format: {did}")
    return (
        prefix_bytes
        + (b"\x00" * 6)
        + serial_value.to_bytes(2, "big")
        + suffix_bytes
        + (b"\x00" * 3)
    )


def build_punch(did: str) -> bytes:
    return build_pppp_packet(MSG_PUNCH, did_peer_payload(did))


def build_ready(did: str) -> bytes:
    return build_pppp_packet(MSG_READY, did_peer_payload(did))


def build_punch_to(target_ip: str, target_port: int) -> bytes:
    ip_le = ipaddress.IPv4Address(target_ip).packed[::-1]
    port_le = target_port.to_bytes(2, "little")
    payload = b"\x00\x02" + port_le + ip_le + (b"\x00" * 8)
    return build_pppp_packet(MSG_PUNCH_TO, payload)


def build_hello_ack(target_ip: str, target_port: int) -> bytes:
    packet = bytearray(build_punch_to(target_ip, target_port))
    packet[1] = MSG_HELLO_ACK
    return bytes(packet)


def build_lan_search() -> bytes:
    return build_pppp_packet(MSG_LAN_SEARCH)


def iter_app_stream_messages(channel_payload: bytes) -> list[AppStreamMessage]:
    messages: list[AppStreamMessage] = []
    offset = 0
    while offset < len(channel_payload):
        if len(channel_payload) - offset < 4:
            raise ValueError("truncated app stream header")
        header = channel_payload[offset : offset + 4]
        payload_size = header[0] | (header[1] << 8) | (header[2] << 16)
        total_length = 4 + payload_size
        raw = channel_payload[offset : offset + total_length]
        if len(raw) != total_length:
            raise ValueError("truncated app stream message")
        messages.append(
            AppStreamMessage(
                stream_type=header[3],
                payload=raw[4:],
                raw=raw,
            )
        )
        offset += total_length
    return messages
