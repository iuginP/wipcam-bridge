"""Decode the channel-0 control conversation of a PPPP camera session from a pcap.

Usage (inside the wipcam-service container, which has the dependencies):
    python3 tools/decode_pcap_ioctrl.py capture.pcap CAMERA_IP

The camera security code is asked interactively (not echoed, not stored).
It is needed to derive the session key from the AUTH_OK token and decrypt
the IOCTRL headers. Output lists every control message in order, which is
what is needed to compare the official app with wipcam-bridge.
"""
from __future__ import annotations

import getpass
import struct
import sys

from wipcam_bridge.crypto import (
    AUTH_TYPE_OK,
    decrypt_ioctrl_message,
    derive_session_key,
    parse_auth_message,
)

KNOWN_TYPES = {
    1: "VIDEO_START",
    2: "VIDEO_STOP",
    3: "AUDIO_START",
    4: "AUDIO_STOP",
    5: "DEVINFO_REQ",
    6: "DEVINFO_RESP",
    17: "GET_ON_OFF_VALUE_REQ",
    18: "GET_ON_OFF_VALUE_RESP",
    0x17: "SET_VIDEO_PARAMETER_REQ",
    0x18: "SET_VIDEO_PARAMETER_RESP",
    21: "CHANGE_SECURITY_CODE_REQ",
    22: "CHANGE_SECURITY_CODE_RESP",
    53: "PUSH_APP_UTC_TIME",
    101: "VIDEO_BUSY_RESP",
}
AUTH_NAMES = {1: "REQ", 2: "RESP", 3: "OK", 4: "FAILED"}


def udp_packets(path: str):
    data = open(path, "rb").read()
    endian = "<" if data[:4] in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1") else ">"
    linktype = struct.unpack(endian + "I", data[20:24])[0]
    offset, t0 = 24, None
    while offset + 16 <= len(data):
        sec, usec, caplen, _ = struct.unpack(endian + "IIII", data[offset : offset + 16])
        offset += 16
        frame = data[offset : offset + caplen]
        offset += caplen
        t = sec + usec / 1e6
        t0 = t if t0 is None else t0
        if linktype == 1:
            ethertype = struct.unpack(">H", frame[12:14])[0]
            ip = frame[18:] if ethertype == 0x8100 else frame[14:]
        elif linktype == 113:
            ip = frame[16:]
        elif linktype == 276:
            ip = frame[20:]
        else:
            ip = frame
        if len(ip) < 20 or ip[0] >> 4 != 4 or ip[9] != 17:
            continue
        ihl = (ip[0] & 15) * 4
        src = ".".join(map(str, ip[12:16]))
        dst = ".".join(map(str, ip[16:20]))
        sport, dport = struct.unpack(">HH", ip[ihl : ihl + 4])
        yield t - t0, (src, sport), (dst, dport), ip[ihl + 8 :]


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    path, camera_ip = sys.argv[1], sys.argv[2]
    security_code = getpass.getpass("camera security code: ")
    seen: set[tuple] = set()
    session_keys: dict[tuple, bytes] = {}
    for t, src, dst, payload in udp_packets(path):
        if camera_ip not in (src[0], dst[0]):
            continue
        if len(payload) < 8 or payload[0] != 0xF1 or payload[1] != 0xD0:
            continue
        if payload[4] != 0xD1 or payload[5] != 0:
            continue  # only channel 0 (control)
        index = struct.unpack(">H", payload[6:8])[0]
        dedupe = (src, dst, index)
        if dedupe in seen:
            continue  # retransmission or duplicate capture
        seen.add(dedupe)
        peer = tuple(sorted((src, dst)))
        direction = "cam->app" if src[0] == camera_ip else "app->cam"
        body = payload[8:]
        while len(body) >= 4:
            size = int.from_bytes(body[0:3], "little")
            stream_type = body[3]
            message, body = body[: 4 + size], body[4 + size :]
            prefix = f"{t:8.3f} {direction} idx={index:<4} stream={stream_type}"
            if stream_type == 1:
                auth = parse_auth_message(message)
                print(f"{prefix} AUTH_{AUTH_NAMES.get(auth.auth_type, auth.auth_type)}")
                if auth.auth_type == AUTH_TYPE_OK:
                    session_keys[peer] = derive_session_key(security_code, auth.token)
            elif stream_type == 4 and peer in session_keys:
                io = decrypt_ioctrl_message(message, session_keys[peer])
                name = KNOWN_TYPES.get(io.ioctrl_type, "?")
                print(
                    f"{prefix} IOCTRL type={io.ioctrl_type} (0x{io.ioctrl_type:04x} {name}) "
                    f"len={len(io.body)} body={io.body[:48].hex()}{'…' if len(io.body) > 48 else ''}"
                )
            else:
                print(f"{prefix} raw={message[:32].hex()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
