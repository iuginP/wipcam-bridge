from __future__ import annotations

from dataclasses import dataclass

WAI0_REQUEST = bytes.fromhex(
    "574149300020000000000000000000000000000000000000a89eb6cf00000000"
)


@dataclass(slots=True)
class WaiCameraResponse:
    did: str
    label: str
    raw_hex: str
    payload_length: int
    source_ip: str | None = None
    source_port: int | None = None
    header_hex: str = ""
    trailer_hex: str = ""


def is_wai1(payload: bytes) -> bool:
    return payload.startswith(b"WAI1")


def _decode_c_string(raw: bytes) -> str:
    return raw.split(b"\x00", 1)[0].decode("ascii", errors="ignore").strip()


def parse_wai1(
    payload: bytes,
    *,
    source_ip: str | None = None,
    source_port: int | None = None,
) -> WaiCameraResponse:
    if not is_wai1(payload):
        raise ValueError("payload does not start with WAI1")
    if len(payload) < 112:
        raise ValueError(f"WAI1 payload too short: {len(payload)}")

    did = _decode_c_string(payload[16:48])
    label = _decode_c_string(payload[48:112])
    if not did:
        raise ValueError("WAI1 payload missing DID")

    return WaiCameraResponse(
        did=did,
        label=label,
        raw_hex=payload.hex(),
        payload_length=len(payload),
        source_ip=source_ip,
        source_port=source_port,
        header_hex=payload[:16].hex(),
        trailer_hex=payload[-4:].hex(),
    )
