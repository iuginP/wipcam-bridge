from __future__ import annotations

import socket
import time
from dataclasses import dataclass

from .wai import WAI0_REQUEST, WaiCameraResponse, parse_wai1


@dataclass(slots=True)
class DiscoveryResult:
    candidates: list[WaiCameraResponse]
    raw_packets: list[dict[str, object]]
    destinations: list[str]
    bound_port: int


def discover_cameras(
    *,
    bind_ip: str,
    broadcast_ip: str = "255.255.255.255",
    discovery_port: int = 7200,
    timeout: float = 2.0,
    target_ips: list[str] | None = None,
) -> DiscoveryResult:
    destinations = [broadcast_ip]
    for target_ip in target_ips or []:
        if target_ip not in destinations:
            destinations.append(target_ip)

    candidates: list[WaiCameraResponse] = []
    raw_packets: list[dict[str, object]] = []
    seen: set[tuple[str, str, int | None]] = set()

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind((bind_ip, discovery_port))
        sock.settimeout(0.2)

        for destination in destinations:
            sock.sendto(WAI0_REQUEST, (destination, discovery_port))

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                payload, (source_ip, source_port) = sock.recvfrom(4096)
            except TimeoutError:
                continue

            raw_packets.append(
                {
                    "source_ip": source_ip,
                    "source_port": source_port,
                    "payload_hex": payload.hex(),
                }
            )
            try:
                candidate = parse_wai1(
                    payload,
                    source_ip=source_ip,
                    source_port=source_port,
                )
            except ValueError:
                continue

            key = (candidate.did, candidate.source_ip or "", candidate.source_port)
            if key in seen:
                continue
            seen.add(key)
            candidates.append(candidate)

        return DiscoveryResult(
            candidates=candidates,
            raw_packets=raw_packets,
            destinations=destinations,
            bound_port=sock.getsockname()[1],
        )
