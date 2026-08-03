from __future__ import annotations

import socket
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol

from .pppp import (
    MSG_DEV_LGN,
    MSG_DEV_LGN_ACK,
    MSG_HELLO,
    build_hello_ack,
    build_pppp_packet,
    build_punch_to,
    parse_pppp_packet,
)


@dataclass(frozen=True, slots=True)
class RendezvousRoute:
    camera_id: str
    camera_ip: str
    worker_ip: str
    worker_port: int


@dataclass(frozen=True, slots=True)
class RendezvousBrokerSnapshot:
    route_count: int
    ambiguous_camera_ips: tuple[str, ...]
    datagrams_received: int
    replies_sent: int
    unknown_senders: int
    ambiguous_senders: int
    malformed_datagrams: int
    unsupported_datagrams: int
    socket_errors: int
    last_error: str | None


@dataclass(frozen=True, slots=True)
class _RouteTable:
    routes: Mapping[str, RendezvousRoute]
    ambiguous_camera_ips: frozenset[str]


class DatagramSocket(Protocol):
    def bind(self, address: tuple[str, int]) -> None: ...

    def setblocking(self, flag: bool) -> None: ...

    def getsockname(self) -> tuple[str, int]: ...

    def recvfrom(self, size: int) -> tuple[bytes, tuple[str, int]]: ...

    def sendto(self, payload: bytes, target: tuple[str, int]) -> int: ...

    def close(self) -> None: ...


class RendezvousBroker:
    def __init__(
        self,
        bind_ip: str,
        port: int,
        *,
        socket_factory: Callable[[], DatagramSocket] | None = None,
        max_datagrams_per_poll: int = 256,
    ) -> None:
        if max_datagrams_per_poll < 1:
            raise ValueError("max datagrams per poll must be positive")
        self.bind_ip = bind_ip
        self.port = port
        self.max_datagrams_per_poll = max_datagrams_per_poll
        self._socket_factory = socket_factory or (
            lambda: socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        )
        self._socket: DatagramSocket | None = None
        self._route_table = _RouteTable(MappingProxyType({}), frozenset())
        self._datagrams_received = 0
        self._replies_sent = 0
        self._unknown_senders = 0
        self._ambiguous_senders = 0
        self._malformed_datagrams = 0
        self._unsupported_datagrams = 0
        self._socket_errors = 0
        self._last_error: str | None = None

    @property
    def address(self) -> tuple[str, int]:
        if self._socket is None:
            raise RuntimeError("rendezvous broker is not open")
        host, port = self._socket.getsockname()
        return str(host), int(port)

    def replace_routes(self, routes: Iterable[RendezvousRoute]) -> None:
        replacement: dict[str, RendezvousRoute] = {}
        ambiguous: set[str] = set()
        for route in routes:
            if route.camera_ip in ambiguous:
                continue
            existing = replacement.get(route.camera_ip)
            if existing is not None and existing.camera_id != route.camera_id:
                replacement.pop(route.camera_ip)
                ambiguous.add(route.camera_ip)
                continue
            replacement[route.camera_ip] = route
        self._route_table = _RouteTable(
            MappingProxyType(replacement),
            frozenset(ambiguous),
        )

    def open(self) -> None:
        if self._socket is not None:
            return
        sock = self._socket_factory()
        try:
            sock.bind((self.bind_ip, self.port))
            sock.setblocking(False)
        except OSError as exc:
            self._socket_errors += 1
            self._last_error = str(exc)
            sock.close()
            raise
        self._socket = sock

    def poll(self) -> None:
        if self._socket is None:
            raise RuntimeError("rendezvous broker is not open")
        for _datagram_index in range(self.max_datagrams_per_poll):
            try:
                datagram, sender = self._socket.recvfrom(65535)
            except BlockingIOError:
                return
            except OSError as exc:
                self._socket_errors += 1
                self._last_error = str(exc)
                return
            self._datagrams_received += 1
            route_table = self._route_table
            if sender[0] in route_table.ambiguous_camera_ips:
                self._ambiguous_senders += 1
                self._last_error = (
                    "ambiguous rendezvous routes for camera IP "
                    f"{sender[0]}"
                )
                continue
            route = route_table.routes.get(sender[0])
            if route is None:
                self._unknown_senders += 1
                self._last_error = (
                    f"no rendezvous route for camera IP {sender[0]}"
                )
                continue
            try:
                packet = parse_pppp_packet(datagram)
            except ValueError as exc:
                self._malformed_datagrams += 1
                self._last_error = str(exc)
                continue
            if packet.message_type == MSG_HELLO:
                self._send(
                    build_hello_ack(route.worker_ip, route.worker_port),
                    sender,
                )
            elif packet.message_type == MSG_DEV_LGN:
                self._send(
                    build_pppp_packet(
                        MSG_DEV_LGN_ACK,
                        b"\x00\x00\x00\x00",
                    ),
                    sender,
                )
                offer = build_punch_to(route.worker_ip, route.worker_port)
                self._send(offer, sender)
                self._send(offer, sender)
            else:
                self._unsupported_datagrams += 1
                self._last_error = (
                    "unsupported rendezvous message type "
                    f"0x{packet.message_type:02x}"
                )

    def _send(self, payload: bytes, target: tuple[str, int]) -> None:
        assert self._socket is not None
        try:
            self._socket.sendto(payload, target)
        except OSError as exc:
            self._socket_errors += 1
            self._last_error = str(exc)
            return
        self._replies_sent += 1

    def snapshot(self) -> RendezvousBrokerSnapshot:
        route_table = self._route_table
        return RendezvousBrokerSnapshot(
            route_count=len(route_table.routes),
            ambiguous_camera_ips=tuple(
                sorted(route_table.ambiguous_camera_ips)
            ),
            datagrams_received=self._datagrams_received,
            replies_sent=self._replies_sent,
            unknown_senders=self._unknown_senders,
            ambiguous_senders=self._ambiguous_senders,
            malformed_datagrams=self._malformed_datagrams,
            unsupported_datagrams=self._unsupported_datagrams,
            socket_errors=self._socket_errors,
            last_error=self._last_error,
        )

    def close(self) -> None:
        if self._socket is not None:
            self._socket.close()
            self._socket = None
        self._route_table = _RouteTable(MappingProxyType({}), frozenset())
