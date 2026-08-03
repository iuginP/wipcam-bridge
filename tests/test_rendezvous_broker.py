from __future__ import annotations

import unittest
from dataclasses import dataclass, field

from wipcam_bridge.pppp import (
    MSG_DEV_LGN,
    MSG_HELLO,
    build_hello_ack,
    build_pppp_packet,
)
from wipcam_bridge.rendezvous_broker import RendezvousBroker, RendezvousRoute


@dataclass
class FakeDatagramSocket:
    pending: list[tuple[bytes, tuple[str, int]]] = field(default_factory=list)
    sent: list[tuple[bytes, tuple[str, int]]] = field(default_factory=list)
    bound_address: tuple[str, int] | None = None
    blocking: bool = True
    closed: bool = False
    bind_error: OSError | None = None
    send_error: OSError | None = None

    def bind(self, address: tuple[str, int]) -> None:
        if self.bind_error is not None:
            raise self.bind_error
        self.bound_address = address

    def setblocking(self, flag: bool) -> None:
        self.blocking = flag

    def getsockname(self) -> tuple[str, int]:
        assert self.bound_address is not None
        host, port = self.bound_address
        return host, 32100 if port == 0 else port

    def recvfrom(self, _size: int) -> tuple[bytes, tuple[str, int]]:
        if not self.pending:
            raise BlockingIOError
        return self.pending.pop(0)

    def sendto(self, payload: bytes, target: tuple[str, int]) -> int:
        if self.send_error is not None:
            raise self.send_error
        self.sent.append((payload, target))
        return len(payload)

    def close(self) -> None:
        self.closed = True


class RendezvousBrokerTests(unittest.TestCase):
    def test_poll_budget_prevents_udp_traffic_from_starving_supervision(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
            max_datagrams_per_poll=2,
        )
        route = RendezvousRoute(
            camera_id="camera-a",
            camera_ip="192.0.2.151",
            worker_ip="192.0.2.131",
            worker_port=13000,
        )
        try:
            broker.replace_routes([route])
            broker.open()
            datagrams.pending.extend(
                [
                    (
                        build_pppp_packet(MSG_HELLO),
                        (route.camera_ip, 32100),
                    )
                    for _index in range(3)
                ]
            )

            broker.poll()

            self.assertEqual(broker.snapshot().datagrams_received, 2)
            self.assertEqual(len(datagrams.pending), 1)
        finally:
            broker.close()

    def test_bind_failure_closes_socket_and_reports_the_error(self) -> None:
        datagrams = FakeDatagramSocket(bind_error=OSError("address in use"))
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )

        with self.assertRaisesRegex(OSError, "address in use"):
            broker.open()

        self.assertTrue(datagrams.closed)
        self.assertEqual(broker.snapshot().socket_errors, 1)
        self.assertEqual(broker.snapshot().last_error, "address in use")

    def test_known_camera_hello_advertises_its_worker_endpoint(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "127.0.0.1",
            0,
            socket_factory=lambda: datagrams,
        )
        try:
            broker.replace_routes(
                [
                    RendezvousRoute(
                        camera_id="camera-a",
                        camera_ip="127.0.0.2",
                        worker_ip="127.0.0.1",
                        worker_port=13001,
                    )
                ]
            )
            broker.open()

            datagrams.pending.append(
                (
                    build_pppp_packet(MSG_HELLO),
                    ("127.0.0.2", 24000),
                )
            )
            broker.poll()

            self.assertEqual(
                datagrams.sent,
                [
                    (
                        bytes.fromhex(
                            "f10100100002c9320100007f0000000000000000"
                        ),
                        ("127.0.0.2", 24000),
                    )
                ],
            )
        finally:
            broker.close()

    def test_known_camera_login_receives_ack_and_duplicate_worker_offers(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        try:
            broker.replace_routes(
                [
                    RendezvousRoute(
                        camera_id="camera-a",
                        camera_ip="192.0.2.151",
                        worker_ip="192.0.2.131",
                        worker_port=12688,
                    )
                ]
            )
            broker.open()
            sender = ("192.0.2.151", 32100)
            datagrams.pending.append(
                (build_pppp_packet(MSG_DEV_LGN), sender)
            )

            broker.poll()

            offer = bytes.fromhex(
                "f140001000029031830200c00000000000000000"
            )
            self.assertEqual(
                datagrams.sent,
                [
                    (bytes.fromhex("f111000400000000"), sender),
                    (offer, sender),
                    (offer, sender),
                ],
            )
        finally:
            broker.close()

    def test_four_cameras_are_routed_only_to_their_own_worker_endpoints(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        routes = [
            RendezvousRoute(
                camera_id=f"camera-{index}",
                camera_ip=f"192.0.2.{150 + index}",
                worker_ip="192.0.2.131",
                worker_port=13000 + index,
            )
            for index in range(4)
        ]
        try:
            broker.replace_routes(routes)
            broker.open()
            for route in reversed(routes):
                datagrams.pending.append(
                    (
                        build_pppp_packet(MSG_HELLO),
                        (route.camera_ip, 32100),
                    )
                )

            broker.poll()

            expected = [
                (
                    build_hello_ack(route.worker_ip, route.worker_port),
                    (route.camera_ip, 32100),
                )
                for route in reversed(routes)
            ]
            self.assertEqual(datagrams.sent, expected)
        finally:
            broker.close()

    def test_unknown_sender_is_rejected_and_reported(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        try:
            broker.open()
            datagrams.pending.append(
                (
                    build_pppp_packet(MSG_HELLO),
                    ("192.0.2.250", 32100),
                )
            )

            broker.poll()

            snapshot = broker.snapshot()
            self.assertEqual(datagrams.sent, [])
            self.assertEqual(snapshot.datagrams_received, 1)
            self.assertEqual(snapshot.unknown_senders, 1)
            self.assertEqual(snapshot.replies_sent, 0)
            self.assertEqual(
                snapshot.last_error,
                "no rendezvous route for camera IP 192.0.2.250",
            )
        finally:
            broker.close()

    def test_send_error_is_contained_and_exposed_in_diagnostics(self) -> None:
        datagrams = FakeDatagramSocket(send_error=OSError("network down"))
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        route = RendezvousRoute(
            camera_id="camera-a",
            camera_ip="192.0.2.151",
            worker_ip="192.0.2.131",
            worker_port=13000,
        )
        try:
            broker.replace_routes([route])
            broker.open()
            datagrams.pending.append(
                (
                    build_pppp_packet(MSG_HELLO),
                    (route.camera_ip, 32100),
                )
            )

            broker.poll()

            snapshot = broker.snapshot()
            self.assertEqual(snapshot.replies_sent, 0)
            self.assertEqual(snapshot.socket_errors, 1)
            self.assertEqual(snapshot.last_error, "network down")
        finally:
            broker.close()

    def test_ambiguous_camera_ip_is_rejected_instead_of_cross_routed(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        duplicate_ip = "192.0.2.151"
        try:
            broker.replace_routes(
                [
                    RendezvousRoute(
                        camera_id="camera-a",
                        camera_ip=duplicate_ip,
                        worker_ip="192.0.2.131",
                        worker_port=13000,
                    ),
                    RendezvousRoute(
                        camera_id="camera-b",
                        camera_ip=duplicate_ip,
                        worker_ip="192.0.2.131",
                        worker_port=13001,
                    ),
                ]
            )
            broker.open()
            datagrams.pending.append(
                (
                    build_pppp_packet(MSG_HELLO),
                    (duplicate_ip, 32100),
                )
            )

            broker.poll()

            snapshot = broker.snapshot()
            self.assertEqual(datagrams.sent, [])
            self.assertEqual(snapshot.route_count, 0)
            self.assertEqual(snapshot.ambiguous_camera_ips, (duplicate_ip,))
            self.assertEqual(snapshot.ambiguous_senders, 1)
            self.assertEqual(snapshot.unknown_senders, 0)
            self.assertEqual(
                snapshot.last_error,
                "ambiguous rendezvous routes for camera IP 192.0.2.151",
            )
        finally:
            broker.close()

    def test_malformed_packet_is_reported_without_blocking_later_packets(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        route = RendezvousRoute(
            camera_id="camera-a",
            camera_ip="192.0.2.151",
            worker_ip="192.0.2.131",
            worker_port=13000,
        )
        try:
            broker.replace_routes([route])
            broker.open()
            sender = (route.camera_ip, 32100)
            datagrams.pending.extend(
                [
                    (b"not-pppp", sender),
                    (build_pppp_packet(MSG_HELLO), sender),
                ]
            )

            broker.poll()

            snapshot = broker.snapshot()
            self.assertEqual(
                datagrams.sent,
                [
                    (
                        build_hello_ack(
                            route.worker_ip,
                            route.worker_port,
                        ),
                        sender,
                    )
                ],
            )
            self.assertEqual(snapshot.datagrams_received, 2)
            self.assertEqual(snapshot.malformed_datagrams, 1)
            self.assertIn("invalid PPPP", snapshot.last_error or "")
        finally:
            broker.close()

    def test_route_replacement_is_atomic_and_close_removes_all_routes(self) -> None:
        datagrams = FakeDatagramSocket()
        broker = RendezvousBroker(
            "192.0.2.131",
            32100,
            socket_factory=lambda: datagrams,
        )
        original = RendezvousRoute(
            camera_id="camera-a",
            camera_ip="192.0.2.151",
            worker_ip="192.0.2.131",
            worker_port=13000,
        )
        replacement = RendezvousRoute(
            camera_id="camera-a",
            camera_ip="192.0.2.151",
            worker_ip="192.0.2.131",
            worker_port=13001,
        )
        try:
            broker.replace_routes([original])
            broker.open()
            broker.replace_routes([replacement])
            sender = (replacement.camera_ip, 32100)
            datagrams.pending.append(
                (build_pppp_packet(MSG_HELLO), sender)
            )

            broker.poll()

            self.assertEqual(
                datagrams.sent,
                [
                    (
                        build_hello_ack(
                            replacement.worker_ip,
                            replacement.worker_port,
                        ),
                        sender,
                    )
                ],
            )
        finally:
            broker.close()
            broker.close()

        self.assertTrue(datagrams.closed)
        self.assertEqual(broker.snapshot().route_count, 0)
        with self.assertRaisesRegex(RuntimeError, "not open"):
            _ = broker.address


if __name__ == "__main__":
    unittest.main()
