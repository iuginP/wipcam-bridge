from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class OrderedPackets:
    payloads: tuple[bytes, ...]
    duplicate: bool = False


@dataclass(frozen=True, slots=True)
class ExpiredMediaGap:
    skipped_packets: int
    discarded_packets: int


class MediaPacketOrder:
    """Deliver 16-bit media packet indices once and in sequence."""

    def __init__(self) -> None:
        self._next_index: int | None = None
        self._pending: dict[int, bytes] = {}
        self._gap_started_at: float | None = None

    def receive(
        self,
        index: int,
        payload: bytes,
        *,
        observed_at: float,
    ) -> OrderedPackets:
        if not 0 <= index <= 0xFFFF:
            raise ValueError("media packet index must be 16-bit")
        if self._next_index is None:
            self._next_index = index
        distance = (index - self._next_index) & 0xFFFF
        if distance >= 0x8000 or index in self._pending:
            return OrderedPackets((), duplicate=True)
        self._pending[index] = payload
        ordered: list[bytes] = []
        while self._next_index in self._pending:
            ordered.append(self._pending.pop(self._next_index))
            self._next_index = (self._next_index + 1) & 0xFFFF
        if self._pending:
            if self._gap_started_at is None:
                self._gap_started_at = observed_at
        else:
            self._gap_started_at = None
        return OrderedPackets(tuple(ordered))

    def expire_gap(
        self,
        *,
        now: float,
        max_age: float,
    ) -> ExpiredMediaGap | None:
        if max_age <= 0:
            raise ValueError("media gap age must be positive")
        if (
            self._next_index is None
            or self._gap_started_at is None
            or now - self._gap_started_at < max_age
        ):
            return None
        distances = {
            index: (index - self._next_index) & 0xFFFF
            for index in self._pending
        }
        skipped_packets = min(distances.values())
        furthest_index = max(distances, key=distances.get)
        discarded_packets = len(self._pending)
        self._pending.clear()
        self._next_index = (furthest_index + 1) & 0xFFFF
        self._gap_started_at = None
        return ExpiredMediaGap(
            skipped_packets=skipped_packets,
            discarded_packets=discarded_packets,
        )

    def clear(self) -> None:
        self._next_index = None
        self._pending.clear()
        self._gap_started_at = None
