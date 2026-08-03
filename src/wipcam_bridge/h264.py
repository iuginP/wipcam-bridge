from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class FrameCadenceSnapshot:
    sample_count: int
    fps: float | None
    max_gap_ms: float | None
    frame_age_ms: float | None


class FrameCadence:
    """Bounded rolling measurements for completed source video frames."""

    def __init__(
        self,
        *,
        window_seconds: float = 10.0,
        max_samples: int = 1200,
    ) -> None:
        if window_seconds <= 0:
            raise ValueError("cadence window must be positive")
        if max_samples < 2:
            raise ValueError("cadence sample limit must be at least two")
        self.window_seconds = window_seconds
        self._observed_at: deque[float] = deque(maxlen=max_samples)

    def observe(self, observed_at: float) -> None:
        self._observed_at.append(observed_at)
        self._prune(observed_at)

    def snapshot(self, now: float) -> FrameCadenceSnapshot:
        self._prune(now)
        sample_count = len(self._observed_at)
        if sample_count == 0:
            return FrameCadenceSnapshot(0, None, None, None)
        frame_age_ms = max(0.0, now - self._observed_at[-1]) * 1000.0
        if sample_count < 2:
            return FrameCadenceSnapshot(
                sample_count,
                None,
                None,
                frame_age_ms,
            )
        elapsed = self._observed_at[-1] - self._observed_at[0]
        fps = (sample_count - 1) / elapsed if elapsed > 0 else None
        timestamps = tuple(self._observed_at)
        max_gap_ms = max(
            current - previous
            for previous, current in zip(timestamps, timestamps[1:])
        ) * 1000.0
        return FrameCadenceSnapshot(
            sample_count,
            fps,
            max_gap_ms,
            frame_age_ms,
        )

    def clear(self) -> None:
        self._observed_at.clear()

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._observed_at and self._observed_at[0] < cutoff:
            self._observed_at.popleft()


@dataclass(slots=True)
class StreamHealth:
    saw_sps: bool = False
    saw_pps: bool = False
    saw_idr: bool = False
    width: int | None = None
    height: int | None = None

    @property
    def ready(self) -> bool:
        return self.saw_sps and self.saw_pps and self.saw_idr

    def observe(self, payload: bytes) -> None:
        for nal in iter_annex_b_nalus(payload):
            if not nal:
                continue
            nal_type = nal[0] & 0x1F
            if nal_type == 7:
                self.saw_sps = True
                resolution = parse_sps_resolution(nal)
                if resolution is not None:
                    self.width, self.height = resolution
            elif nal_type == 8:
                self.saw_pps = True
            elif nal_type == 5:
                self.saw_idr = True


def extract_h264_payload(channel_payload: bytes) -> bytes:
    if len(channel_payload) >= 24 and channel_payload[20:24] == b"\x00\x00\x00\x01":
        return channel_payload[20:]
    return channel_payload


def iter_annex_b_nalus(payload: bytes) -> list[bytes]:
    starts: list[tuple[int, int]] = []
    offset = 0
    while offset < len(payload) - 3:
        if payload[offset : offset + 4] == b"\x00\x00\x00\x01":
            starts.append((offset, 4))
            offset += 4
            continue
        if payload[offset : offset + 3] == b"\x00\x00\x01":
            starts.append((offset, 3))
            offset += 3
            continue
        offset += 1
    nalus: list[bytes] = []
    for index, (start, marker_len) in enumerate(starts):
        nal_start = start + marker_len
        nal_end = starts[index + 1][0] if index + 1 < len(starts) else len(payload)
        if nal_start < nal_end:
            nalus.append(payload[nal_start:nal_end])
    return nalus


class BitReader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.bit_offset = 0

    def read_bits(self, count: int) -> int:
        value = 0
        for _ in range(count):
            byte_index = self.bit_offset // 8
            if byte_index >= len(self.data):
                raise ValueError("not enough bits")
            bit_index = 7 - (self.bit_offset % 8)
            value = (value << 1) | ((self.data[byte_index] >> bit_index) & 1)
            self.bit_offset += 1
        return value

    def read_bool(self) -> bool:
        return bool(self.read_bits(1))

    def read_ue(self) -> int:
        zeros = 0
        while self.read_bits(1) == 0:
            zeros += 1
            if zeros > 31:
                raise ValueError("invalid exponential-Golomb code")
        if zeros == 0:
            return 0
        return (1 << zeros) - 1 + self.read_bits(zeros)

    def read_se(self) -> int:
        code_num = self.read_ue()
        value = (code_num + 1) // 2
        return -value if code_num % 2 == 0 else value


def remove_emulation_prevention(data: bytes) -> bytes:
    output = bytearray()
    index = 0
    while index < len(data):
        if index + 2 < len(data) and data[index] == 0 and data[index + 1] == 0 and data[index + 2] == 3:
            output.extend(data[index : index + 2])
            index += 3
            continue
        output.append(data[index])
        index += 1
    return bytes(output)


def parse_sps_resolution(nal: bytes) -> tuple[int, int] | None:
    if not nal or nal[0] & 0x1F != 7:
        return None
    try:
        reader = BitReader(remove_emulation_prevention(nal[1:]))
        profile_idc = reader.read_bits(8)
        reader.read_bits(8)
        reader.read_bits(8)
        reader.read_ue()
        chroma_format_idc = 1
        if profile_idc in {100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135}:
            chroma_format_idc = reader.read_ue()
            if chroma_format_idc == 3:
                reader.read_bool()
            reader.read_ue()
            reader.read_ue()
            reader.read_bool()
            if reader.read_bool():
                scaling_list_count = 12 if chroma_format_idc == 3 else 8
                for index in range(scaling_list_count):
                    if reader.read_bool():
                        _skip_scaling_list(reader, 64 if index >= 6 else 16)
        reader.read_ue()
        pic_order_cnt_type = reader.read_ue()
        if pic_order_cnt_type == 0:
            reader.read_ue()
        elif pic_order_cnt_type == 1:
            reader.read_bool()
            reader.read_se()
            reader.read_se()
            for _ in range(reader.read_ue()):
                reader.read_se()
        reader.read_ue()
        reader.read_bool()
        pic_width_in_mbs_minus1 = reader.read_ue()
        pic_height_in_map_units_minus1 = reader.read_ue()
        frame_mbs_only_flag = reader.read_bool()
        if not frame_mbs_only_flag:
            reader.read_bool()
        reader.read_bool()
        frame_crop_left_offset = 0
        frame_crop_right_offset = 0
        frame_crop_top_offset = 0
        frame_crop_bottom_offset = 0
        if reader.read_bool():
            frame_crop_left_offset = reader.read_ue()
            frame_crop_right_offset = reader.read_ue()
            frame_crop_top_offset = reader.read_ue()
            frame_crop_bottom_offset = reader.read_ue()
        crop_unit_x, crop_unit_y = _crop_units(chroma_format_idc, frame_mbs_only_flag)
        width = ((pic_width_in_mbs_minus1 + 1) * 16) - (
            crop_unit_x * (frame_crop_left_offset + frame_crop_right_offset)
        )
        height = ((2 - int(frame_mbs_only_flag)) * (pic_height_in_map_units_minus1 + 1) * 16) - (
            crop_unit_y * (frame_crop_top_offset + frame_crop_bottom_offset)
        )
        if width <= 0 or height <= 0:
            return None
        return width, height
    except ValueError:
        return None


def _skip_scaling_list(reader: BitReader, size: int) -> None:
    last_scale = 8
    next_scale = 8
    for index in range(size):
        if next_scale:
            delta_scale = reader.read_se()
            next_scale = (last_scale + delta_scale + 256) % 256
        last_scale = last_scale if next_scale == 0 else next_scale


def _crop_units(chroma_format_idc: int, frame_mbs_only_flag: bool) -> tuple[int, int]:
    if chroma_format_idc == 0:
        return 1, 2 - int(frame_mbs_only_flag)
    if chroma_format_idc == 1:
        return 2, 2 * (2 - int(frame_mbs_only_flag))
    if chroma_format_idc == 2:
        return 2, 2 - int(frame_mbs_only_flag)
    return 1, 2 - int(frame_mbs_only_flag)
