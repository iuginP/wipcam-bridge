from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class EncoderProfile:
    width: int
    height: int
    fps: int
    bitrate_kbps: int


@dataclass(frozen=True, slots=True)
class PersistentQualityConfig:
    value: int
    label: str
    main: EncoderProfile
    sub: EncoderProfile


MAPPED_PERSISTENT_QUALITIES = (
    PersistentQualityConfig(
        value=2,
        label="Baseline",
        main=EncoderProfile(1280, 720, 20, 1536),
        sub=EncoderProfile(640, 480, 20, 256),
    ),
    PersistentQualityConfig(
        value=4,
        label="Higher substream bitrate",
        main=EncoderProfile(1280, 720, 20, 1536),
        sub=EncoderProfile(640, 480, 20, 768),
    ),
    PersistentQualityConfig(
        value=6,
        label="Higher substream bitrate (alternate)",
        main=EncoderProfile(1280, 720, 20, 1536),
        sub=EncoderProfile(640, 480, 20, 768),
    ),
    PersistentQualityConfig(
        value=5,
        label="Reduced main-stream cadence",
        main=EncoderProfile(1280, 720, 10, 1024),
        sub=EncoderProfile(640, 480, 20, 256),
    ),
)

_QUALITY_BY_VALUE = {
    quality.value: quality for quality in MAPPED_PERSISTENT_QUALITIES
}


def mapped_persistent_quality(value: int) -> PersistentQualityConfig:
    try:
        return _QUALITY_BY_VALUE[value]
    except KeyError as exc:
        supported = ", ".join(
            str(quality.value) for quality in MAPPED_PERSISTENT_QUALITIES
        )
        raise ValueError(
            f"persistent video quality must be one of {supported}"
        ) from exc
