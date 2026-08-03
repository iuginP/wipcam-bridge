from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Protocol


class GatewayPhase(str, Enum):
    CREATED = "created"
    STARTING = "starting"
    CONNECTING = "connecting"
    AUTHENTICATING = "authenticating"
    AUTHENTICATED = "authenticated"
    STREAMING = "streaming"
    STOPPING = "stopping"
    STOPPED = "stopped"
    ERROR = "error"


class GatewayEventKind(str, Enum):
    TRANSITION = "transition"
    SNAPSHOT = "snapshot"
    LOG = "log"


@dataclass(frozen=True, slots=True)
class GatewayStatusEvent:
    protocol_version: int
    kind: GatewayEventKind
    phase: GatewayPhase
    timestamp: float
    detail: str | None = None
    level: str | None = None
    counters: tuple[tuple[str, int], ...] = ()
    last_frame_at: float | None = None
    publisher_running: bool = False
    low_publisher_running: bool = False
    source_fps: float | None = None
    source_max_gap_ms: float | None = None
    source_frame_age_ms: float | None = None


class StatusSink(Protocol):
    def __call__(self, event: GatewayStatusEvent) -> None: ...


class WorkerCommandKind(str, Enum):
    STOP = "stop"
    SNAPSHOT_STATUS = "snapshot_status"
    SET_VIDEO_PROFILE = "set_video_profile"
    SET_PERSISTENT_VIDEO_QUALITY = "set_persistent_video_quality"


@dataclass(frozen=True, slots=True)
class WorkerCommand:
    protocol_version: int
    kind: WorkerCommandKind
    request_id: str | None = None
    video_profile: str | None = None
    persistent_video_quality: int | None = None


class WorkerEventKind(str, Enum):
    STATUS = "status"
    CLEAN_EXIT = "clean_exit"
    FATAL_ERROR = "fatal_error"
    COMMAND_RESULT = "command_result"


_SAFE_STREAM_SUFFIX = re.compile(r"^-[a-z0-9][a-z0-9_-]{0,31}$")
_SAFE_VIDEO_BITRATE = re.compile(r"^[1-9][0-9]{1,5}k$")
_LOW_STREAM_PRESETS = {
    "ultrafast",
    "superfast",
    "veryfast",
    "faster",
    "fast",
    "medium",
}


@dataclass(frozen=True, slots=True)
class LowStreamConfig:
    suffix: str = "-sub"
    width: int = 640
    height: int = 360
    fps: int = 10
    bitrate: str = "512k"
    preset: str = "veryfast"

    def __post_init__(self) -> None:
        if not _SAFE_STREAM_SUFFIX.fullmatch(self.suffix):
            raise ValueError("low stream suffix is invalid")
        if (
            self.width <= 0
            or self.height <= 0
            or self.width % 2
            or self.height % 2
        ):
            raise ValueError(
                "low stream dimensions must be positive even integers"
            )
        if not 1 <= self.fps <= 60:
            raise ValueError("low stream FPS must be between 1 and 60")
        if not _SAFE_VIDEO_BITRATE.fullmatch(self.bitrate):
            raise ValueError("low stream bitrate is invalid")
        if self.preset not in _LOW_STREAM_PRESETS:
            raise ValueError("low stream preset is invalid")


@dataclass(frozen=True, slots=True)
class WorkerEvent:
    protocol_version: int
    kind: WorkerEventKind
    camera_id: str
    generation: int
    status: GatewayStatusEvent | None = None
    detail: str | None = None
    request_id: str | None = None
    accepted: bool | None = None


@dataclass(frozen=True, slots=True)
class GatewayRuntimeConfig:
    """Immutable inputs required to run one camera gateway session."""

    did: str
    security_code: str
    camera_ip: str
    local_ip: str
    local_port: int
    camera_ports: tuple[int, ...] = (20100, 20101, 20105, 20106)
    broadcast_ip: str = "255.255.255.255"
    video_profile: str = "default"
    video_profile_selector: int | None = None
    output_path: Path | None = None
    audio_output_path: Path | None = None
    publish_url: str | None = None
    low_publish_url: str | None = None
    low_stream: LowStreamConfig | None = None
    enable_audio: bool = False
    publish_audio: bool = False
    audio_format: str = "s16le"
    audio_sample_rate: int = 8000
    audio_channels: int = 1
    audio_codec: str = "aac"
    audio_bitrate: str = "32k"
    ffmpeg_log_level: str = "error"
    rendezvous_enabled: bool = True
    rendezvous_bind_ip: str = "0.0.0.0"
    rendezvous_port: int = 32100
    lan_rendezvous_enabled: bool = True
    lan_rendezvous_port: int = 32108
    punch_only: bool = False
    status_interval: float = 5.0
    run_seconds: float = 0.0
    connection_full_action: str = "none"
    connection_full_reboot_cooldown: float = 300.0
    telnet_user: str = "root"
    telnet_password: str | None = None
    telnet_reboot_command: str = "reboot"
    telnet_timeout: float = 5.0
    low_resolution_action: str = "none"
    low_resolution_min_width: int = 1280
    low_resolution_min_height: int = 720
    low_resolution_max_video_profile: str = "high"
    low_resolution_max_video_profile_selector: int | None = 2
    low_resolution_retry_cooldown: float = 60.0
    stream_stall_seconds: float = 8.0
    stream_restart_delay: float = 1.0
    session_reset_after_stream_restarts: int = 3

    def __post_init__(self) -> None:
        if not self.did:
            raise ValueError("camera DID is required")
        if not self.security_code:
            raise ValueError("camera security code is required")
        if self.video_profile not in {"default", "high"}:
            raise ValueError("video profile must be 'default' or 'high'")
        for name, selector in (
            ("video profile selector", self.video_profile_selector),
            (
                "low resolution max video profile selector",
                self.low_resolution_max_video_profile_selector,
            ),
        ):
            if selector is not None and not 0 <= selector <= 255:
                raise ValueError(f"{name} must be between 0 and 255")
        if not 0 <= self.local_port <= 65535:
            raise ValueError("local port must be between 0 and 65535")
        if any(not 1 <= port <= 65535 for port in self.camera_ports):
            raise ValueError("camera ports must be between 1 and 65535")
