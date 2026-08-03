from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, replace
from enum import Enum
from functools import wraps
from types import MappingProxyType
from typing import Callable, Mapping, Protocol

from .camera_registry import CameraRecord, CameraRegistry
from .camera_runtime import (
    GatewayEventKind,
    GatewayPhase,
    GatewayRuntimeConfig,
    GatewayStatusEvent,
    WorkerEvent,
    WorkerEventKind,
)
from .mediamtx import MediaPathStatus
from .publishing import local_publish_url
from .rendezvous_broker import RendezvousBrokerSnapshot, RendezvousRoute
from .video_quality import mapped_persistent_quality


def _locked(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)

    return call


class CameraPublicState(str, Enum):
    DISABLED = "disabled"
    STARTING = "starting"
    CONNECTING = "connecting"
    ONLINE = "online"
    RECONNECTING = "reconnecting"
    STOPPING = "stopping"
    CONFIGURATION_ERROR = "configuration_error"


@dataclass(frozen=True, slots=True)
class WorkerLaunchConfig:
    camera_id: str
    revision: str
    generation: int
    runtime: GatewayRuntimeConfig
    stream_key: str = ""


@dataclass(frozen=True, slots=True)
class CameraStatusSnapshot:
    camera_id: str
    state: CameraPublicState
    detail: str
    generation: int
    worker_pid: int | None
    last_transition_at: float | None = None
    last_error: str | None = None
    next_retry_at: float | None = None
    stream_key: str = ""
    rtsp_path: str | None = None
    last_frame_at: float | None = None
    publisher_ready: bool = False
    mediamtx_ready: bool = False
    low_rtsp_path: str | None = None
    low_publisher_ready: bool = False
    low_mediamtx_ready: bool = False
    low_video_codec: str | None = None
    low_width: int | None = None
    low_height: int | None = None
    source_fps: float | None = None
    source_max_gap_ms: float | None = None
    source_frame_age_ms: float | None = None
    video_codec: str | None = None
    width: int | None = None
    height: int | None = None
    audio_codec: str | None = None
    counters: tuple[tuple[str, int], ...] = ()


class WorkerHandle(Protocol):
    pid: int

    def is_alive(self) -> bool: ...

    def request_stop(self) -> None: ...
    def request_video_profile(self, profile: str) -> str: ...
    def request_persistent_video_quality(self, quality: int) -> str: ...

    def events(self) -> list[WorkerEvent]: ...

    def join(self, timeout: float = 0.0) -> None: ...

    def terminate(self) -> None: ...

    def close(self) -> None: ...

    @property
    def exitcode(self) -> int | None: ...


class WorkerFactory(Protocol):
    def start(self, config: WorkerLaunchConfig) -> WorkerHandle: ...


class RendezvousController(Protocol):
    def open(self) -> None: ...

    def replace_routes(self, routes: list[RendezvousRoute]) -> None: ...

    def poll(self) -> None: ...

    def snapshot(self) -> RendezvousBrokerSnapshot: ...

    def close(self) -> None: ...


class MediaReadiness(Protocol):
    def path_status(self, stream_key: str) -> MediaPathStatus: ...


class Supervisor:
    def __init__(
        self,
        registry: CameraRegistry,
        worker_factory: WorkerFactory,
        runtime_factory: Callable[[CameraRecord], GatewayRuntimeConfig],
        *,
        rendezvous_broker: RendezvousController | None = None,
        publisher_rtsp_port: int | None = None,
        media_readiness: MediaReadiness | None = None,
        wall_clock: Callable[[], float] = time.time,
        media_freshness_seconds: float = 8.0,
        clock: Callable[[], float] = time.monotonic,
        stop_grace_seconds: float = 5.0,
        backoff_initial_seconds: float = 1.0,
        backoff_cap_seconds: float = 60.0,
        healthy_reset_seconds: float = 30.0,
        backoff_jitter: Callable[[float], float] | None = None,
    ) -> None:
        self.registry = registry
        self.worker_factory = worker_factory
        self.runtime_factory = runtime_factory
        self.rendezvous_broker = rendezvous_broker
        if publisher_rtsp_port is not None and not 1 <= publisher_rtsp_port <= 65535:
            raise ValueError("publisher RTSP port must be between 1 and 65535")
        self.publisher_rtsp_port = publisher_rtsp_port
        self.media_readiness = media_readiness
        self.wall_clock = wall_clock
        self.media_freshness_seconds = max(0.0, media_freshness_seconds)
        self.clock = clock
        self._last_tick_at: float | None = None
        self.stop_grace_seconds = max(0.0, stop_grace_seconds)
        self.backoff_initial_seconds = max(0.0, backoff_initial_seconds)
        self.backoff_cap_seconds = max(
            self.backoff_initial_seconds,
            backoff_cap_seconds,
        )
        self.healthy_reset_seconds = max(0.0, healthy_reset_seconds)
        self.backoff_jitter = backoff_jitter or (
            lambda delay: random.uniform(0.0, delay * 0.2)
        )
        self._workers: dict[str, tuple[WorkerLaunchConfig, WorkerHandle]] = {}
        self._statuses: dict[str, CameraStatusSnapshot] = {}
        self._generations: dict[str, int] = {}
        self._stopping: dict[str, str] = {}
        self._stop_deadlines: dict[str, float] = {}
        self._failure_counts: dict[str, int] = {}
        self._retry_at: dict[str, float] = {}
        self._healthy_since: dict[str, float] = {}
        self._worker_media: dict[str, tuple[int, GatewayStatusEvent]] = {}
        self._command_results: dict[str, tuple[bool, str]] = {}
        self._rendezvous_open = False
        self._quiesced: dict[str, str] = {}
        self._lock = threading.RLock()

    @_locked
    def reconcile(self) -> None:
        cameras = {camera.id: camera for camera in self.registry.list_cameras()}
        if self.rendezvous_broker is not None and not self._rendezvous_open:
            self.rendezvous_broker.open()
            self._rendezvous_open = True
        for camera_id in set(self._statuses) - set(cameras) - set(self._workers):
            self._statuses.pop(camera_id, None)
            self._retry_at.pop(camera_id, None)
            self._failure_counts.pop(camera_id, None)
            self._healthy_since.pop(camera_id, None)
        for camera_id, (config, worker) in list(self._workers.items()):
            camera = cameras.get(camera_id)
            stop_reason = None
            if camera is None:
                stop_reason = "deleted"
            elif not camera.enabled:
                stop_reason = "disabled"
            elif camera_id in self._quiesced:
                stop_reason = "quiesced"
            elif camera.updated_at != config.revision:
                stop_reason = "replace"
            if stop_reason is not None and camera_id not in self._stopping:
                self._stopping[camera_id] = stop_reason
                self._stop_deadlines[camera_id] = (
                    self.clock() + self.stop_grace_seconds
                )
                worker.request_stop()
                self._statuses[camera_id] = CameraStatusSnapshot(
                    camera_id=camera_id,
                    state=CameraPublicState.STOPPING,
                    detail=f"worker stopping: {stop_reason}",
                    generation=config.generation,
                    worker_pid=worker.pid,
                )

        for camera in cameras.values():
            if camera.id in self._quiesced:
                continue
            if not camera.enabled:
                self._retry_at.pop(camera.id, None)
                if camera.id not in self._workers:
                    self._statuses[camera.id] = CameraStatusSnapshot(
                        camera_id=camera.id,
                        state=CameraPublicState.DISABLED,
                        detail="camera is disabled",
                        generation=self._generations.get(camera.id, 0),
                        worker_pid=None,
                    )
                continue
            if camera.id in self._workers:
                continue
            retry_at = self._retry_at.get(camera.id)
            if retry_at is not None and self.clock() < retry_at:
                continue
            self._retry_at.pop(camera.id, None)
            generation = self._generations.get(camera.id, 0) + 1
            runtime = self.runtime_factory(camera)
            config = WorkerLaunchConfig(
                camera_id=camera.id,
                revision=camera.updated_at,
                generation=generation,
                runtime=replace(
                    runtime,
                    camera_ip=camera.lan_ip,
                    local_port=camera.worker_port,
                    publish_url=(
                        local_publish_url(
                            camera.stream_key,
                            self.publisher_rtsp_port,
                        )
                        if self.publisher_rtsp_port is not None
                        else runtime.publish_url
                    ),
                    low_publish_url=(
                        local_publish_url(
                            f"{camera.stream_key}"
                            f"{runtime.low_stream.suffix}",
                            self.publisher_rtsp_port,
                        )
                        if (
                            self.publisher_rtsp_port is not None
                            and runtime.low_stream is not None
                        )
                        else runtime.low_publish_url
                    ),
                    rendezvous_enabled=False,
                ),
                stream_key=camera.stream_key,
            )
            worker = self.worker_factory.start(config)
            self._workers[camera.id] = (config, worker)
            self._generations[camera.id] = generation
            self._statuses[camera.id] = CameraStatusSnapshot(
                camera_id=camera.id,
                state=CameraPublicState.STARTING,
                detail="worker started",
                generation=generation,
                worker_pid=worker.pid,
            )
        self._sync_rendezvous_routes(cameras)

    @_locked
    def tick(self) -> None:
        self._last_tick_at = self.clock()
        if self.rendezvous_broker is not None and self._rendezvous_open:
            self.rendezvous_broker.poll()
        for camera_id, (config, worker) in list(self._workers.items()):
            for event in worker.events():
                self._apply_event(config, worker, event)
            deadline = self._stop_deadlines.get(camera_id)
            if (
                worker.is_alive()
                and deadline is not None
                and self.clock() >= deadline
            ):
                worker.terminate()
            if worker.is_alive():
                continue
            worker.join(timeout=0.0)
            worker.close()
            self._workers.pop(camera_id)
            self._stop_deadlines.pop(camera_id, None)
            self._healthy_since.pop(camera_id, None)
            self._worker_media.pop(camera_id, None)
            stop_reason = self._stopping.pop(camera_id, None)
            if stop_reason == "deleted":
                self._statuses.pop(camera_id, None)
            elif stop_reason == "disabled":
                self.registry.record_connection(camera_id, connected=False)
                self._statuses[camera_id] = CameraStatusSnapshot(
                    camera_id=camera_id,
                    state=CameraPublicState.DISABLED,
                    detail="camera is disabled",
                    generation=config.generation,
                    worker_pid=None,
                )
            elif stop_reason == "quiesced":
                self._statuses[camera_id] = CameraStatusSnapshot(
                    camera_id=camera_id,
                    state=CameraPublicState.STOPPING,
                    detail=(
                        "camera quiesced: "
                        + self._quiesced.get(camera_id, "operation")
                    ),
                    generation=config.generation,
                    worker_pid=None,
                )
            elif stop_reason is None:
                failures = self._failure_counts.get(camera_id, 0) + 1
                self._failure_counts[camera_id] = failures
                delay = self._restart_delay(failures)
                jittered_delay = min(
                    self.backoff_cap_seconds,
                    delay + max(0.0, self.backoff_jitter(delay)),
                )
                retry_at = self.clock() + jittered_delay
                self._retry_at[camera_id] = retry_at
                previous = self._statuses.get(camera_id)
                error = (
                    previous.last_error
                    if (
                        previous is not None
                        and previous.generation == config.generation
                        and previous.last_error
                    )
                    else f"worker exited with code {worker.exitcode}"
                )
                self.registry.record_connection(
                    camera_id,
                    connected=False,
                    error=error,
                )
                self._statuses[camera_id] = CameraStatusSnapshot(
                    camera_id=camera_id,
                    state=CameraPublicState.RECONNECTING,
                    detail=error,
                    generation=config.generation,
                    worker_pid=None,
                    last_transition_at=(
                        previous.last_transition_at
                        if previous is not None
                        else None
                    ),
                    last_error=error,
                    next_retry_at=retry_at,
                )
        self._refresh_media_readiness()
        for camera_id, healthy_since in list(self._healthy_since.items()):
            if self.clock() - healthy_since >= self.healthy_reset_seconds:
                self._failure_counts[camera_id] = 0
                self._healthy_since.pop(camera_id, None)
        self.reconcile()

    @_locked
    def last_tick_age(self) -> float:
        if self._last_tick_at is None:
            return float("inf")
        return max(0.0, self.clock() - self._last_tick_at)

    def _sync_rendezvous_routes(
        self,
        cameras: Mapping[str, CameraRecord],
    ) -> None:
        if self.rendezvous_broker is None:
            return
        routes: list[RendezvousRoute] = []
        for camera in cameras.values():
            active_worker = self._workers.get(camera.id)
            if not camera.enabled or active_worker is None:
                continue
            config, _worker = active_worker
            routes.append(
                RendezvousRoute(
                    camera_id=camera.id,
                    camera_ip=config.runtime.camera_ip,
                    worker_ip=config.runtime.local_ip,
                    worker_port=config.runtime.local_port,
                )
            )
        self.rendezvous_broker.replace_routes(routes)

    def _restart_delay(self, failures: int) -> float:
        delay = self.backoff_initial_seconds
        for _attempt in range(max(0, failures - 1)):
            if delay >= self.backoff_cap_seconds:
                break
            delay = min(self.backoff_cap_seconds, delay * 2)
        return delay

    def _apply_event(
        self,
        config: WorkerLaunchConfig,
        worker: WorkerHandle,
        event: WorkerEvent,
    ) -> None:
        if (
            event.protocol_version != 1
            or event.camera_id != config.camera_id
            or event.generation != config.generation
            or (
                event.kind == WorkerEventKind.STATUS
                and (
                    event.status is None
                    or event.status.protocol_version != 1
                )
            )
        ):
            previous = self._statuses.get(config.camera_id)
            self._statuses[config.camera_id] = CameraStatusSnapshot(
                camera_id=config.camera_id,
                state=CameraPublicState.CONFIGURATION_ERROR,
                detail="invalid worker event protocol or identity",
                generation=config.generation,
                worker_pid=worker.pid,
                last_transition_at=(
                    previous.last_transition_at
                    if previous is not None
                    else None
                ),
                last_error="invalid worker event protocol or identity",
            )
            return
        if event.kind == WorkerEventKind.COMMAND_RESULT:
            if event.request_id is not None:
                self._command_results[event.request_id] = (
                    bool(event.accepted),
                    event.detail or "worker command completed",
                )
            return
        if event.kind == WorkerEventKind.FATAL_ERROR:
            error = event.detail or "worker reported a fatal error"
            previous = self._statuses.get(config.camera_id)
            self._healthy_since.pop(config.camera_id, None)
            self.registry.record_connection(
                config.camera_id,
                connected=False,
                error=error,
            )
            self._statuses[config.camera_id] = CameraStatusSnapshot(
                camera_id=config.camera_id,
                state=CameraPublicState.RECONNECTING,
                detail=error,
                generation=config.generation,
                worker_pid=worker.pid,
                last_transition_at=(
                    previous.last_transition_at
                    if previous is not None
                    else None
                ),
                last_error=error,
            )
            return
        if event.status is None:
            return
        if event.status.kind not in {
            GatewayEventKind.TRANSITION,
            GatewayEventKind.SNAPSHOT,
        }:
            return
        self._worker_media[config.camera_id] = (
            config.generation,
            event.status,
        )
        state_by_phase = {
            GatewayPhase.CREATED: CameraPublicState.STARTING,
            GatewayPhase.STARTING: CameraPublicState.STARTING,
            GatewayPhase.CONNECTING: CameraPublicState.CONNECTING,
            GatewayPhase.AUTHENTICATING: CameraPublicState.CONNECTING,
            GatewayPhase.AUTHENTICATED: CameraPublicState.CONNECTING,
            GatewayPhase.STREAMING: CameraPublicState.CONNECTING,
            GatewayPhase.STOPPING: CameraPublicState.STOPPING,
            GatewayPhase.STOPPED: CameraPublicState.STOPPING,
            GatewayPhase.ERROR: CameraPublicState.RECONNECTING,
        }
        state = state_by_phase[event.status.phase]
        previous_status = self._statuses.get(config.camera_id)
        last_transition_at = (
            event.status.timestamp
            if event.status.kind == GatewayEventKind.TRANSITION
            else (
                previous_status.last_transition_at
                if previous_status is not None
                else None
            )
        )
        if event.status.phase == GatewayPhase.STREAMING:
            if self.media_readiness is None:
                if config.camera_id not in self._healthy_since:
                    self._healthy_since[config.camera_id] = self.clock()
                    self.registry.record_connection(
                        config.camera_id,
                        connected=True,
                    )
            elif (
                previous_status is not None
                and previous_status.state == CameraPublicState.ONLINE
            ):
                state = CameraPublicState.ONLINE
        else:
            self._healthy_since.pop(config.camera_id, None)
            if event.status.phase == GatewayPhase.ERROR:
                self.registry.record_connection(
                    config.camera_id,
                    connected=False,
                    error=event.status.detail,
                )
        self._statuses[config.camera_id] = CameraStatusSnapshot(
            camera_id=config.camera_id,
            state=state,
            detail=event.status.detail or event.status.phase.value,
            generation=config.generation,
            worker_pid=worker.pid,
            last_transition_at=last_transition_at,
            last_error=(
                event.status.detail
                if event.status.phase == GatewayPhase.ERROR
                else None
            ),
            stream_key=config.stream_key,
            rtsp_path=f"/{config.stream_key}" if config.stream_key else None,
            low_rtsp_path=(
                f"/{config.stream_key}{config.runtime.low_stream.suffix}"
                if config.stream_key and config.runtime.low_stream is not None
                else None
            ),
            last_frame_at=event.status.last_frame_at,
            publisher_ready=event.status.publisher_running,
            low_publisher_ready=event.status.low_publisher_running,
            source_fps=event.status.source_fps,
            source_max_gap_ms=event.status.source_max_gap_ms,
            source_frame_age_ms=event.status.source_frame_age_ms,
            counters=event.status.counters,
        )

    def _refresh_media_readiness(self) -> None:
        if self.media_readiness is None:
            return
        now = self.wall_clock()
        for camera_id, (config, _worker) in self._workers.items():
            status = self._statuses.get(camera_id)
            media_entry = self._worker_media.get(camera_id)
            if (
                status is None
                or media_entry is None
                or camera_id in self._stopping
                or status.state
                not in {
                    CameraPublicState.CONNECTING,
                    CameraPublicState.ONLINE,
                }
            ):
                continue
            generation, media = media_entry
            if (
                generation != config.generation
                or media.phase != GatewayPhase.STREAMING
            ):
                continue
            counters = dict(media.counters)
            camera_ready = (
                counters.get("sps", 0) > 0
                and counters.get("pps", 0) > 0
                and counters.get("idr", 0) > 0
                and media.publisher_running
                and media.last_frame_at is not None
                and now - media.last_frame_at <= self.media_freshness_seconds
            )
            if not camera_ready:
                self._set_not_online(
                    camera_id,
                    status,
                    "waiting for recent published camera media",
                )
                continue
            try:
                path = self.media_readiness.path_status(config.stream_key)
            except Exception as exc:
                self._set_not_online(
                    camera_id,
                    status,
                    f"MediaMTX readiness unavailable: {exc}",
                )
                continue
            if not path.online:
                self._set_not_online(
                    camera_id,
                    status,
                    "waiting for MediaMTX path readiness",
                )
                continue
            if status.state != CameraPublicState.ONLINE:
                self.registry.record_connection(camera_id, connected=True)
                self._healthy_since[camera_id] = self.clock()
            low_mediamtx_ready = False
            low_video_codec = None
            low_width = None
            low_height = None
            if (
                config.runtime.low_stream is not None
                and media.low_publisher_running
            ):
                low_stream_key = (
                    f"{config.stream_key}"
                    f"{config.runtime.low_stream.suffix}"
                )
                try:
                    low_path = self.media_readiness.path_status(
                        low_stream_key
                    )
                except Exception:
                    pass
                else:
                    low_mediamtx_ready = low_path.online
                    low_video_codec = low_path.video_codec
                    low_width = low_path.width
                    low_height = low_path.height
            self._statuses[camera_id] = replace(
                status,
                state=CameraPublicState.ONLINE,
                detail="streaming",
                mediamtx_ready=True,
                video_codec=path.video_codec,
                width=path.width,
                height=path.height,
                audio_codec=path.audio_codec,
                low_publisher_ready=media.low_publisher_running,
                low_mediamtx_ready=low_mediamtx_ready,
                low_video_codec=low_video_codec,
                low_width=low_width,
                low_height=low_height,
                last_error=None,
            )

    def _set_not_online(
        self,
        camera_id: str,
        status: CameraStatusSnapshot,
        detail: str,
    ) -> None:
        if status.state == CameraPublicState.ONLINE:
            self.registry.record_connection(
                camera_id,
                connected=False,
                error=detail,
            )
        self._healthy_since.pop(camera_id, None)
        self._statuses[camera_id] = replace(
            status,
            state=CameraPublicState.CONNECTING,
            detail=detail,
            mediamtx_ready=False,
        )

    @_locked
    def snapshot(self) -> Mapping[str, CameraStatusSnapshot]:
        return MappingProxyType(dict(self._statuses))

    @_locked
    def rendezvous_snapshot(self) -> RendezvousBrokerSnapshot | None:
        if self.rendezvous_broker is None:
            return None
        return self.rendezvous_broker.snapshot()

    def quiesce_camera(self, camera_id: str, *, reason: str) -> None:
        reason = reason.strip()
        if not reason:
            raise ValueError("quiesce reason is required")
        with self._lock:
            self._quiesced[camera_id] = reason
            self._retry_at.pop(camera_id, None)

    def resume_camera(self, camera_id: str) -> None:
        with self._lock:
            self._quiesced.pop(camera_id, None)
            self._retry_at.pop(camera_id, None)

    def camera_is_quiesced(self, camera_id: str) -> bool:
        with self._lock:
            return camera_id in self._quiesced and camera_id not in self._workers

    @_locked
    def set_video_profile(
        self,
        camera_id: str,
        profile: str,
        *,
        persist: Callable[[], str],
    ) -> str:
        if profile not in {"default", "high"}:
            raise ValueError("invalid video profile")
        try:
            config, worker = self._workers[camera_id]
        except KeyError as exc:
            raise RuntimeError("camera worker is not running") from exc
        revision = persist()
        request_id = worker.request_video_profile(profile)
        self._workers[camera_id] = (
            replace(
                config,
                revision=revision,
                runtime=replace(config.runtime, video_profile=profile),
            ),
            worker,
        )
        status = self._statuses.get(camera_id)
        if status is not None:
            self._statuses[camera_id] = replace(
                status,
                state=CameraPublicState.CONNECTING,
                detail=f"applying {profile} live-view profile",
                width=None,
                height=None,
            )
        return request_id

    @_locked
    def set_persistent_video_quality(
        self,
        camera_id: str,
        quality: int,
    ) -> str:
        mapped_persistent_quality(quality)
        try:
            config, worker = self._workers[camera_id]
        except KeyError as exc:
            raise RuntimeError("camera worker is not running") from exc
        request_id = worker.request_persistent_video_quality(quality)
        status = self._statuses.get(camera_id)
        if status is not None:
            self._statuses[camera_id] = replace(
                status,
                state=CameraPublicState.CONNECTING,
                detail=f"applying persistent encoder quality {quality}",
                width=None,
                height=None,
            )
        return request_id

    @_locked
    def command_result(self, request_id: str) -> tuple[bool, str] | None:
        return self._command_results.pop(request_id, None)

    @_locked
    def shutdown(self) -> None:
        workers = list(self._workers.items())
        deadline = self.clock() + self.stop_grace_seconds
        for camera_id, (config, worker) in workers:
            worker.request_stop()
            self._statuses[camera_id] = CameraStatusSnapshot(
                camera_id=camera_id,
                state=CameraPublicState.STOPPING,
                detail="supervisor shutting down",
                generation=config.generation,
                worker_pid=worker.pid,
            )
        for _camera_id, (_config, worker) in workers:
            worker.join(timeout=max(0.0, deadline - self.clock()))
        for _camera_id, (_config, worker) in workers:
            if worker.is_alive():
                worker.terminate()
            worker.join(timeout=1.0)
            worker.close()
        self._workers.clear()
        self._stopping.clear()
        self._stop_deadlines.clear()
        if self.rendezvous_broker is not None:
            self.rendezvous_broker.replace_routes([])
            self.rendezvous_broker.close()
            self._rendezvous_open = False
