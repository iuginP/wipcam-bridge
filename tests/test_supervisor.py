from __future__ import annotations

import tempfile
import time
import unittest
from dataclasses import dataclass, replace
from pathlib import Path

from wipcam_bridge.camera_registry import CameraCreate, CameraRecord, CameraRegistry
from wipcam_bridge.camera_runtime import (
    GatewayEventKind,
    GatewayPhase,
    GatewayRuntimeConfig,
    LowStreamConfig,
    GatewayStatusEvent,
    WorkerEvent,
    WorkerEventKind,
    WorkerCommandKind,
)
from wipcam_bridge.mediamtx import MediaPathStatus
from wipcam_bridge.rendezvous_broker import (
    RendezvousBrokerSnapshot,
    RendezvousRoute,
)
from wipcam_bridge.supervisor import CameraPublicState, Supervisor, WorkerLaunchConfig
from wipcam_bridge.worker_process import MultiprocessingWorkerFactory


def enabled_camera() -> CameraCreate:
    return CameraCreate(
        did="TEST-000001-CAMERA",
        display_name="Front door",
        stream_key="front-door",
        lan_ip="192.0.2.10",
        security_code="fake-test-code",
        enabled=True,
        video_profile="default",
        enable_audio=False,
        publish_audio=False,
    )


def runtime_for(camera: CameraRecord) -> GatewayRuntimeConfig:
    return GatewayRuntimeConfig(
        did=camera.did,
        security_code=camera.security_code,
        camera_ip=camera.lan_ip,
        local_ip="127.0.0.1",
        local_port=camera.worker_port,
        video_profile=camera.video_profile,
        publish_url=None,
        rendezvous_enabled=False,
        lan_rendezvous_enabled=False,
    )


@dataclass
class FakeWorker:
    config: WorkerLaunchConfig
    pid: int
    alive: bool = True
    cooperative_stop: bool = True
    stop_requests: int = 0
    terminate_calls: int = 0
    pending_events: list[WorkerEvent] | None = None
    exit_code: int = 0
    close_calls: int = 0
    profile_requests: list[str] | None = None
    quality_requests: list[int] | None = None

    def __post_init__(self) -> None:
        self.pending_events = []
        self.profile_requests = []
        self.quality_requests = []

    def is_alive(self) -> bool:
        return self.alive

    def request_stop(self) -> None:
        self.stop_requests += 1
        if self.cooperative_stop:
            self.alive = False

    def request_video_profile(self, profile: str) -> str:
        assert self.profile_requests is not None
        self.profile_requests.append(profile)
        return f"profile-{len(self.profile_requests)}"

    def request_persistent_video_quality(self, quality: int) -> str:
        assert self.quality_requests is not None
        self.quality_requests.append(quality)
        return f"quality-{len(self.quality_requests)}"

    def events(self) -> list[WorkerEvent]:
        assert self.pending_events is not None
        events = self.pending_events
        self.pending_events = []
        return events

    def join(self, timeout: float = 0.0) -> None:
        return None

    def terminate(self) -> None:
        self.terminate_calls += 1
        self.alive = False

    def close(self) -> None:
        self.close_calls += 1

    @property
    def exitcode(self) -> int | None:
        return None if self.alive else self.exit_code


class FakeWorkerFactory:
    def __init__(self, *, cooperative_stop: bool = True) -> None:
        self.cooperative_stop = cooperative_stop
        self.started: list[FakeWorker] = []

    def start(self, config: WorkerLaunchConfig) -> FakeWorker:
        worker = FakeWorker(
            config=config,
            pid=1000 + len(self.started),
            cooperative_stop=self.cooperative_stop,
        )
        self.started.append(worker)
        return worker


class FakeRendezvousBroker:
    def __init__(self, *, open_error: OSError | None = None) -> None:
        self.open_error = open_error
        self.open_calls = 0
        self.poll_calls = 0
        self.close_calls = 0
        self.route_updates: list[tuple[RendezvousRoute, ...]] = []

    def open(self) -> None:
        self.open_calls += 1
        if self.open_error is not None:
            raise self.open_error

    def replace_routes(self, routes) -> None:
        self.route_updates.append(tuple(routes))

    def poll(self) -> None:
        self.poll_calls += 1

    def snapshot(self) -> RendezvousBrokerSnapshot:
        return RendezvousBrokerSnapshot(
            route_count=len(self.route_updates[-1]) if self.route_updates else 0,
            ambiguous_camera_ips=(),
            datagrams_received=0,
            replies_sent=0,
            unknown_senders=0,
            ambiguous_senders=0,
            malformed_datagrams=0,
            unsupported_datagrams=0,
            socket_errors=0,
            last_error=None,
        )

    def close(self) -> None:
        self.close_calls += 1


class FakeMediaReadiness:
    def __init__(self, statuses: dict[str, MediaPathStatus]) -> None:
        self.statuses = statuses
        self.requests: list[str] = []
        self.error: Exception | None = None

    def path_status(self, stream_key: str) -> MediaPathStatus:
        self.requests.append(stream_key)
        if self.error is not None:
            raise self.error
        return self.statuses[stream_key]


class TrackingProcessFactory(MultiprocessingWorkerFactory):
    def __init__(self) -> None:
        super().__init__(target=fake_process_worker)
        self.started = []

    def start(self, config: WorkerLaunchConfig):
        worker = super().start(config)
        self.started.append(worker)
        return worker


def fake_process_worker(config, commands, events) -> None:
    events.put(
        WorkerEvent(
            protocol_version=1,
            kind=WorkerEventKind.STATUS,
            camera_id=config.camera_id,
            generation=config.generation,
            status=GatewayStatusEvent(
                protocol_version=1,
                kind=GatewayEventKind.TRANSITION,
                phase=GatewayPhase.STARTING,
                timestamp=time.time(),
            ),
        )
    )
    command = commands.get(timeout=5.0)
    if command.protocol_version == 1 and command.kind == WorkerCommandKind.STOP:
        events.put(
            WorkerEvent(
                protocol_version=1,
                kind=WorkerEventKind.CLEAN_EXIT,
                camera_id=config.camera_id,
                generation=config.generation,
            )
        )


def streaming_event(
    camera_id: str,
    generation: int,
    *,
    at: float,
) -> WorkerEvent:
    return WorkerEvent(
        protocol_version=1,
        kind=WorkerEventKind.STATUS,
        camera_id=camera_id,
        generation=generation,
        status=GatewayStatusEvent(
            protocol_version=1,
            kind=GatewayEventKind.SNAPSHOT,
            phase=GatewayPhase.STREAMING,
            timestamp=at,
            counters=(("sps", 1), ("pps", 1), ("idr", 1)),
            last_frame_at=at,
            publisher_running=True,
        ),
    )


def emit_streaming(workers: list[FakeWorker], *, at: float) -> None:
    for worker in workers:
        if not worker.alive:
            continue
        assert worker.pending_events is not None
        worker.pending_events.append(
            streaming_event(
                worker.config.camera_id,
                worker.config.generation,
                at=at,
            )
        )


class SupervisorTests(unittest.TestCase):
    def test_persistent_quality_request_is_routed_to_target_worker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    enabled_camera(),
                    validation_ok=True,
                )
                workers = FakeWorkerFactory()
                supervisor = Supervisor(registry, workers, runtime_for)
                supervisor.reconcile()

                request_id = supervisor.set_persistent_video_quality(
                    camera.id,
                    4,
                )

                self.assertEqual(request_id, "quality-1")
                self.assertEqual(workers.started[0].quality_requests, [4])
                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.CONNECTING,
                )

    def test_tick_heartbeat_becomes_fresh_after_first_tick(self) -> None:
        clock_value = [10.0]
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = Supervisor(
                    registry,
                    FakeWorkerFactory(),
                    runtime_for,
                    clock=lambda: clock_value[0],
                )
                self.assertEqual(supervisor.last_tick_age(), float("inf"))
                supervisor.tick()
                clock_value[0] = 11.5
                self.assertEqual(supervisor.last_tick_age(), 1.5)

    def test_quiesce_and_resume_affect_only_the_selected_camera(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                first = registry.create_camera(
                    enabled_camera(),
                    validation_ok=True,
                )
                registry.create_camera(
                    replace(
                        enabled_camera(),
                        did="TEST-000002-CAMERA",
                        display_name="Back door",
                        stream_key="back-door",
                        lan_ip="192.0.2.11",
                    ),
                    validation_ok=True,
                )
                workers = FakeWorkerFactory()
                supervisor = Supervisor(registry, workers, runtime_for)
                supervisor.reconcile()

                supervisor.quiesce_camera(first.id, reason="operator reboot")
                supervisor.tick()
                supervisor.tick()

                self.assertTrue(supervisor.camera_is_quiesced(first.id))
                self.assertEqual(workers.started[0].stop_requests, 1)
                self.assertTrue(workers.started[1].alive)
                self.assertEqual(len(workers.started), 2)

                supervisor.resume_camera(first.id)
                supervisor.tick()

                self.assertFalse(supervisor.camera_is_quiesced(first.id))
                self.assertEqual(len(workers.started), 3)
                self.assertTrue(workers.started[2].alive)

    def test_online_requires_recent_published_media_and_mediamtx_readiness(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                            source_type="rtspSession",
                            video_codec="H264",
                            width=1920,
                            height=1080,
                            audio_codec=None,
                        )
                    }
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    publisher_rtsp_port=8554,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                    media_freshness_seconds=8.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=worker.config.generation,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.SNAPSHOT,
                            phase=GatewayPhase.STREAMING,
                            timestamp=100.0,
                            counters=(
                                ("sps", 1),
                                ("pps", 1),
                                ("idr", 1),
                            ),
                            last_frame_at=99.0,
                            publisher_running=True,
                        ),
                    )
                )

                supervisor.tick()

                status = supervisor.snapshot()[camera.id]
                self.assertEqual(status.state, CameraPublicState.ONLINE)
                self.assertEqual(status.stream_key, camera.stream_key)
                self.assertEqual(status.rtsp_path, f"/{camera.stream_key}")
                self.assertTrue(status.publisher_ready)
                self.assertTrue(status.mediamtx_ready)
                self.assertEqual(status.video_codec, "H264")
                self.assertEqual((status.width, status.height), (1920, 1080))
                self.assertEqual(readiness.requests, [camera.stream_key])
                self.assertIsNotNone(
                    registry.get_diagnostics(camera.id)["last_connected_at"]
                )

    def test_online_returns_to_connecting_when_mediamtx_path_goes_offline(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                path = MediaPathStatus(stream_key=camera.stream_key, online=True)
                readiness = FakeMediaReadiness({camera.stream_key: path})
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=worker.config.generation,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.SNAPSHOT,
                            phase=GatewayPhase.STREAMING,
                            timestamp=100.0,
                            counters=(("sps", 1), ("pps", 1), ("idr", 1)),
                            last_frame_at=99.0,
                            publisher_running=True,
                        ),
                    )
                )
                supervisor.tick()
                readiness.statuses[camera.stream_key] = replace(
                    path,
                    online=False,
                )

                supervisor.tick()

                status = supervisor.snapshot()[camera.id]
                self.assertEqual(status.state, CameraPublicState.CONNECTING)
                self.assertFalse(status.mediamtx_ready)
                self.assertIn("MediaMTX", status.detail)
                self.assertIsNotNone(
                    registry.get_diagnostics(camera.id)["last_disconnected_at"]
                )

    def test_mediamtx_readiness_cannot_override_a_newer_worker_error(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                        )
                    }
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.extend(
                    [
                        WorkerEvent(
                            protocol_version=1,
                            kind=WorkerEventKind.STATUS,
                            camera_id=camera.id,
                            generation=worker.config.generation,
                            status=GatewayStatusEvent(
                                protocol_version=1,
                                kind=GatewayEventKind.SNAPSHOT,
                                phase=GatewayPhase.STREAMING,
                                timestamp=100.0,
                                counters=(
                                    ("sps", 1),
                                    ("pps", 1),
                                    ("idr", 1),
                                ),
                                last_frame_at=99.0,
                                publisher_running=True,
                            ),
                        ),
                    ]
                )
                supervisor.tick()
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=worker.config.generation,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.TRANSITION,
                            phase=GatewayPhase.ERROR,
                            timestamp=100.0,
                            detail="camera session failed",
                        ),
                    )
                )

                supervisor.tick()

                status = supervisor.snapshot()[camera.id]
                self.assertEqual(status.state, CameraPublicState.RECONNECTING)
                self.assertEqual(status.last_error, "camera session failed")
                self.assertEqual(status.last_transition_at, 100.0)

    def test_periodic_healthy_snapshot_does_not_reconnect_an_online_camera(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                        )
                    }
                )
                connection_updates: list[bool] = []
                record_connection = registry.record_connection

                def track_connection(
                    camera_id: str,
                    *,
                    connected: bool,
                    error: str | None = None,
                ) -> None:
                    connection_updates.append(connected)
                    record_connection(
                        camera_id,
                        connected=connected,
                        error=error,
                    )

                registry.record_connection = track_connection  # type: ignore[method-assign]
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                media_status = GatewayStatusEvent(
                    protocol_version=1,
                    kind=GatewayEventKind.SNAPSHOT,
                    phase=GatewayPhase.STREAMING,
                    timestamp=100.0,
                    counters=(("sps", 1), ("pps", 1), ("idr", 1)),
                    last_frame_at=99.0,
                    publisher_running=True,
                )

                for _iteration in range(2):
                    worker.pending_events.append(
                        WorkerEvent(
                            protocol_version=1,
                            kind=WorkerEventKind.STATUS,
                            camera_id=camera.id,
                            generation=worker.config.generation,
                            status=media_status,
                        )
                    )
                    supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.ONLINE,
                )
                self.assertEqual(connection_updates, [True])

    def test_mediamtx_is_not_queried_until_camera_media_is_recent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                        )
                    }
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                    media_freshness_seconds=8.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=worker.config.generation,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.SNAPSHOT,
                            phase=GatewayPhase.STREAMING,
                            timestamp=100.0,
                            counters=(("sps", 1), ("pps", 1), ("idr", 1)),
                            last_frame_at=80.0,
                            publisher_running=True,
                        ),
                    )
                )

                supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.CONNECTING,
                )
                self.assertEqual(readiness.requests, [])

    def test_low_path_failure_does_not_take_recording_stream_offline(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    enabled_camera(), validation_ok=True
                )
                workers = FakeWorkerFactory()
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                            video_codec="H264",
                            width=1280,
                            height=720,
                        ),
                        f"{camera.stream_key}-sub": MediaPathStatus(
                            stream_key=f"{camera.stream_key}-sub",
                            online=False,
                        ),
                    }
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    lambda record: replace(
                        runtime_for(record),
                        low_stream=LowStreamConfig(),
                    ),
                    publisher_rtsp_port=8554,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                event = streaming_event(
                    camera.id,
                    worker.config.generation,
                    at=100.0,
                )
                assert event.status is not None
                worker.pending_events.append(
                    replace(
                        event,
                        status=replace(
                            event.status,
                            low_publisher_running=True,
                        ),
                    )
                )

                supervisor.tick()
                status = supervisor.snapshot()[camera.id]

                self.assertEqual(status.state, CameraPublicState.ONLINE)
                self.assertTrue(status.low_publisher_ready)
                self.assertFalse(status.low_mediamtx_ready)
                self.assertEqual(
                    readiness.requests,
                    [camera.stream_key, f"{camera.stream_key}-sub"],
                )

    def test_worker_publishes_to_its_stable_stream_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()

                def legacy_runtime(record: CameraRecord) -> GatewayRuntimeConfig:
                    return replace(
                        runtime_for(record),
                        publish_url="rtsp://127.0.0.1:8554/wipcam",
                        low_stream=LowStreamConfig(),
                    )

                supervisor = Supervisor(
                    registry,
                    workers,
                    legacy_runtime,
                    publisher_rtsp_port=8554,
                )

                supervisor.reconcile()

                self.assertEqual(
                    workers.started[0].config.runtime.publish_url,
                    "rtsp://127.0.0.1:8554/front-door",
                )
                self.assertEqual(
                    workers.started[0].config.runtime.low_publish_url,
                    "rtsp://127.0.0.1:8554/front-door-sub",
                )
                self.assertEqual(
                    workers.started[0].config.stream_key,
                    camera.stream_key,
                )

    def test_four_workers_publish_to_four_distinct_stable_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13008),
            ) as registry:
                for index in range(4):
                    registry.create_camera(
                        replace(
                            enabled_camera(),
                            did=f"TEST-{index:06d}-CAMERA",
                            display_name=f"Camera {index}",
                            stream_key=f"camera-{index}",
                            lan_ip=f"192.0.2.{10 + index}",
                        ),
                        validation_ok=True,
                    )
                workers = FakeWorkerFactory()
                supervisor = Supervisor(
                    registry,
                    workers,
                    lambda record: replace(
                        runtime_for(record),
                        low_stream=LowStreamConfig(),
                    ),
                    publisher_rtsp_port=8554,
                )

                supervisor.reconcile()

                self.assertEqual(
                    {
                        worker.config.runtime.publish_url
                        for worker in workers.started
                    },
                    {
                        f"rtsp://127.0.0.1:8554/camera-{index}"
                        for index in range(4)
                    },
                )
                self.assertEqual(
                    {
                        worker.config.runtime.low_publish_url
                        for worker in workers.started
                    },
                    {
                        f"rtsp://127.0.0.1:8554/camera-{index}-sub"
                        for index in range(4)
                    },
                )

    def test_broker_bind_failure_happens_before_any_worker_starts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                broker = FakeRendezvousBroker(
                    open_error=OSError("shared port unavailable")
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    rendezvous_broker=broker,
                )

                with self.assertRaisesRegex(
                    OSError,
                    "shared port unavailable",
                ):
                    supervisor.reconcile()

                self.assertEqual(workers.started, [])

    def test_supervisor_centralizes_routes_and_disables_worker_shared_bind(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                broker = FakeRendezvousBroker()

                def legacy_runtime(record: CameraRecord) -> GatewayRuntimeConfig:
                    return replace(
                        runtime_for(record),
                        rendezvous_enabled=True,
                        lan_rendezvous_enabled=True,
                    )

                supervisor = Supervisor(
                    registry,
                    workers,
                    legacy_runtime,
                    rendezvous_broker=broker,
                )

                supervisor.reconcile()

                self.assertEqual(broker.open_calls, 1)
                self.assertEqual(
                    broker.route_updates[-1],
                    (
                        RendezvousRoute(
                            camera_id=camera.id,
                            camera_ip=camera.lan_ip,
                            worker_ip="127.0.0.1",
                            worker_port=camera.worker_port,
                        ),
                    ),
                )
                self.assertFalse(
                    workers.started[0].config.runtime.rendezvous_enabled
                )
                self.assertTrue(
                    workers.started[0].config.runtime.lan_rendezvous_enabled
                )
                supervisor.tick()
                self.assertEqual(broker.poll_calls, 1)
                rendezvous = supervisor.rendezvous_snapshot()
                assert rendezvous is not None
                self.assertEqual(rendezvous.route_count, 1)

    def test_enabled_camera_starts_one_worker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                supervisor = Supervisor(registry, workers, runtime_for)

                supervisor.reconcile()

                self.assertEqual(len(workers.started), 1)
                self.assertEqual(workers.started[0].config.camera_id, camera.id)
                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.STARTING,
                )

    def test_enabled_database_row_runs_in_real_worker_process(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = TrackingProcessFactory()
                supervisor = Supervisor(registry, workers, runtime_for)

                supervisor.reconcile()
                deadline = time.monotonic() + 2.0
                while (
                    time.monotonic() < deadline
                    and supervisor.snapshot()[camera.id].detail != "starting"
                ):
                    supervisor.tick()
                    time.sleep(0.01)
                supervisor.shutdown()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].detail,
                    "supervisor shutting down",
                )
                self.assertEqual(len(workers.started), 1)
                self.assertFalse(workers.started[0].is_alive())
                self.assertEqual(workers.started[0].exitcode, 0)

    def test_disabling_camera_stops_and_reaps_only_its_worker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                broker = FakeRendezvousBroker()
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    rendezvous_broker=broker,
                )
                supervisor.reconcile()
                disabled = registry.update_camera(
                    camera.id,
                    replace(enabled_camera(), enabled=False),
                    expected_updated_at=camera.updated_at,
                )

                supervisor.reconcile()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.STOPPING,
                )
                self.assertEqual(broker.route_updates[-1], ())

                supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.DISABLED,
                )
                self.assertFalse(workers.started[0].alive)

                registry.update_camera(
                    camera.id,
                    enabled_camera(),
                    expected_updated_at=disabled.updated_at,
                )
                supervisor.reconcile()

                self.assertEqual(len(workers.started), 2)
                self.assertTrue(workers.started[1].alive)
                self.assertEqual(
                    [route.camera_id for route in broker.route_updates[-1]],
                    [camera.id],
                )

    def test_editing_enabled_camera_replaces_only_its_worker(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13005),
            ) as registry:
                first = registry.create_camera(enabled_camera(), validation_ok=True)
                second_input = replace(
                    enabled_camera(),
                    did="TEST-000002-CAMERA",
                    display_name="Back door",
                    stream_key="back-door",
                    lan_ip="192.0.2.11",
                )
                second = registry.create_camera(second_input, validation_ok=True)
                workers = FakeWorkerFactory()
                broker = FakeRendezvousBroker()
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    rendezvous_broker=broker,
                )
                supervisor.reconcile()
                original_second = next(
                    worker
                    for worker in workers.started
                    if worker.config.camera_id == second.id
                )
                registry.update_camera(
                    first.id,
                    replace(
                        enabled_camera(),
                        display_name="Front entrance",
                        lan_ip="192.0.2.12",
                    ),
                    expected_updated_at=first.updated_at,
                )

                supervisor.reconcile()
                route_before_replacement = {
                    route.camera_id: route
                    for route in broker.route_updates[-1]
                }
                self.assertEqual(
                    route_before_replacement[first.id].camera_ip,
                    "192.0.2.10",
                )
                supervisor.tick()

                first_workers = [
                    worker
                    for worker in workers.started
                    if worker.config.camera_id == first.id
                ]
                self.assertEqual([worker.config.generation for worker in first_workers], [1, 2])
                self.assertFalse(first_workers[0].alive)
                self.assertTrue(first_workers[1].alive)
                self.assertTrue(original_second.alive)
                self.assertEqual(
                    {route.camera_id for route in broker.route_updates[-1]},
                    {first.id, second.id},
                )
                route_after_replacement = {
                    route.camera_id: route
                    for route in broker.route_updates[-1]
                }
                self.assertEqual(
                    route_after_replacement[first.id].camera_ip,
                    "192.0.2.12",
                )

    def test_deleting_camera_stops_worker_and_removes_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                broker = FakeRendezvousBroker()
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    rendezvous_broker=broker,
                )
                supervisor.reconcile()
                registry.delete_camera(camera.id)

                supervisor.reconcile()
                supervisor.tick()

                self.assertNotIn(camera.id, supervisor.snapshot())
                self.assertFalse(workers.started[0].alive)
                self.assertEqual(broker.route_updates[-1], ())

    def test_non_cooperative_worker_is_terminated_after_grace_deadline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory(cooperative_stop=False)
                now = [10.0]
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    clock=lambda: now[0],
                    stop_grace_seconds=5.0,
                )
                supervisor.reconcile()
                registry.update_camera(
                    camera.id,
                    replace(enabled_camera(), enabled=False),
                    expected_updated_at=camera.updated_at,
                )
                supervisor.reconcile()

                now[0] = 14.9
                supervisor.tick()
                self.assertEqual(workers.started[0].terminate_calls, 0)

                now[0] = 15.0
                supervisor.tick()

                self.assertEqual(workers.started[0].terminate_calls, 1)
                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.DISABLED,
                )

    def test_worker_status_event_updates_immutable_public_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                supervisor = Supervisor(registry, workers, runtime_for)
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=1,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.TRANSITION,
                            phase=GatewayPhase.STREAMING,
                            timestamp=10.0,
                            source_fps=9.8,
                            source_max_gap_ms=145.0,
                            source_frame_age_ms=42.0,
                        ),
                    )
                )

                supervisor.tick()
                snapshot = supervisor.snapshot()

                self.assertEqual(
                    snapshot[camera.id].state,
                    CameraPublicState.CONNECTING,
                )
                self.assertIsNotNone(
                    registry.get_diagnostics(camera.id)["last_connected_at"]
                )
                self.assertEqual(snapshot[camera.id].source_fps, 9.8)
                self.assertEqual(snapshot[camera.id].source_max_gap_ms, 145.0)
                self.assertEqual(snapshot[camera.id].source_frame_age_ms, 42.0)
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=1,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.LOG,
                            phase=GatewayPhase.STREAMING,
                            timestamp=11.0,
                            detail="protocol debug noise",
                            level="debug",
                        ),
                    )
                )
                supervisor.tick()
                self.assertEqual(
                    supervisor.snapshot()[camera.id].detail,
                    GatewayPhase.STREAMING.value,
                )
                with self.assertRaises(TypeError):
                    snapshot[camera.id] = snapshot[camera.id]  # type: ignore[index]

    def test_fatal_worker_error_survives_process_exit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                supervisor = Supervisor(registry, workers, runtime_for)
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.FATAL_ERROR,
                        camera_id=camera.id,
                        generation=1,
                        detail="simulated worker failure",
                    )
                )
                worker.exit_code = 1
                worker.alive = False

                supervisor.tick()

                status = supervisor.snapshot()[camera.id]
                self.assertEqual(status.state, CameraPublicState.RECONNECTING)
                self.assertEqual(status.last_error, "simulated worker failure")
                self.assertEqual(
                    registry.get_diagnostics(camera.id)["last_error"],
                    "simulated worker failure",
                )

    def test_invalid_nested_status_protocol_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                supervisor = Supervisor(registry, workers, runtime_for)
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=1,
                        status=GatewayStatusEvent(
                            protocol_version=2,
                            kind=GatewayEventKind.TRANSITION,
                            phase=GatewayPhase.STREAMING,
                            timestamp=10.0,
                        ),
                    )
                )

                supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.CONFIGURATION_ERROR,
                )

    def test_multiprocessing_worker_exchanges_versioned_events_and_reaps(self) -> None:
        config = WorkerLaunchConfig(
            camera_id="camera-id",
            revision="revision-1",
            generation=1,
            runtime=GatewayRuntimeConfig(
                did="TEST-000001-CAMERA",
                security_code="fake-test-code",
                camera_ip="192.0.2.10",
                local_ip="127.0.0.1",
                local_port=13000,
            ),
        )
        factory = MultiprocessingWorkerFactory(target=fake_process_worker)
        worker = factory.start(config)

        deadline = time.monotonic() + 2.0
        received: list[WorkerEvent] = []
        while time.monotonic() < deadline and not received:
            received.extend(worker.events())
            time.sleep(0.01)
        worker.request_stop()
        worker.join(timeout=2.0)
        received.extend(worker.events())

        self.assertTrue(
            any(event.kind == WorkerEventKind.STATUS for event in received)
        )
        self.assertTrue(
            any(event.kind == WorkerEventKind.CLEAN_EXIT for event in received)
        )
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)

    def test_crashed_one_of_four_restarts_independently_after_backoff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13008),
            ) as registry:
                cameras = []
                for index in range(4):
                    cameras.append(
                        registry.create_camera(
                            replace(
                                enabled_camera(),
                                did=f"TEST-00000{index + 1}-CAMERA",
                                display_name=f"Camera {index + 1}",
                                stream_key=f"camera-{index + 1}",
                                lan_ip=f"192.0.2.{index + 10}",
                            ),
                            validation_ok=True,
                        )
                    )
                workers = FakeWorkerFactory()
                broker = FakeRendezvousBroker()
                now = [0.0]
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    rendezvous_broker=broker,
                    clock=lambda: now[0],
                    backoff_jitter=lambda _delay: 0.0,
                )
                supervisor.reconcile()
                crashed = next(
                    worker
                    for worker in workers.started
                    if worker.config.camera_id == cameras[1].id
                )
                crashed.exit_code = 1
                crashed.alive = False

                supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[cameras[1].id].state,
                    CameraPublicState.RECONNECTING,
                )
                self.assertEqual(
                    supervisor.snapshot()[cameras[1].id].next_retry_at,
                    1.0,
                )
                self.assertTrue(
                    all(
                        worker.alive
                        for worker in workers.started
                        if worker.config.camera_id != cameras[1].id
                    )
                )
                self.assertEqual(
                    {route.camera_id for route in broker.route_updates[-1]},
                    {camera.id for camera in cameras if camera != cameras[1]},
                )

                now[0] = 1.0
                supervisor.tick()

                generations = [
                    worker.config.generation
                    for worker in workers.started
                    if worker.config.camera_id == cameras[1].id
                ]
                self.assertEqual(generations, [1, 2])
                self.assertEqual(len(workers.started), 5)
                self.assertEqual(
                    {route.camera_id for route in broker.route_updates[-1]},
                    {camera.id for camera in cameras},
                )

    def test_four_camera_soak_refreshes_metadata_and_recovers_isolated_failures(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13008),
            ) as registry:
                cameras = [
                    registry.create_camera(
                        replace(
                            enabled_camera(),
                            did=f"TEST-00000{index + 1}-CAMERA",
                            display_name=f"Camera {index + 1}",
                            stream_key=f"camera-{index + 1}",
                            lan_ip=f"192.0.2.{index + 10}",
                        ),
                        validation_ok=True,
                    )
                    for index in range(4)
                ]
                workers = FakeWorkerFactory()
                now = [0.0]
                wall_now = [100.0]
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                            video_codec="H264",
                            width=640,
                            height=480,
                        )
                        for camera in cameras
                    }
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    publisher_rtsp_port=8554,
                    media_readiness=readiness,
                    clock=lambda: now[0],
                    wall_clock=lambda: wall_now[0],
                    backoff_jitter=lambda _delay: 0.0,
                )
                supervisor.reconcile()

                emit_streaming(workers.started, at=wall_now[0])
                supervisor.tick()
                self.assertTrue(
                    all(
                        status.state == CameraPublicState.ONLINE
                        for status in supervisor.snapshot().values()
                    )
                )

                readiness.error = OSError("connection refused")
                wall_now[0] = 102.0
                emit_streaming(workers.started, at=wall_now[0])
                supervisor.tick()
                self.assertTrue(
                    all(
                        status.state == CameraPublicState.CONNECTING
                        and "readiness unavailable" in status.detail
                        for status in supervisor.snapshot().values()
                    )
                )
                self.assertTrue(all(worker.alive for worker in workers.started))

                readiness.error = None
                wall_now[0] = 103.0
                emit_streaming(workers.started, at=wall_now[0])
                supervisor.tick()
                self.assertTrue(
                    all(
                        status.state == CameraPublicState.ONLINE
                        for status in supervisor.snapshot().values()
                    )
                )

                unavailable = cameras[1]
                refreshed = cameras[2]
                readiness.statuses[unavailable.stream_key] = MediaPathStatus(
                    stream_key=unavailable.stream_key,
                    online=False,
                )
                readiness.statuses[refreshed.stream_key] = MediaPathStatus(
                    stream_key=refreshed.stream_key,
                    online=True,
                    video_codec="H264",
                    width=1920,
                    height=1080,
                )
                wall_now[0] = 104.0
                emit_streaming(workers.started, at=wall_now[0])
                supervisor.tick()

                statuses = supervisor.snapshot()
                self.assertEqual(
                    statuses[unavailable.id].state,
                    CameraPublicState.CONNECTING,
                )
                self.assertEqual(
                    (
                        statuses[refreshed.id].width,
                        statuses[refreshed.id].height,
                    ),
                    (1920, 1080),
                )
                self.assertEqual(
                    sum(
                        status.state == CameraPublicState.ONLINE
                        for status in statuses.values()
                    ),
                    3,
                )

                crashed = next(
                    worker
                    for worker in workers.started
                    if worker.config.camera_id == cameras[0].id
                )
                crashed.exit_code = 1
                crashed.alive = False
                supervisor.tick()
                self.assertEqual(
                    supervisor.snapshot()[cameras[0].id].state,
                    CameraPublicState.RECONNECTING,
                )
                self.assertTrue(
                    all(
                        worker.alive
                        for worker in workers.started
                        if worker.config.camera_id != cameras[0].id
                    )
                )

                readiness.statuses[unavailable.stream_key] = MediaPathStatus(
                    stream_key=unavailable.stream_key,
                    online=True,
                    video_codec="H264",
                    width=1280,
                    height=720,
                )
                now[0] = 1.0
                wall_now[0] = 105.0
                supervisor.tick()
                restarted = workers.started[-1]
                self.assertEqual(restarted.config.camera_id, cameras[0].id)
                self.assertEqual(restarted.config.generation, 2)
                assert restarted.pending_events is not None
                restarted.pending_events.append(
                    streaming_event(
                        restarted.config.camera_id,
                        restarted.config.generation,
                        at=wall_now[0],
                    )
                )
                supervisor.tick()

                for iteration in range(12):
                    now[0] += 1.0
                    wall_now[0] += 1.0
                    readiness.statuses[refreshed.stream_key] = MediaPathStatus(
                        stream_key=refreshed.stream_key,
                        online=True,
                        video_codec="H264",
                        width=1920 + iteration,
                        height=1080,
                    )
                    emit_streaming(workers.started, at=wall_now[0])
                    supervisor.tick()

                statuses = supervisor.snapshot()
                self.assertTrue(
                    all(
                        status.state == CameraPublicState.ONLINE
                        for status in statuses.values()
                    )
                )
                self.assertEqual(statuses[refreshed.id].width, 1931)
                self.assertEqual(len(workers.started), 5)
                self.assertEqual(
                    {
                        worker.config.runtime.local_port
                        for worker in workers.started
                        if worker.alive
                    },
                    {camera.worker_port for camera in cameras},
                )
                self.assertEqual(
                    {
                        worker.config.runtime.publish_url
                        for worker in workers.started
                        if worker.alive
                    },
                    {
                        f"rtsp://127.0.0.1:8554/{camera.stream_key}"
                        for camera in cameras
                    },
                )

    def test_registry_and_diagnostics_survive_restart_while_status_rebuilds(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            worker_ports = range(13000, 13004)

            with CameraRegistry(
                database_path,
                worker_ports=worker_ports,
            ) as registry:
                camera = registry.create_camera(
                    enabled_camera(),
                    validation_ok=True,
                )
                workers = FakeWorkerFactory()
                readiness = FakeMediaReadiness(
                    {
                        camera.stream_key: MediaPathStatus(
                            stream_key=camera.stream_key,
                            online=True,
                        )
                    }
                )
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    media_readiness=readiness,
                    wall_clock=lambda: 100.0,
                )
                supervisor.reconcile()
                worker = workers.started[0]
                assert worker.pending_events is not None
                worker.pending_events.append(
                    streaming_event(
                        camera.id,
                        worker.config.generation,
                        at=100.0,
                    )
                )
                supervisor.tick()
                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.ONLINE,
                )
                supervisor.shutdown()

            with CameraRegistry(
                database_path,
                worker_ports=worker_ports,
            ) as reopened:
                self.assertEqual(reopened.get_camera(camera.id), camera)
                diagnostics = reopened.get_diagnostics(camera.id)
                self.assertEqual(diagnostics["last_validation_ok"], 1)
                self.assertIsNotNone(diagnostics["last_connected_at"])

                replacement_workers = FakeWorkerFactory()
                replacement = Supervisor(
                    reopened,
                    replacement_workers,
                    runtime_for,
                    publisher_rtsp_port=8554,
                )
                self.assertEqual(replacement.snapshot(), {})

                replacement.reconcile()

                rebuilt = replacement.snapshot()[camera.id]
                self.assertEqual(rebuilt.state, CameraPublicState.STARTING)
                self.assertEqual(rebuilt.generation, 1)
                self.assertEqual(
                    supervisor.snapshot()[camera.id].state,
                    CameraPublicState.STOPPING,
                )
                self.assertEqual(
                    replacement_workers.started[0].config.runtime.local_port,
                    camera.worker_port,
                )
                self.assertEqual(
                    replacement_workers.started[0].config.runtime.publish_url,
                    "rtsp://127.0.0.1:8554/front-door",
                )
                replacement.shutdown()

    def test_shutdown_reaps_all_workers_without_reconciling_replacements(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13005),
            ) as registry:
                for index in range(2):
                    registry.create_camera(
                        replace(
                            enabled_camera(),
                            did=f"TEST-00000{index + 1}-CAMERA",
                            display_name=f"Camera {index + 1}",
                            stream_key=f"camera-{index + 1}",
                            lan_ip=f"192.0.2.{index + 10}",
                        ),
                        validation_ok=True,
                    )
                workers = FakeWorkerFactory(cooperative_stop=False)
                broker = FakeRendezvousBroker()
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    rendezvous_broker=broker,
                    stop_grace_seconds=0.0,
                )
                supervisor.reconcile()

                supervisor.shutdown()

                self.assertEqual(len(workers.started), 2)
                self.assertTrue(all(not worker.alive for worker in workers.started))
                self.assertTrue(
                    all(worker.terminate_calls == 1 for worker in workers.started)
                )
                self.assertTrue(
                    all(worker.close_calls == 1 for worker in workers.started)
                )
                self.assertEqual(broker.route_updates[-1], ())
                self.assertEqual(broker.close_calls, 1)

    def test_interrupted_health_does_not_reset_restart_backoff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                now = [0.0]
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    clock=lambda: now[0],
                    backoff_initial_seconds=10.0,
                    healthy_reset_seconds=30.0,
                    backoff_jitter=lambda _delay: 0.0,
                )
                supervisor.reconcile()
                workers.started[-1].exit_code = 1
                workers.started[-1].alive = False
                supervisor.tick()
                now[0] = 10.0
                supervisor.tick()

                worker = workers.started[-1]
                assert worker.pending_events is not None
                for phase in (GatewayPhase.STREAMING, GatewayPhase.CONNECTING):
                    worker.pending_events.append(
                        WorkerEvent(
                            protocol_version=1,
                            kind=WorkerEventKind.STATUS,
                            camera_id=camera.id,
                            generation=worker.config.generation,
                            status=GatewayStatusEvent(
                                protocol_version=1,
                                kind=GatewayEventKind.TRANSITION,
                                phase=phase,
                                timestamp=now[0],
                            ),
                        )
                    )
                    supervisor.tick()
                    now[0] += 10.0

                now[0] = 45.0
                supervisor.tick()
                worker.exit_code = 1
                worker.alive = False
                supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].next_retry_at,
                    65.0,
                )

    def test_restart_backoff_is_capped_and_resets_after_sustained_health(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(enabled_camera(), validation_ok=True)
                workers = FakeWorkerFactory()
                now = [0.0]
                supervisor = Supervisor(
                    registry,
                    workers,
                    runtime_for,
                    clock=lambda: now[0],
                    backoff_initial_seconds=20.0,
                    backoff_cap_seconds=60.0,
                    healthy_reset_seconds=30.0,
                    backoff_jitter=lambda _delay: 0.0,
                )
                supervisor.reconcile()

                expected_retries = [20.0, 60.0, 120.0]
                for expected_retry in expected_retries:
                    current = workers.started[-1]
                    current.exit_code = 1
                    current.alive = False
                    supervisor.tick()
                    self.assertEqual(
                        supervisor.snapshot()[camera.id].next_retry_at,
                        expected_retry,
                    )
                    now[0] = expected_retry
                    supervisor.tick()

                healthy = workers.started[-1]
                assert healthy.pending_events is not None
                healthy.pending_events.append(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.STATUS,
                        camera_id=camera.id,
                        generation=healthy.config.generation,
                        status=GatewayStatusEvent(
                            protocol_version=1,
                            kind=GatewayEventKind.TRANSITION,
                            phase=GatewayPhase.STREAMING,
                            timestamp=now[0],
                        ),
                    )
                )
                supervisor.tick()
                now[0] += 30.0
                supervisor.tick()
                healthy.exit_code = 1
                healthy.alive = False
                supervisor.tick()

                self.assertEqual(
                    supervisor.snapshot()[camera.id].next_retry_at,
                    now[0] + 20.0,
                )


if __name__ == "__main__":
    unittest.main()
