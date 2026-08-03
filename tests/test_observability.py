from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.observability import ProductionObservability
from wipcam_bridge.supervisor import CameraPublicState, CameraStatusSnapshot


class FakeSupervisor:
    def __init__(self) -> None:
        self.tick_age = 0.2

    def last_tick_age(self) -> float:
        return self.tick_age

    def rendezvous_snapshot(self):
        return type("Snapshot", (), {"last_error": None})()

    def snapshot(self):
        return getattr(self, "snapshots", {})


class FakeMediaMtx:
    def __init__(self) -> None:
        self.error: Exception | None = None

    def reachable(self) -> None:
        if self.error is not None:
            raise self.error


class ProductionObservabilityTests(unittest.TestCase):
    @staticmethod
    def camera() -> CameraCreate:
        return CameraCreate(
            did="TEST-000001-CAMERA",
            display_name="Secret front door",
            stream_key="front-door",
            lan_ip="192.0.2.10",
            security_code="never-export-this",
            enabled=True,
            video_profile="default",
            enable_audio=False,
            publish_audio=False,
        )

    def test_readiness_distinguishes_dependency_failure_from_liveness(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = FakeSupervisor()
                mediamtx = FakeMediaMtx()
                observability = ProductionObservability(
                    registry.database_path,
                    registry,
                    supervisor,
                    mediamtx,
                    expected_schema_version=registry.schema_version,
                    supervisor_stale_seconds=2,
                )

                healthy = observability.readiness()
                mediamtx.error = RuntimeError("offline")
                unavailable = observability.readiness()

                self.assertTrue(healthy.ready)
                self.assertEqual(healthy.checks["sqlite"], "ok")
                self.assertFalse(unavailable.ready)
                self.assertEqual(
                    unavailable.checks["mediamtx"],
                    "unavailable",
                )

    def test_metrics_and_offline_warning_expose_only_bounded_camera_id(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    self.camera(), validation_ok=True
                )
                supervisor = FakeSupervisor()
                supervisor.snapshots = {
                    camera.id: CameraStatusSnapshot(
                        camera_id=camera.id,
                        state=CameraPublicState.RECONNECTING,
                        detail="retrying",
                        generation=1,
                        worker_pid=None,
                        last_transition_at=900,
                        last_frame_at=850,
                        publisher_ready=False,
                        mediamtx_ready=False,
                        counters=(("stream_restarts", 3),),
                    )
                }
                observability = ProductionObservability(
                    registry.database_path,
                    registry,
                    supervisor,
                    FakeMediaMtx(),
                    expected_schema_version=registry.schema_version,
                    supervisor_stale_seconds=2,
                    wall_clock=lambda: 1000,
                )

                metrics = observability.prometheus_metrics()
                warning = observability.offline_warnings(60)[camera.id]

                self.assertIn(f'camera_id="{camera.id}"', metrics)
                self.assertIn("wipcam_camera_reconnects_total", metrics)
                self.assertNotIn("Secret front door", metrics)
                self.assertNotIn("192.0.2.10", metrics)
                self.assertNotIn("never-export-this", metrics)
                self.assertTrue(warning.warning)
                self.assertEqual(warning.age_seconds, 100)


if __name__ == "__main__":
    unittest.main()
