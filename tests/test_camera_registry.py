from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from wipcam_bridge.camera_registry import (
    CameraCreate,
    CameraRegistry,
    RegistryConflict,
    RegistryError,
)


def camera_input(**overrides: object) -> CameraCreate:
    camera = CameraCreate(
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
    return replace(camera, **overrides)


class CameraRegistryTests(unittest.TestCase):
    def test_fresh_database_runs_numbered_migrations_and_reopens(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"

            with CameraRegistry(database_path, worker_ports=range(13000, 13004)) as registry:
                self.assertEqual(registry.schema_version, 9)

            with CameraRegistry(database_path, worker_ports=range(13000, 13004)) as registry:
                self.assertEqual(registry.schema_version, 9)

    def test_create_preserves_enabled_state_independently_of_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            camera = camera_input()

            with CameraRegistry(database_path, worker_ports=range(13000, 13004)) as registry:
                created = registry.create_camera(camera, validation_ok=False)

                self.assertTrue(created.enabled)
                self.assertEqual(created.worker_port, 13000)
                self.assertEqual(
                    registry.get_camera_by_stream_key("front-door"),
                    created,
                )
                with self.assertRaises(KeyError):
                    registry.get_camera_by_stream_key("missing-camera")

            with CameraRegistry(database_path, worker_ports=range(13000, 13004)) as registry:
                self.assertEqual(registry.get_camera(created.id), created)

    def test_did_and_stream_key_are_globally_unique(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                registry.create_camera(camera_input(), validation_ok=True)

                with self.assertRaises(RegistryConflict):
                    registry.create_camera(
                        camera_input(stream_key="different-key"),
                        validation_ok=True,
                    )
                with self.assertRaises(RegistryConflict):
                    registry.create_camera(
                        camera_input(
                            did="TEST-000002-CAMERA",
                            lan_ip="192.0.2.11",
                        ),
                        validation_ok=True,
                    )

    def test_camera_crud_uses_optimistic_updates_and_cascade_delete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                created = registry.create_camera(camera_input(), validation_ok=True)
                updated = registry.update_camera(
                    created.id,
                    replace(camera_input(), display_name="Front entrance", enabled=False),
                    expected_updated_at=created.updated_at,
                )

                self.assertEqual(updated.display_name, "Front entrance")
                self.assertFalse(updated.enabled)
                self.assertEqual(registry.list_cameras(), [updated])
                with self.assertRaises(RegistryConflict):
                    registry.update_camera(
                        created.id,
                        camera_input(),
                        expected_updated_at=created.updated_at,
                    )

                registry.delete_camera(created.id)

                self.assertEqual(registry.list_cameras(), [])
                with self.assertRaises(KeyError):
                    registry.get_diagnostics(created.id)

    def test_temporary_port_leases_do_not_collide_and_are_released(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                first = registry.create_camera(camera_input(), validation_ok=True)

                with registry.temporary_port_lease("validation-1") as temporary_port:
                    second = registry.create_camera(
                        camera_input(
                            did="TEST-000002-CAMERA",
                            stream_key="back-door",
                            lan_ip="192.0.2.11",
                        ),
                        validation_ok=True,
                    )

                with registry.temporary_port_lease("validation-2") as reused_port:
                    self.assertEqual(
                        (first.worker_port, temporary_port, second.worker_port, reused_port),
                        (13000, 13001, 13002, 13001),
                    )

    def test_enabled_cameras_cannot_share_a_lan_ip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                registry.create_camera(camera_input(), validation_ok=True)

                with self.assertRaises(RegistryConflict):
                    registry.create_camera(
                        camera_input(
                            did="TEST-000002-CAMERA",
                            stream_key="garage",
                        ),
                        validation_ok=True,
                    )

    def test_camera_fields_are_validated_before_writes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                with self.assertRaisesRegex(RegistryError, "published audio"):
                    registry.create_camera(
                        camera_input(publish_audio=True),
                        validation_ok=True,
                    )
                with self.assertRaisesRegex(RegistryError, "stream key"):
                    registry.create_camera(
                        camera_input(stream_key="../unsafe"),
                        validation_ok=True,
                    )

    def test_diagnostic_summaries_record_validation_and_connection_transitions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(camera_input(), validation_ok=True)

                validation = registry.record_validation(
                    camera.id,
                    ok=False,
                    error="simulated validation failure",
                )
                connected = registry.record_connection(camera.id, connected=True)
                disconnected = registry.record_connection(
                    camera.id,
                    connected=False,
                    error="simulated disconnect",
                )

                self.assertEqual(validation["last_validation_ok"], 0)
                self.assertEqual(
                    validation["last_validation_error"],
                    "simulated validation failure",
                )
                self.assertIsNotNone(connected["last_connected_at"])
                self.assertEqual(disconnected["last_error"], "simulated disconnect")

if __name__ == "__main__":
    unittest.main()
