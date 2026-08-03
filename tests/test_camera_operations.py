from __future__ import annotations

import tempfile
import threading
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
import unittest
from pathlib import Path

from wipcam_bridge.camera_operations import (
    CameraOperations,
    OperationCommand,
    OperationRisk,
    OperationState,
)
from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry


def create_camera(registry: CameraRegistry, suffix: str = "1"):
    return registry.create_camera(
        CameraCreate(
            did=f"TEST-00000{suffix}-CAMERA",
            display_name=f"Camera {suffix}",
            stream_key=f"camera-{suffix}",
            lan_ip=f"192.0.2.{suffix}",
            security_code="fake-test-code",
            enabled=True,
            video_profile="default",
            enable_audio=False,
            publish_audio=False,
        ),
        validation_ok=True,
    )


class CameraOperationsTests(unittest.TestCase):
    def test_audit_log_excludes_parameters_results_and_camera_secrets(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = create_camera(registry)
                with self.assertLogs(
                    "wipcam_bridge.audit", level="INFO"
                ) as captured:
                    with CameraOperations(
                        registry,
                        handlers={
                            "inspect_file": lambda context: context.succeed(
                                "inspected",
                                result={"raw": "<secret-result/>"},
                            )
                        },
                    ) as operations:
                        submitted = operations.submit(
                            OperationCommand(
                                camera_id=camera.id,
                                operation_type="inspect_file",
                                risk=OperationRisk.READ_ONLY,
                                parameters={"raw": "<secret-parameter/>"},
                                initiated_by="operator",
                                expected_camera_updated_at=camera.updated_at,
                            )
                        )
                        operations.wait(submitted.id, timeout=2)

                audit = "\n".join(captured.output)
                self.assertIn("operation_submitted", audit)
                self.assertIn(submitted.id, audit)
                self.assertIn("state=succeeded", audit)
                self.assertNotIn("<secret-parameter/>", audit)
                self.assertNotIn("<secret-result/>", audit)
                self.assertNotIn("fake-test-code", audit)

    def test_submit_persists_a_typed_operation_and_result(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = create_camera(registry)
                with CameraOperations(
                    registry,
                    handlers={
                        "inspect_file": lambda context: context.succeed(
                            "file inspected",
                            result={"bytes": 2985},
                        )
                    },
                ) as operations:
                    submitted = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={"file": "config_xml"},
                            initiated_by="operator",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    completed = operations.wait(submitted.id, timeout=2)

                self.assertEqual(completed.state, OperationState.SUCCEEDED)
                self.assertEqual(completed.detail, "file inspected")
                self.assertEqual(completed.result, {"bytes": 2985})
                self.assertEqual(completed.parameters, {"file": "config_xml"})
                self.assertEqual(completed.initiated_by, "operator")
                self.assertEqual(
                    operations.list_for_camera(camera.id),
                    [completed],
                )

            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                self.assertEqual(registry.schema_version, 9)
                with CameraOperations(registry) as operations:
                    persisted = operations.get(submitted.id)

                self.assertEqual(persisted, completed)

    def test_operations_queue_per_camera_but_run_other_cameras_concurrently(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                first_camera = create_camera(registry, "1")
                second_camera = create_camera(registry, "2")
                both_started = threading.Barrier(3)
                release = threading.Event()

                def blocking_handler(context):
                    context.phase(OperationState.READING, "reading")
                    if context.operation.parameters.get("block"):
                        both_started.wait(timeout=2)
                        release.wait(timeout=2)
                    context.succeed("done")

                with CameraOperations(
                    registry,
                    handlers={"inspect_file": blocking_handler},
                    max_workers=2,
                ) as operations:
                    first = operations.submit(
                        OperationCommand(
                            camera_id=first_camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={"block": True},
                            initiated_by="operator",
                            expected_camera_updated_at=(
                                first_camera.updated_at
                            ),
                        )
                    )
                    second = operations.submit(
                        OperationCommand(
                            camera_id=second_camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={"block": True},
                            initiated_by="operator",
                            expected_camera_updated_at=(
                                second_camera.updated_at
                            ),
                        )
                    )
                    both_started.wait(timeout=2)

                    queued = operations.submit(
                        OperationCommand(
                            camera_id=first_camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={},
                            initiated_by="operator",
                            expected_camera_updated_at=(
                                first_camera.updated_at
                            ),
                        )
                    )
                    self.assertEqual(
                        operations.get(queued.id).state,
                        OperationState.QUEUED,
                    )

                    release.set()
                    self.assertEqual(
                        operations.wait(first.id, timeout=2).state,
                        OperationState.SUCCEEDED,
                    )
                    self.assertEqual(
                        operations.wait(second.id, timeout=2).state,
                        OperationState.SUCCEEDED,
                    )
                    self.assertEqual(
                        operations.wait(queued.id, timeout=2).state,
                        OperationState.SUCCEEDED,
                    )

    def test_restart_never_replays_an_uncertain_disruptive_operation(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = create_camera(registry)
                now = datetime.now(UTC).isoformat()
                with closing(sqlite3.connect(database_path)) as connection, connection:
                    connection.execute(
                        """
                        INSERT INTO camera_operations (
                            id, camera_id, operation_type, risk, state,
                            parameters_json, initiated_by,
                            camera_updated_at, detail, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            "interrupted-reboot",
                            camera.id,
                            "reboot",
                            "disruptive",
                            "rebooting",
                            "{}",
                            "operator",
                            camera.updated_at,
                            "reboot sent",
                            now,
                            now,
                        ),
                    )

                calls: list[str] = []
                with CameraOperations(
                    registry,
                    handlers={"reboot": lambda _context: calls.append("run")},
                ) as operations:
                    recovered = operations.get("interrupted-reboot")

                self.assertEqual(calls, [])
                self.assertEqual(
                    recovered.state,
                    OperationState.UNKNOWN_OUTCOME,
                )
                self.assertIn("service restarted", recovered.detail)
                self.assertIsNotNone(recovered.completed_at)

    def test_timed_out_write_releases_the_next_queued_operation(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = create_camera(registry)
                release_write = threading.Event()
                reboot_started = threading.Event()

                def stuck_write(context):
                    context.phase(OperationState.WRITING, "writing")
                    release_write.wait(timeout=2)
                    context.succeed("late write result")

                def reboot(context):
                    reboot_started.set()
                    context.succeed("camera rebooted")

                with CameraOperations(
                    registry,
                    handlers={
                        "force_resolution": stuck_write,
                        "reboot": reboot,
                    },
                    max_workers=2,
                    operation_timeout=0.05,
                ) as operations:
                    write = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="force_resolution",
                            risk=OperationRisk.PERSISTENT_WRITE,
                            parameters={},
                            initiated_by="operator",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    queued_reboot = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="reboot",
                            risk=OperationRisk.DISRUPTIVE,
                            parameters={},
                            initiated_by="operator",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )

                    timed_out = operations.wait(write.id, timeout=1)
                    rebooted = operations.wait(queued_reboot.id, timeout=1)
                    release_write.set()

                    self.assertEqual(
                        timed_out.state,
                        OperationState.UNKNOWN_OUTCOME,
                    )
                    self.assertIn("execution timeout", timed_out.detail)
                    self.assertTrue(reboot_started.is_set())
                    self.assertEqual(
                        rebooted.state,
                        OperationState.SUCCEEDED,
                    )
                    self.assertEqual(
                        operations.get(write.id).state,
                        OperationState.UNKNOWN_OUTCOME,
                    )


if __name__ == "__main__":
    unittest.main()
