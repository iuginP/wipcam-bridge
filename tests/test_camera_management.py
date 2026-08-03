from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from wipcam_bridge.camera_management import (
    CameraCandidate,
    CameraConfiguration,
    CameraManagement,
    ControlCameraValidator,
    ManagementConflict,
    ManagementProvisioningFailed,
    ManagementUnavailable,
    ValidationResult,
)
from wipcam_bridge.camera_operations import OperationConflict
from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.control import ControlResult


def camera_input(**overrides: object) -> CameraCreate:
    values = {
        "did": "TEST-000001-CAMERA",
        "display_name": "Front door",
        "stream_key": "front-door",
        "lan_ip": "192.0.2.10",
        "security_code": "fake-test-code",
        "enabled": False,
        "video_profile": "default",
        "enable_audio": False,
        "publish_audio": False,
    }
    values.update(overrides)
    return CameraCreate(**values)


class StaticScanner:
    def __init__(self, candidates: tuple[CameraCandidate, ...]) -> None:
        self.candidates = candidates

    async def discover(self) -> tuple[CameraCandidate, ...]:
        return self.candidates


class BlockingScanner(StaticScanner):
    def __init__(self, candidates: tuple[CameraCandidate, ...]) -> None:
        super().__init__(candidates)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def discover(self) -> tuple[CameraCandidate, ...]:
        self.started.set()
        await self.release.wait()
        return self.candidates


class FailOnceScanner(StaticScanner):
    def __init__(self, candidates: tuple[CameraCandidate, ...]) -> None:
        super().__init__(candidates)
        self.calls = 0

    async def discover(self) -> tuple[CameraCandidate, ...]:
        self.calls += 1
        if self.calls == 1:
            raise OSError("simulated interface failure")
        return self.candidates


class StaticValidator:
    def __init__(
        self,
        result: ValidationResult | None = None,
    ) -> None:
        self.result = result or ValidationResult(
            ok=True,
            detail="authenticated",
        )
        self.local_ports: list[int] = []
        self.provision_calls: list[tuple[str, str, int]] = []

    async def validate(
        self,
        camera: CameraCreate,
        *,
        local_port: int,
    ) -> ValidationResult:
        del camera
        self.local_ports.append(local_port)
        return self.result

    async def provision(
        self,
        camera: CameraCreate,
        *,
        new_security_code: str,
        local_port: int,
    ) -> ValidationResult:
        self.provision_calls.append(
            (camera.security_code, new_security_code, local_port)
        )
        return self.result


class BlockingValidator(StaticValidator):
    def __init__(self) -> None:
        super().__init__()
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def validate(
        self,
        camera: CameraCreate,
        *,
        local_port: int,
    ) -> ValidationResult:
        self.local_ports.append(local_port)
        self.started.set()
        await self.release.wait()
        return self.result


class StaticReconciler:
    def __init__(self) -> None:
        self.calls = 0

    def reconcile(self) -> None:
        self.calls += 1


class BusyOperationGuard:
    def ensure_idle(self, _camera_id: str) -> None:
        raise OperationConflict("another camera operation is already running")


class CameraManagementTests(unittest.TestCase):
    def test_provisioning_reconnects_with_the_new_pin(self) -> None:
        validator = ControlCameraValidator(
            "192.0.2.2",
            32100,
            timeout=5.0,
        )
        changed = ControlResult(
            ok=True,
            changed=True,
            detail="security code changed",
        )
        verified = ControlResult(
            ok=True,
            changed=False,
            detail="authenticated and devinfo verified",
        )

        with patch(
            "wipcam_bridge.camera_management.ControlSession"
        ) as session_type:
            with patch.object(
                validator,
                "_run_session",
                new=AsyncMock(side_effect=[changed, verified]),
            ):
                result = asyncio.run(
                    validator.provision(
                        camera_input(security_code="old-test-code"),
                        new_security_code="new-test-code",
                        local_port=13000,
                    )
                )

        self.assertTrue(result.ok)
        self.assertIn("new PIN", result.detail)
        self.assertEqual(session_type.call_count, 2)
        first_runtime = session_type.call_args_list[0].args[0]
        second_runtime = session_type.call_args_list[1].args[0]
        self.assertEqual(first_runtime.security_code, "old-test-code")
        self.assertEqual(second_runtime.security_code, "new-test-code")
        self.assertEqual(
            session_type.call_args_list[0].kwargs["new_security_code"],
            "new-test-code",
        )
        self.assertNotIn(
            "new_security_code",
            session_type.call_args_list[1].kwargs,
        )

    def test_camera_mutation_conflicts_with_an_active_operation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(enabled=False),
                    validation_ok=None,
                )
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    StaticScanner(()),
                    StaticValidator(),
                    operation_guard=BusyOperationGuard(),
                )

                with self.assertRaisesRegex(
                    ManagementConflict,
                    "already running",
                ):
                    management.set_enabled(
                        camera.id,
                        True,
                        expected_updated_at=camera.updated_at,
                    )

    def test_validation_result_cannot_overwrite_newer_configuration(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(enabled=False),
                    validation_ok=None,
                )
                validator = BlockingValidator()
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    StaticScanner(()),
                    validator,
                )

                async def race_validation_and_edit():
                    validation = asyncio.create_task(
                        management.validate_camera(camera.id)
                    )
                    await validator.started.wait()
                    management.edit_camera(
                        camera.id,
                        CameraConfiguration(
                            did=camera.did,
                            display_name="Newer name",
                            lan_ip=camera.lan_ip,
                            security_code=camera.security_code,
                            video_profile=camera.video_profile,
                            enable_audio=camera.enable_audio,
                            publish_audio=camera.publish_audio,
                        ),
                        expected_updated_at=camera.updated_at,
                    )
                    validator.release.set()
                    with self.assertRaisesRegex(
                        ManagementConflict,
                        "changed",
                    ):
                        await validation

                asyncio.run(race_validation_and_edit())

                self.assertIsNone(
                    registry.get_diagnostics(camera.id)[
                        "last_validation_at"
                    ]
                )

    def test_unchanged_mutation_is_idempotent_and_does_not_reconcile(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(enabled=False),
                    validation_ok=None,
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    StaticValidator(),
                )

                unchanged = management.set_enabled(
                    camera.id,
                    False,
                    expected_updated_at=camera.updated_at,
                )

                self.assertEqual(unchanged, camera)
                self.assertEqual(reconciler.calls, 0)

    def test_scan_failure_is_contained_and_releases_serialization(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                scanner = FailOnceScanner(())
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    scanner,
                    StaticValidator(),
                )

                async def retry_scan():
                    with self.assertRaisesRegex(
                        ManagementUnavailable,
                        "camera scan failed",
                    ):
                        await management.scan()
                    return await management.scan()

                retried = asyncio.run(retry_scan())

                self.assertFalse(retried.running)
                self.assertEqual(scanner.calls, 2)

    def test_duplicate_input_does_not_mutate_or_reconcile_runtime(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                original = registry.create_camera(
                    camera_input(),
                    validation_ok=None,
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    StaticValidator(),
                )

                with self.assertRaises(ManagementConflict):
                    asyncio.run(
                        management.add_camera(
                            camera_input(
                                stream_key="other-camera",
                                lan_ip="192.0.2.11",
                            ),
                        )
                    )

                self.assertEqual(registry.list_cameras(), [original])
                self.assertEqual(reconciler.calls, 0)

    def test_scan_results_expire_without_being_persisted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                now = [10.0]
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    StaticScanner(
                        (
                            CameraCandidate(
                                did="TEST-000002-CAMERA",
                                label="Garage",
                                lan_ip="192.0.2.11",
                            ),
                        )
                    ),
                    StaticValidator(),
                    clock=lambda: now[0],
                    scan_ttl_seconds=30.0,
                )

                scanned = asyncio.run(management.scan())
                now[0] = 40.0
                expired = management.scan_snapshot()

                self.assertEqual(len(scanned.candidates), 1)
                self.assertEqual(expired.candidates, ())
                self.assertEqual(registry.list_cameras(), [])

    def test_removal_requires_current_version_name_and_stream_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(enabled=True),
                    validation_ok=True,
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    StaticValidator(),
                )

                with self.assertRaisesRegex(
                    ManagementConflict,
                    "confirmation",
                ):
                    management.remove_camera(
                        camera.id,
                        confirmation="Front door",
                        expected_updated_at=camera.updated_at,
                    )

                removed = management.remove_camera(
                    camera.id,
                    confirmation="Front door / front-door",
                    expected_updated_at=camera.updated_at,
                )

                self.assertEqual(removed, camera)
                self.assertEqual(registry.list_cameras(), [])
                self.assertEqual(reconciler.calls, 1)

    def test_validation_uses_a_temporary_port_and_records_the_result(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(enabled=True),
                    validation_ok=True,
                )
                validator = StaticValidator(
                    ValidationResult(
                        ok=False,
                        detail="camera rejected security code",
                    )
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    validator,
                )

                result = asyncio.run(management.validate_camera(camera.id))

                self.assertEqual(result, validator.result)
                self.assertEqual(validator.local_ports, [13001])
                self.assertTrue(registry.get_camera(camera.id).enabled)
                diagnostics = registry.get_diagnostics(camera.id)
                self.assertEqual(diagnostics["last_validation_ok"], 0)
                self.assertEqual(
                    diagnostics["last_validation_error"],
                    "camera rejected security code",
                )
                self.assertEqual(reconciler.calls, 0)

    def test_stream_key_changes_only_through_the_explicit_operation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                original = registry.create_camera(
                    camera_input(enabled=True),
                    validation_ok=True,
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    StaticValidator(),
                )

                updated = management.change_stream_key(
                    original.id,
                    "front-entrance",
                    expected_updated_at=original.updated_at,
                )

                self.assertEqual(updated.stream_key, "front-entrance")
                self.assertEqual(reconciler.calls, 1)

    def test_enable_and_disable_commit_desired_state_and_reconcile(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                original = registry.create_camera(
                    camera_input(enabled=False),
                    validation_ok=None,
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    StaticValidator(),
                )

                enabled = management.set_enabled(
                    original.id,
                    True,
                    expected_updated_at=original.updated_at,
                )
                disabled = management.set_enabled(
                    enabled.id,
                    False,
                    expected_updated_at=enabled.updated_at,
                )

                self.assertTrue(enabled.enabled)
                self.assertFalse(disabled.enabled)
                self.assertEqual(reconciler.calls, 2)

    def test_edit_is_optimistic_and_cannot_change_enabled_or_stream_key(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                original = registry.create_camera(
                    camera_input(enabled=True),
                    validation_ok=True,
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    StaticValidator(),
                )
                configuration = CameraConfiguration(
                    did=original.did,
                    display_name="Front entrance",
                    lan_ip=original.lan_ip,
                    security_code=original.security_code,
                    video_profile="high",
                    enable_audio=True,
                    publish_audio=False,
                )

                updated = management.edit_camera(
                    original.id,
                    configuration,
                    expected_updated_at=original.updated_at,
                )

                self.assertEqual(updated.display_name, "Front entrance")
                self.assertEqual(updated.stream_key, original.stream_key)
                self.assertTrue(updated.enabled)
                self.assertEqual(updated.video_profile, "high")
                self.assertEqual(reconciler.calls, 1)
                with self.assertRaisesRegex(
                    ManagementConflict,
                    "another request",
                ):
                    management.edit_camera(
                        original.id,
                        configuration,
                        expected_updated_at=original.updated_at,
                    )

    def test_add_saves_requested_enabled_state_without_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                validator = StaticValidator(
                    ValidationResult(
                        ok=False,
                        detail="camera rejected security code",
                    )
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    validator,
                )

                result = asyncio.run(
                    management.add_camera(
                        camera_input(enabled=True),
                    )
                )

                self.assertTrue(result.camera.enabled)
                self.assertIsNone(result.validation)
                self.assertEqual(validator.local_ports, [])
                diagnostics = registry.get_diagnostics(result.camera.id)
                self.assertIsNone(diagnostics["last_validation_ok"])
                self.assertIsNone(diagnostics["last_validation_error"])
                self.assertEqual(reconciler.calls, 1)

    def test_first_time_setup_verifies_new_pin_before_persisting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                validator = StaticValidator()
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    validator,
                )

                result = asyncio.run(
                    management.add_camera(
                        camera_input(security_code="old-test-code", enabled=True),
                        new_security_code="new-test-code",
                    )
                )

                self.assertEqual(
                    validator.provision_calls,
                    [("old-test-code", "new-test-code", 13000)],
                )
                self.assertEqual(result.camera.security_code, "new-test-code")
                self.assertTrue(result.validation and result.validation.ok)
                self.assertEqual(registry.list_cameras(), [result.camera])
                self.assertEqual(reconciler.calls, 1)

    def test_invalid_camera_is_rejected_before_pin_change(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                validator = StaticValidator()
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    StaticScanner(()),
                    validator,
                )

                with self.assertRaisesRegex(ValueError, "stream key"):
                    asyncio.run(
                        management.add_camera(
                            camera_input(
                                stream_key="Not a valid stream key",
                                security_code="old-test-code",
                            ),
                            new_security_code="new-test-code",
                        )
                    )

                self.assertEqual(validator.provision_calls, [])
                self.assertEqual(registry.list_cameras(), [])

    def test_failed_first_time_setup_does_not_persist_camera(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                validator = StaticValidator(
                    ValidationResult(
                        ok=False,
                        detail="new security code was rejected",
                    )
                )
                reconciler = StaticReconciler()
                management = CameraManagement(
                    registry,
                    reconciler,
                    StaticScanner(()),
                    validator,
                )

                with self.assertRaisesRegex(
                    ManagementProvisioningFailed,
                    "new security code was rejected",
                ):
                    asyncio.run(
                        management.add_camera(
                            camera_input(
                                security_code="old-test-code",
                                enabled=True,
                            ),
                            new_security_code="new-test-code",
                        )
                    )

                self.assertEqual(registry.list_cameras(), [])
                self.assertEqual(reconciler.calls, 0)

    def test_unsaved_camera_can_be_tested_without_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                validator = StaticValidator(
                    ValidationResult(ok=True, detail="authenticated"),
                )
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    StaticScanner(()),
                    validator,
                )

                result = asyncio.run(
                    management.test_camera(camera_input(enabled=True))
                )

                self.assertTrue(result.ok)
                self.assertEqual(result.detail, "authenticated")
                self.assertEqual(validator.local_ports, [13000])
                self.assertEqual(registry.list_cameras(), [])

    def test_only_one_scan_can_run_at_a_time(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                scanner = BlockingScanner(())
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    scanner,
                    StaticValidator(),
                )

                async def exercise_concurrency():
                    first = asyncio.create_task(management.scan())
                    await scanner.started.wait()
                    running = management.scan_snapshot()
                    with self.assertRaisesRegex(
                        ManagementConflict,
                        "already running",
                    ):
                        await management.scan()
                    scanner.release.set()
                    await first
                    return running

                running = asyncio.run(exercise_concurrency())

                self.assertTrue(running.running)

    def test_scan_deduplicates_by_did_and_marks_registered_cameras(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                existing = registry.create_camera(
                    camera_input(),
                    validation_ok=None,
                )
                scanner = StaticScanner(
                    (
                        CameraCandidate(
                            did=existing.did,
                            label="Front camera",
                            lan_ip="192.0.2.10",
                        ),
                        CameraCandidate(
                            did=existing.did,
                            label="Duplicate response",
                            lan_ip="192.0.2.99",
                        ),
                        CameraCandidate(
                            did="TEST-000002-CAMERA",
                            label="Garage",
                            lan_ip="192.0.2.11",
                        ),
                    )
                )
                management = CameraManagement(
                    registry,
                    StaticReconciler(),
                    scanner,
                    StaticValidator(),
                    clock=lambda: 10.0,
                )

                snapshot = asyncio.run(management.scan())

                self.assertFalse(snapshot.running)
                self.assertEqual(
                    [(item.did, item.lan_ip) for item in snapshot.candidates],
                    [
                        (existing.did, "192.0.2.10"),
                        ("TEST-000002-CAMERA", "192.0.2.11"),
                    ],
                )
                self.assertEqual(
                    snapshot.candidates[0].existing_camera_id,
                    existing.id,
                )
                self.assertIsNone(
                    snapshot.candidates[1].existing_camera_id,
                )


if __name__ == "__main__":
    unittest.main()
