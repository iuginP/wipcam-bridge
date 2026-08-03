from __future__ import annotations

import hashlib
import tempfile
import unittest
from pathlib import Path

from wipcam_bridge.camera_files import CameraFiles
from wipcam_bridge.camera_operations import (
    CameraOperations,
    OperationCommand,
    OperationRisk,
    OperationState,
)
from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.camera_shell import CameraFile
from wipcam_bridge.camera_shell import CAMERA_FILE_ALLOWLIST
from wipcam_bridge.camera_snapshots import CameraSnapshots


class StaticShell:
    def __init__(self) -> None:
        self.reads: list[str] = []

    def read_file(self, host: str, file_id: str) -> CameraFile:
        self.reads.append(file_id)
        content = (
            f"<{file_id}><Password>raw-secret</Password>"
            f"</{file_id}>\n"
        ).encode()
        return CameraFile(
            file_id=file_id,
            path=CAMERA_FILE_ALLOWLIST[file_id],
            content=content,
            size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            retrieved_at="2026-07-25T12:00:00+00:00",
        )


class CameraFilesTests(unittest.TestCase):
    def test_config_read_retains_baseline_without_exposing_content_in_operation(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    CameraCreate(
                        did="TEST-000001-CAMERA",
                        display_name="Front door",
                        stream_key="front-door",
                        lan_ip="192.0.2.10",
                        security_code="fake-test-code",
                        enabled=True,
                        video_profile="default",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                snapshots = CameraSnapshots(registry.database_path)
                shell = StaticShell()
                files = CameraFiles(shell, snapshots=snapshots)
                with CameraOperations(
                    registry,
                    handlers={"inspect_file": files.inspect},
                ) as operations:
                    submitted = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={"file_id": "config_xml"},
                            initiated_by="operator",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    completed = operations.wait(submitted.id, timeout=2)
                    retrieved = snapshots.get(
                        camera.id,
                        completed.result["version_id"],
                    )
                    second = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={"file_id": "wifi_xml"},
                            initiated_by="operator",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    operations.wait(second.id, timeout=2)

                self.assertEqual(completed.state, OperationState.SUCCEEDED)
                self.assertEqual(
                    completed.result["size"], retrieved.byte_length
                )
                self.assertNotIn(
                    "raw-secret",
                    str(completed.parameters) + str(completed.result),
                )
                self.assertIn(b"raw-secret", retrieved.content)
                retained = snapshots.list(camera.id)
                baselines = [
                    item for item in retained if item.immutable_baseline
                ]
                self.assertEqual(len(baselines), len(CAMERA_FILE_ALLOWLIST))
                self.assertTrue(
                    all(item.immutable_baseline for item in baselines)
                )
                self.assertEqual(
                    snapshots.baseline_file_ids(camera.id),
                    set(CAMERA_FILE_ALLOWLIST),
                )
                self.assertEqual(
                    shell.reads,
                    [*CAMERA_FILE_ALLOWLIST, "wifi_xml"],
                )
                self.assertEqual(
                    {item.file_id for item in retained if item.reason == "observed"},
                    {"config_xml", "wifi_xml"},
                )
                self.assertIsNotNone(completed.result["version_id"])


if __name__ == "__main__":
    unittest.main()
