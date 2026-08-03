from __future__ import annotations

import unittest
import hashlib
import tempfile
from pathlib import Path

from wipcam_bridge.camera_configuration_writes import (
    ConfigurationMutationError,
    force_substream_resolution,
    force_substream_to_main_resolution,
)
from wipcam_bridge.camera_controls import CameraControls
from wipcam_bridge.camera_operations import (
    CameraOperations,
    OperationCommand,
    OperationRisk,
    OperationState,
)
from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.camera_shell import CameraFile
from wipcam_bridge.camera_snapshots import CameraSnapshots
from wipcam_bridge.supervisor import (
    CameraPublicState,
    CameraStatusSnapshot,
)


CONFIG_XML = (
    b'<?xml version="1.0"?>\r\n'
    b"<root>\r\n"
    b"  <!-- firmware parser requires the original document layout -->\r\n"
    b"  <Video><Quality>2</Quality></Video>\r\n"
    b"  <Factory>\r\n"
    b"    <VideoQuality>\r\n"
    b"      <MainStream><Width>1280</Width><Height>720</Height>"
    b"<fps>30</fps><bitrate>2048</bitrate></MainStream>\r\n"
    b"      <SubStream><Width>640</Width><Height>480</Height>"
    b"<fps>15</fps><bitrate>256</bitrate></SubStream>\r\n"
    b"    </VideoQuality>\r\n"
    b"  </Factory>\r\n"
    b"  <Password>cleartext</Password>\r\n"
    b"</root>\r\n"
)


class CameraConfigurationMutationTests(unittest.TestCase):
    def test_only_approved_substream_dimensions_change(self) -> None:
        candidate = force_substream_resolution(CONFIG_XML, 1280, 720)

        self.assertEqual(
            candidate,
            CONFIG_XML.replace(
                b"<SubStream><Width>640</Width><Height>480</Height>",
                b"<SubStream><Width>1280</Width><Height>720</Height>",
            ),
        )

    def test_experimental_channel_zero_applies_working_full_hd_recipe(
        self,
    ) -> None:
        candidate, width, height = force_substream_to_main_resolution(
            CONFIG_XML
        )

        self.assertEqual((width, height), (1280, 720))
        self.assertEqual(
            candidate,
            (
                CONFIG_XML.replace(
                    b"<Quality>2</Quality>",
                    b"<Quality>5</Quality>",
                )
                .replace(
                    b"<SubStream><Width>640</Width><Height>480</Height>"
                    b"<fps>15</fps><bitrate>256</bitrate></SubStream>",
                    b"<SubStream><Width>1280</Width><Height>720</Height>"
                    b"<fps>30</fps><bitrate>2048</bitrate></SubStream>",
                )
            ),
        )
        self.assertTrue(candidate.startswith(b'<?xml version="1.0"?>\r\n'))
        self.assertIn(
            b"<!-- firmware parser requires the original document layout -->",
            candidate,
        )

    def test_rejects_unapproved_presets_and_missing_exact_nodes(self) -> None:
        with self.assertRaises(ConfigurationMutationError):
            force_substream_resolution(CONFIG_XML, 1920, 1080)
        with self.assertRaises(ConfigurationMutationError):
            force_substream_resolution(
                b"<root><Factory /></root>",
                1280,
                720,
            )

    def test_force_resolution_snapshots_writes_reboots_and_verifies(self) -> None:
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
                        security_code="old-test-code",
                        enabled=True,
                        video_profile="default",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                snapshots = CameraSnapshots(registry.database_path)
                shell = RecordingShell()
                supervisor = RecoveringSupervisor()
                controls = CameraControls(
                    supervisor,
                    shell,
                    registry,
                    reboot_command="reboot",
                    boot_grace_seconds=0,
                    recovery_timeout=2,
                    quiesce_timeout=2,
                    snapshots=snapshots,
                    sleep=lambda _seconds: None,
                )
                with CameraOperations(
                    registry,
                    handlers={
                        "force_resolution": controls.force_resolution
                    },
                ) as operations:
                    submitted = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="force_resolution",
                            risk=OperationRisk.PERSISTENT_WRITE,
                            parameters={"width": 1280, "height": 720},
                            initiated_by="admin",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    completed = operations.wait(submitted.id, timeout=2)

                self.assertEqual(completed.state, OperationState.SUCCEEDED)
                self.assertIn(b"<Width>1280</Width>", shell.replacement)
                self.assertEqual(shell.reboots, 1)
                retained = snapshots.list(camera.id)
                self.assertEqual(len(retained), 3)
                self.assertTrue(retained[0].immutable_baseline)
                applied = [
                    item for item in retained if item.reason == "applied"
                ]
                self.assertEqual(len(applied), 1)
                self.assertIn(
                    b"<SubStream><Width>1280</Width><Height>720</Height>",
                    applied[0].content,
                )
                self.assertEqual(
                    {
                        item.operation_outcome
                        for item in retained
                        if not item.immutable_baseline
                    },
                    {"succeeded"},
                )

    def test_restore_snapshot_retains_current_file_and_recovers_stream(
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
                        security_code="old-test-code",
                        enabled=True,
                        video_profile="default",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                snapshots = CameraSnapshots(registry.database_path)
                selected = snapshots.capture_baseline(
                    camera.id,
                    CONFIG_XML,
                    source_operation_id=None,
                )
                current = force_substream_resolution(
                    CONFIG_XML, 1280, 720
                )
                shell = RecordingShell(source=current)
                supervisor = RecoveringSupervisor()
                controls = CameraControls(
                    supervisor,
                    shell,
                    registry,
                    reboot_command="reboot",
                    boot_grace_seconds=0,
                    recovery_timeout=2,
                    quiesce_timeout=2,
                    snapshots=snapshots,
                    sleep=lambda _seconds: None,
                )
                with CameraOperations(
                    registry,
                    handlers={
                        "restore_snapshot": controls.restore_snapshot
                    },
                ) as operations:
                    submitted = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="restore_snapshot",
                            risk=OperationRisk.PERSISTENT_WRITE,
                            parameters={"snapshot_id": selected.id},
                            initiated_by="admin",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    completed = operations.wait(submitted.id, timeout=2)

                self.assertEqual(completed.state, OperationState.SUCCEEDED)
                self.assertEqual(shell.replacement, CONFIG_XML)
                self.assertEqual(shell.reboots, 1)
                retained = snapshots.list(camera.id)
                pre_restore = [
                    item for item in retained if item.reason == "pre_restore"
                ]
                self.assertEqual(len(pre_restore), 1)
                self.assertEqual(pre_restore[0].content, current)
                self.assertEqual(
                    pre_restore[0].operation_outcome,
                    "succeeded",
                )


class RecordingShell:
    def __init__(self, *, source: bytes = CONFIG_XML) -> None:
        self.replacement = b""
        self.reboots = 0
        self.source = source

    def read_file(self, host: str, file_id: str) -> CameraFile:
        return CameraFile(
            file_id="config_xml",
            path="/mnt/mtd/config.xml",
            content=self.source,
            size=len(self.source),
            sha256=hashlib.sha256(self.source).hexdigest(),
            retrieved_at="2026-07-25T12:00:00+00:00",
        )

    def replace_config(self, host: str, content: bytes) -> None:
        self.replacement = content

    def reboot(self, host: str, command: str) -> None:
        self.reboots += 1


class RecoveringSupervisor:
    def __init__(self) -> None:
        self.quiesced = False
        self.camera_id = ""

    def quiesce_camera(self, camera_id: str, *, reason: str) -> None:
        self.quiesced = True
        self.camera_id = camera_id

    def camera_is_quiesced(self, camera_id: str) -> bool:
        return self.quiesced

    def resume_camera(self, camera_id: str) -> None:
        self.quiesced = False

    def snapshot(self):
        return {
            self.camera_id: CameraStatusSnapshot(
                camera_id=self.camera_id,
                state=CameraPublicState.ONLINE,
                detail="online",
                generation=2,
                worker_pid=10,
                width=1280,
                height=720,
            )
        }


if __name__ == "__main__":
    unittest.main()
