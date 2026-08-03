from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.camera_snapshots import CameraSnapshots


def camera_input() -> CameraCreate:
    return CameraCreate(
        did="TEST-000001-CAMERA",
        display_name="Front door",
        stream_key="front-door",
        lan_ip="192.0.2.10",
        security_code="old-test-code",
        enabled=True,
        video_profile="default",
        enable_audio=False,
        publish_audio=False,
    )


class CameraSnapshotsTests(unittest.TestCase):
    def test_first_config_read_is_the_immutable_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(), validation_ok=True
                )
                snapshots = CameraSnapshots(registry.database_path)

                first = snapshots.capture_baseline(
                    camera.id,
                    b"<config>first</config>",
                    source_operation_id=None,
                )
                repeated = snapshots.capture_baseline(
                    camera.id,
                    b"<config>later</config>",
                    source_operation_id=None,
                )

                self.assertEqual(repeated.id, first.id)
                self.assertEqual(
                    snapshots.get(camera.id, first.id).content,
                    b"<config>first</config>",
                )
                self.assertEqual(snapshots.list(camera.id), [first])

    def test_each_camera_file_has_its_own_factory_baseline_and_diff(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(), validation_ok=True
                )
                snapshots = CameraSnapshots(registry.database_path)
                snapshots.capture_baselines(
                    camera.id,
                    {
                        "config_xml": b"<Quality>2</Quality>\n",
                        "wifi_xml": b"<SSID>factory</SSID>\n",
                    },
                    source_operation_id=None,
                )

                self.assertEqual(
                    snapshots.baseline_file_ids(camera.id),
                    {"config_xml", "wifi_xml"},
                )
                current = snapshots.capture_observed(
                    camera.id,
                    "wifi_xml",
                    b"<SSID>production</SSID>\n",
                    source_operation_id=None,
                )
                baseline = snapshots.baseline(camera.id, "wifi_xml")
                diff = snapshots.diff_versions(
                    camera.id,
                    baseline.id,
                    current.id,
                )

                self.assertTrue(diff[0].startswith("--- "))
                self.assertIn("wifi.xml", diff[0])
                self.assertIn("-<SSID>factory</SSID>", diff)
                self.assertIn("+<SSID>production</SSID>", diff)
                self.assertNotIn("<Quality>", "\n".join(diff))

    def test_live_file_reads_become_deduplicated_comparable_versions(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(), validation_ok=True
                )
                snapshots = CameraSnapshots(registry.database_path)
                baseline = snapshots.capture_baseline(
                    camera.id,
                    b"<SSID>factory</SSID>\n",
                    file_id="wifi_xml",
                    source_operation_id=None,
                )
                first = snapshots.capture_observed(
                    camera.id,
                    "wifi_xml",
                    b"<SSID>factory</SSID>\n",
                    source_operation_id=None,
                )
                repeated = snapshots.capture_observed(
                    camera.id,
                    "wifi_xml",
                    b"<SSID>factory</SSID>\n",
                    source_operation_id=None,
                )
                changed = snapshots.capture_observed(
                    camera.id,
                    "wifi_xml",
                    b"<SSID>production</SSID>\n",
                    source_operation_id=None,
                )

                self.assertEqual(repeated.id, first.id)
                self.assertEqual(
                    {item.id for item in snapshots.versions(
                        camera.id,
                        "wifi_xml",
                    )},
                    {baseline.id, first.id, changed.id},
                )
                diff = snapshots.diff_versions(
                    camera.id,
                    first.id,
                    changed.id,
                )
                self.assertIn("-<SSID>factory</SSID>", diff)
                self.assertIn("+<SSID>production</SSID>", diff)

    def test_snapshot_diff_is_calculated_from_immutable_baseline(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(), validation_ok=True
                )
                snapshots = CameraSnapshots(registry.database_path)
                baseline = snapshots.capture_baseline(
                    camera.id,
                    b"<Width>640</Width>\n<Password>cleartext</Password>\n",
                    source_operation_id=None,
                )
                changed = snapshots.capture_pre_change(
                    camera.id,
                    b"<Width>1280</Width>\n<Password>cleartext</Password>\n",
                    source_operation_id=None,
                )

                diff = snapshots.diff_versions(
                    camera.id, baseline.id, changed.id
                )

                self.assertIn("-<Width>640</Width>", diff)
                self.assertIn("+<Width>1280</Width>", diff)
                self.assertNotIn("+<Password>cleartext</Password>", diff)
                self.assertEqual(
                    snapshots.diff_versions(
                        camera.id, baseline.id, baseline.id
                    ),
                    (),
                )

    def test_retention_keeps_five_recent_and_protects_uncertain_evidence(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(), validation_ok=True
                )
                snapshots = CameraSnapshots(
                    registry.database_path,
                    retained_pre_change=5,
                )
                protected = snapshots.capture_pre_change(
                    camera.id,
                    b"protected",
                    source_operation_id=None,
                )
                snapshots.mark_outcome(
                    camera.id,
                    protected.id,
                    "unknown_outcome",
                )
                for index in range(7):
                    snapshots.capture_pre_change(
                        camera.id,
                        f"version-{index}".encode(),
                        source_operation_id=None,
                    )

                retained = snapshots.list(camera.id)

                self.assertEqual(len(retained), 6)
                self.assertIn(protected.id, {item.id for item in retained})
                ordinary = [
                    item for item in retained if item.id != protected.id
                ]
                self.assertEqual(
                    {item.content for item in ordinary},
                    {f"version-{index}".encode() for index in range(2, 7)},
                )

    def test_retention_never_prunes_selected_restore_source(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with CameraRegistry(
                Path(tmp) / "registry.sqlite3",
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    camera_input(), validation_ok=True
                )
                snapshots = CameraSnapshots(
                    registry.database_path,
                    retained_pre_change=2,
                )
                selected = snapshots.capture_pre_change(
                    camera.id,
                    b"selected",
                    source_operation_id=None,
                )
                snapshots.capture_pre_change(
                    camera.id, b"middle", source_operation_id=None
                )
                snapshots.capture_pre_change(
                    camera.id,
                    b"current",
                    source_operation_id=None,
                    preserve_snapshot_id=selected.id,
                )

                self.assertIn(
                    selected.id,
                    {item.id for item in snapshots.list(camera.id)},
                )


if __name__ == "__main__":
    unittest.main()
