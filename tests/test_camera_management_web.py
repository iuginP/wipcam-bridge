from __future__ import annotations

import asyncio
import base64
import hashlib
import tempfile
import unittest
from pathlib import Path

from httpx import ASGITransport, AsyncClient

from wipcam_bridge.camera_management import (
    CameraCandidate,
    CameraManagement,
    ValidationResult,
)
from wipcam_bridge.camera_files import CameraFiles
from wipcam_bridge.camera_operations import (
    CameraOperations,
    OperationCommand,
    OperationRisk,
)
from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.camera_shell import CameraFile
from wipcam_bridge.camera_shell import CAMERA_FILE_ALLOWLIST
from wipcam_bridge.camera_snapshots import CameraSnapshots
from wipcam_bridge.settings import DeploymentSettings
from wipcam_bridge.web import create_management_app


def basic_settings(
    database_path: Path,
    *,
    experimental_writes: bool = False,
) -> DeploymentSettings:
    return DeploymentSettings.from_env(
        {
            "WIPCAM_DATABASE_PATH": str(database_path),
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "basic",
            "WIPCAM_BASIC_USERNAME": "admin",
            "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
            "WIPCAM_EXPERIMENTAL_CAMERA_WRITES_ENABLED": (
                "true" if experimental_writes else "false"
            ),
        }
    )


def basic_header() -> dict[str, str]:
    value = base64.b64encode(b"admin:fake-admin-password").decode()
    return {"Authorization": f"Basic {value}"}


class StaticSupervisor:
    def __init__(self) -> None:
        self.reconcile_calls = 0

    def snapshot(self):
        return {}

    def reconcile(self) -> None:
        self.reconcile_calls += 1

    def tick(self) -> None:
        pass

    def shutdown(self) -> None:
        pass


class StaticScanner:
    async def discover(self) -> tuple[CameraCandidate, ...]:
        return (
            CameraCandidate(
                did="TEST-000002-CAMERA",
                label="Garage camera",
                lan_ip="192.0.2.11",
            ),
        )


class StaticValidator:
    def __init__(
        self,
        result: ValidationResult | None = None,
    ) -> None:
        self.result = result or ValidationResult(
            ok=True,
            detail="authenticated",
        )

    async def validate(
        self,
        camera: CameraCreate,
        *,
        local_port: int,
    ) -> ValidationResult:
        del camera, local_port
        return self.result

    async def provision(
        self,
        camera: CameraCreate,
        *,
        new_security_code: str,
        local_port: int,
    ) -> ValidationResult:
        del camera, new_security_code, local_port
        return self.result


class StaticFileReader:
    def __init__(self) -> None:
        self.read_counts: dict[str, int] = {}

    def read_file(self, _host: str, file_id: str) -> CameraFile:
        count = self.read_counts.get(file_id, 0)
        self.read_counts[file_id] = count + 1
        if file_id == "config_xml":
            content = b"<root><Password>raw-secret</Password></root>\n"
        elif file_id == "wifi_xml":
            content = (
                b"<wifi><SSID>factory</SSID></wifi>\n"
                if count == 0
                else (
                    b"<wifi><SSID>production</SSID></wifi>\n"
                    if count == 1
                    else b"<wifi><SSID>guest</SSID></wifi>\n"
                )
            )
        else:
            content = f"<{file_id}>factory</{file_id}>\n".encode()
        return CameraFile(
            file_id=file_id,
            path=CAMERA_FILE_ALLOWLIST[file_id],
            content=content,
            size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            retrieved_at="2026-07-25T12:00:00+00:00",
        )


class CameraManagementWebTests(unittest.TestCase):
    def test_experimental_resolution_write_is_gated_and_acknowledged(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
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
                        experimental_features_enabled=True,
                    ),
                    validation_ok=True,
                )
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                with CameraOperations(
                    registry,
                    handlers={
                        "force_resolution": lambda context: context.succeed(
                            "simulated"
                        ),
                        "select_profile": lambda context: context.succeed(
                            "simulated selector"
                        ),
                        "set_persistent_quality": lambda context: context.succeed(
                            "simulated persistent quality"
                        ),
                    },
                ) as operations:
                    disabled_app = create_management_app(
                        basic_settings(database_path),
                        registry,
                        supervisor,
                        camera_management=management,
                        camera_operations=operations,
                        camera_controls=object(),  # type: ignore[arg-type]
                    )
                    enabled_app = create_management_app(
                        basic_settings(
                            database_path,
                            experimental_writes=True,
                        ),
                        registry,
                        supervisor,
                        camera_management=management,
                        camera_operations=operations,
                        camera_controls=object(),  # type: ignore[arg-type]
                    )

                    async def exercise_gate():
                        async with AsyncClient(
                            transport=ASGITransport(app=disabled_app),
                            base_url="http://testserver",
                        ) as client:
                            status_response = await client.get(
                                "/api/status", headers=basic_header()
                            )
                            token = status_response.json()["csrf_token"]
                            hidden = await client.get(
                                f"/cameras/{camera.id}/edit",
                                headers=basic_header(),
                            )
                            rejected_disabled = await client.post(
                                f"/cameras/{camera.id}/profile-mode",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": token,
                                    "profile_mode": "force_substream_config",
                                },
                            )
                            rejected_quality_disabled = await client.post(
                                f"/cameras/{camera.id}/profile-mode",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": token,
                                    "profile_mode": "persistent_quality_4",
                                    "experimental_acknowledgement": "on",
                                    "confirmation": (
                                        f"{camera.display_name} / "
                                        f"{camera.stream_key}"
                                    ),
                                },
                            )
                        async with AsyncClient(
                            transport=ASGITransport(app=enabled_app),
                            base_url="http://testserver",
                        ) as client:
                            status_response = await client.get(
                                "/api/status", headers=basic_header()
                            )
                            token = status_response.json()["csrf_token"]
                            visible = await client.get(
                                f"/cameras/{camera.id}/edit",
                                headers=basic_header(),
                            )
                            rejected_ack = await client.post(
                                f"/cameras/{camera.id}/profile-mode",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": token,
                                    "profile_mode": "force_substream_config",
                                },
                            )
                            rejected_quality_ack = await client.post(
                                f"/cameras/{camera.id}/profile-mode",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": token,
                                    "profile_mode": "persistent_quality_4",
                                },
                            )
                            persistent_quality = await client.post(
                                f"/cameras/{camera.id}/profile-mode",
                                headers=basic_header(),
                                follow_redirects=False,
                                data={
                                    "_csrf_token": token,
                                    "expected_updated_at": camera.updated_at,
                                    "profile_mode": "persistent_quality_4",
                                    "experimental_acknowledgement": "on",
                                    "confirmation": (
                                        f"{camera.display_name} / "
                                        f"{camera.stream_key}"
                                    ),
                                },
                            )
                            persistent_id = persistent_quality.headers[
                                "location"
                            ].rsplit("/", 1)[-1]
                            await asyncio.to_thread(
                                operations.wait,
                                persistent_id,
                                timeout=1,
                            )
                            stock_channel = await client.post(
                                f"/cameras/{camera.id}/profile-mode",
                                headers=basic_header(),
                                follow_redirects=False,
                                data={
                                    "_csrf_token": token,
                                    "expected_updated_at": camera.updated_at,
                                    "profile_mode": "quality_2",
                                },
                            )
                        return (
                            hidden,
                            rejected_disabled,
                            rejected_quality_disabled,
                            visible,
                            rejected_ack,
                            rejected_quality_ack,
                            persistent_quality,
                            stock_channel,
                        )

                    (
                        hidden,
                        rejected_disabled,
                        rejected_quality_disabled,
                        visible,
                        rejected_ack,
                        rejected_quality_ack,
                        persistent_quality,
                        stock_channel,
                    ) = asyncio.run(exercise_gate())

                self.assertIn(
                    "Copy MainStream into SubStream (experimental)",
                    hidden.text,
                )
                self.assertEqual(rejected_disabled.status_code, 422)
                self.assertIn(
                    "Copy MainStream into SubStream (experimental)",
                    visible.text,
                )
                self.assertNotIn('value="persistent_quality_4"', hidden.text)
                for quality in (2, 4, 6, 5):
                    self.assertIn(
                        f'value="persistent_quality_{quality}"',
                        visible.text,
                    )
                self.assertIn(
                    "Enable experimental persistent quality controls",
                    visible.text,
                )
                self.assertIn("Experimental confirmation", visible.text)
                self.assertIn('value="quality_0"', visible.text)
                self.assertIn('value="quality_2"', visible.text)
                self.assertNotIn(
                    f'action="/cameras/{camera.id}/profile"',
                    visible.text,
                )
                self.assertEqual(rejected_quality_disabled.status_code, 404)
                self.assertEqual(rejected_ack.status_code, 422)
                self.assertEqual(rejected_quality_ack.status_code, 422)
                self.assertEqual(persistent_quality.status_code, 303)
                persistent = operations.get(
                    persistent_quality.headers["location"].rsplit("/", 1)[-1]
                )
                self.assertEqual(
                    persistent.operation_type,
                    "set_persistent_quality",
                )
                self.assertEqual(persistent.risk, OperationRisk.PERSISTENT_WRITE)
                self.assertEqual(persistent.parameters, {"quality": 4})
                self.assertEqual(stock_channel.status_code, 303)
                selected = operations.get(
                    stock_channel.headers["location"].rsplit("/", 1)[-1]
                )
                self.assertEqual(
                    selected.parameters,
                    {"profile": "high"},
                )

    def test_allowlisted_camera_file_is_retrieved_viewed_and_downloaded(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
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
                        experimental_features_enabled=True,
                    ),
                    validation_ok=True,
                )
                supervisor = StaticSupervisor()
                snapshots = CameraSnapshots(database_path)
                snapshots.capture_baseline(
                    camera.id,
                    (
                        b"<root><Password>factory-secret</Password>"
                        b"</root>\n"
                    ),
                    source_operation_id=None,
                )
                files = CameraFiles(StaticFileReader(), snapshots=snapshots)
                with CameraOperations(
                    registry,
                    handlers={
                        "inspect_file": files.inspect,
                        "restore_snapshot": lambda context: context.succeed(
                            "simulated restore"
                        ),
                    },
                ) as operations:
                    app = create_management_app(
                        basic_settings(
                            database_path,
                            experimental_writes=True,
                        ),
                        registry,
                        supervisor,
                        camera_operations=operations,
                        camera_files=files,
                        camera_snapshots=snapshots,
                        camera_controls=object(),  # type: ignore[arg-type]
                    )

                    async def submit_file_reads():
                        async with AsyncClient(
                            transport=ASGITransport(app=app),
                            base_url="http://testserver",
                            follow_redirects=False,
                        ) as client:
                            session = await client.get(
                                "/api/status",
                                headers=basic_header(),
                            )
                            csrf_token = session.json()["csrf_token"]
                            rejected = await client.post(
                                f"/cameras/{camera.id}/files",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": csrf_token,
                                    "expected_updated_at": camera.updated_at,
                                    "file_id": "../../etc/passwd",
                                },
                            )
                            submitted = await client.post(
                                f"/cameras/{camera.id}/files",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": csrf_token,
                                    "expected_updated_at": camera.updated_at,
                                    "file_id": "config_xml",
                                },
                            )
                            wifi_submitted = await client.post(
                                f"/cameras/{camera.id}/files",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": csrf_token,
                                    "expected_updated_at": camera.updated_at,
                                    "file_id": "wifi_xml",
                                    "result_view": "factory",
                                },
                            )
                            wifi_changed = await client.post(
                                f"/cameras/{camera.id}/files",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": csrf_token,
                                    "expected_updated_at": camera.updated_at,
                                    "file_id": "wifi_xml",
                                },
                            )
                        return (
                            rejected,
                            submitted,
                            wifi_submitted,
                            wifi_changed,
                        )

                    (
                        rejected,
                        submitted,
                        wifi_submitted,
                        wifi_changed,
                    ) = asyncio.run(
                        submit_file_reads()
                    )
                    changed = snapshots.capture_pre_change(
                        camera.id,
                        (
                            b"<root><Password>changed-secret</Password>"
                            b"</root>\n"
                        ),
                        source_operation_id=None,
                    )
                    snapshot_id = changed.id
                    config_baseline = snapshots.baseline(
                        camera.id,
                        "config_xml",
                    )
                    wifi_versions = snapshots.versions(
                        camera.id,
                        "wifi_xml",
                    )
                    production = next(
                        version
                        for version in wifi_versions
                        if b"production" in version.content
                    )
                    guest = next(
                        version
                        for version in wifi_versions
                        if b"guest" in version.content
                    )

                    async def get_results():
                        async with AsyncClient(
                            transport=ASGITransport(app=app),
                            base_url="http://testserver",
                        ) as client:
                            status_response = await client.get(
                                "/api/status",
                                headers=basic_header(),
                            )
                            view = await client.get(
                                submitted.headers["location"],
                                headers=basic_header(),
                            )
                            download = await client.get(
                                submitted.headers["location"]
                                + "&download=true",
                                headers=basic_header(),
                            )
                            denied = await client.get(
                                submitted.headers["location"]
                            )
                            wifi_diff = await client.get(
                                wifi_submitted.headers["location"],
                                headers=basic_header(),
                            )
                            version_diff = await client.get(
                                f"/cameras/{camera.id}/files/wifi_xml"
                                f"?version={guest.id}"
                                f"&compare_from={production.id}",
                                headers=basic_header(),
                            )
                            camera_page = await client.get(
                                f"/cameras/{camera.id}",
                                headers=basic_header(),
                            )
                            retained = await client.get(
                                f"/cameras/{camera.id}/files/config_xml"
                                f"?version={snapshot_id}"
                                f"&compare_from={config_baseline.id}",
                                headers=basic_header(),
                            )
                            rejected_restore = await client.post(
                                f"/cameras/{camera.id}/files/config_xml/"
                                f"versions/{snapshot_id}/restore",
                                headers=basic_header(),
                                data={
                                    "_csrf_token": status_response.json()[
                                        "csrf_token"
                                    ],
                                },
                            )
                        return (
                            view,
                            download,
                            denied,
                            wifi_diff,
                            version_diff,
                            camera_page,
                            retained,
                            rejected_restore,
                        )

                    (
                        view,
                        download,
                        denied,
                        wifi_diff,
                        version_diff,
                        camera_page,
                        retained,
                        rejected_restore,
                    ) = asyncio.run(get_results())

                self.assertEqual(rejected.status_code, 422)
                self.assertEqual(submitted.status_code, 303)
                self.assertIn(
                    f"/cameras/{camera.id}/files/config_xml?version=",
                    submitted.headers["location"],
                )
                self.assertIn(
                    f"/cameras/{camera.id}/files/wifi_xml?version=",
                    wifi_submitted.headers["location"],
                )
                self.assertIn(
                    "&compare_from=",
                    wifi_submitted.headers["location"],
                )
                self.assertEqual(wifi_changed.status_code, 303)
                self.assertEqual(view.status_code, 200)
                self.assertIn("&lt;root&gt;", view.text)
                self.assertIn("raw-secret", view.text)
                self.assertIn('name="version"', view.text)
                self.assertIn('name="compare_from"', view.text)
                self.assertIn("View version", view.text)
                self.assertIn("Compare versions", view.text)
                self.assertEqual(view.headers["cache-control"], "no-store")
                self.assertEqual(
                    view.headers["x-content-type-options"],
                    "nosniff",
                )
                self.assertEqual(
                    download.content,
                    b"<root><Password>raw-secret</Password></root>\n",
                )
                self.assertIn(
                    'attachment; filename="config.xml"',
                    download.headers["content-disposition"],
                )
                self.assertEqual(denied.status_code, 401)
                self.assertEqual(wifi_diff.status_code, 200)
                self.assertIn("-&lt;wifi&gt;&lt;SSID&gt;factory", wifi_diff.text)
                self.assertIn(
                    "+&lt;wifi&gt;&lt;SSID&gt;production",
                    wifi_diff.text,
                )
                self.assertIn("Changes between versions", wifi_diff.text)
                self.assertIn(
                    "-&lt;wifi&gt;&lt;SSID&gt;production",
                    version_diff.text,
                )
                self.assertIn(
                    "+&lt;wifi&gt;&lt;SSID&gt;guest",
                    version_diff.text,
                )
                self.assertIn(
                    'name="result_view"',
                    camera_page.text,
                )
                self.assertIn(
                    'class="camera-file-identity"',
                    camera_page.text,
                )
                self.assertIn(
                    'class="camera-file-actions"',
                    camera_page.text,
                )
                self.assertIn('value="factory"', camera_page.text)
                self.assertIn("Compare to factory", camera_page.text)
                self.assertNotIn(
                    "Retained camera file snapshots",
                    camera_page.text,
                )
                self.assertEqual(retained.status_code, 200)
                self.assertIn("Changes between versions", retained.text)
                self.assertIn(
                    "-&lt;root&gt;&lt;Password&gt;factory-secret",
                    retained.text,
                )
                self.assertIn(
                    "+&lt;root&gt;&lt;Password&gt;changed-secret",
                    retained.text,
                )
                self.assertIn("&lt;root&gt;", retained.text)
                self.assertEqual(
                    retained.headers["cache-control"],
                    "no-store",
                )
                self.assertIn(
                    "Restore snapshot (experimental)",
                    retained.text,
                )
                self.assertEqual(rejected_restore.status_code, 422)

    def test_authenticated_operation_history_and_detail_are_visible(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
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
                supervisor = StaticSupervisor()
                with CameraOperations(
                    registry,
                    handlers={
                        "inspect_file": lambda context: context.succeed(
                            "config.xml inspected"
                        )
                    },
                ) as operations:
                    submitted = operations.submit(
                        OperationCommand(
                            camera_id=camera.id,
                            operation_type="inspect_file",
                            risk=OperationRisk.READ_ONLY,
                            parameters={"file": "config_xml"},
                            initiated_by="admin",
                            expected_camera_updated_at=camera.updated_at,
                        )
                    )
                    operations.wait(submitted.id, timeout=2)
                    app = create_management_app(
                        basic_settings(database_path),
                        registry,
                        supervisor,
                        camera_operations=operations,
                    )

                    async def get_pages():
                        async with AsyncClient(
                            transport=ASGITransport(app=app),
                            base_url="http://testserver",
                        ) as client:
                            denied = await client.get(
                                f"/operations/{submitted.id}"
                            )
                            camera_page = await client.get(
                                f"/cameras/{camera.id}",
                                headers=basic_header(),
                            )
                            operation_page = await client.get(
                                f"/operations/{submitted.id}",
                                headers=basic_header(),
                            )
                        return denied, camera_page, operation_page

                    denied, camera_page, operation_page = asyncio.run(
                        get_pages()
                    )

                self.assertEqual(denied.status_code, 401)
                self.assertIn("Recent operations", camera_page.text)
                self.assertIn(
                    f'href="/operations/{submitted.id}"',
                    camera_page.text,
                )
                self.assertIn("config.xml inspected", operation_page.text)
                self.assertIn("admin", operation_page.text)

    def test_dashboard_and_details_render_the_complete_camera_lifecycle(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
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
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def get_pages():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        dashboard = await client.get(
                            "/",
                            headers=basic_header(),
                        )
                        details = await client.get(
                            f"/cameras/{camera.id}",
                            headers=basic_header(),
                        )
                        edit = await client.get(
                            f"/cameras/{camera.id}/edit",
                            headers=basic_header(),
                        )
                        status = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                    return dashboard, details, edit, status

                dashboard, details, edit, status = asyncio.run(get_pages())

                self.assertIn(
                    f'action="/cameras/{camera.id}/enabled"',
                    dashboard.text,
                )
                self.assertIn('class="camera-toggle"', dashboard.text)
                self.assertIn('data-auto-submit', dashboard.text)
                self.assertIn(">Details</a>", dashboard.text)
                self.assertIn("data-copy-rtsp", dashboard.text)
                self.assertNotIn("front-door-sub", dashboard.text)
                self.assertIn(
                    'data-status-field="cadence"',
                    dashboard.text,
                )
                self.assertNotIn('data-status-field="detail"', dashboard.text)
                self.assertNotIn(
                    'data-status-field="last_error"',
                    dashboard.text,
                )
                self.assertNotIn('href="/scan"', dashboard.text)
                for action in (
                    "edit",
                    "validate",
                    "enabled",
                    "stream-key",
                ):
                    self.assertIn(
                        f"/cameras/{camera.id}/{action}",
                        details.text,
                    )
                self.assertIn("Camera overview", details.text)
                self.assertNotIn("front-door-sub", details.text)
                self.assertNotIn("Live / detection media", details.text)
                camera_status = status.json()["cameras"][0]
                self.assertIsNone(camera_status["low_rtsp_path_segments"])
                self.assertIsNone(camera_status["low_stream_target_fps"])
                self.assertIn("Advanced configuration", details.text)
                self.assertIn("Diagnostics", details.text)
                self.assertIn(
                    'data-status-field="cadence"',
                    details.text,
                )
                self.assertIn("<details", details.text)
                self.assertNotIn("Channel 2", details.text)
                self.assertIn("Use camera setting", details.text)
                for old_heading in (
                    "<h2>Configuration</h2>",
                    "<h2>Live feed</h2>",
                    "<h2>Connection history</h2>",
                    "<h2>Current counters</h2>",
                ):
                    self.assertNotIn(old_heading, details.text)
                self.assertNotIn(
                    f"/cameras/{camera.id}/delete",
                    details.text,
                )
                self.assertIn(
                    f"/cameras/{camera.id}/delete",
                    edit.text,
                )
                self.assertIn("data-confirm-delete", edit.text)

    def test_settings_page_shows_effective_configuration_without_secrets(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            settings = DeploymentSettings.from_env(
                {
                    "WIPCAM_DATABASE_PATH": str(database_path),
                    "WIPCAM_WEB_BIND_HOST": "127.0.0.1",
                    "WIPCAM_WEB_PORT": "9080",
                    "WIPCAM_LAN_BIND_IP": "192.0.2.2",
                    "WIPCAM_WORKER_PORT_RANGE": "14000-14003",
                    "WIPCAM_RTSP_PORT": "9554",
                    "WIPCAM_AUTH_MODE": "basic",
                    "WIPCAM_BASIC_USERNAME": "operator",
                    "WIPCAM_BASIC_PASSWORD": "must-not-appear",
                    "WIPCAM_RTSP_READ_USERNAME": "viewer",
                    "WIPCAM_RTSP_READ_PASSWORD": "also-secret",
                    "WIPCAM_STREAM_STALL_SECONDS": "12",
                    "WIPCAM_STREAM_RESTART_DELAY": "2.5",
                    "WIPCAM_SESSION_RESET_AFTER_STREAM_RESTARTS": "5",
                    "WIPCAM_LOG_LEVEL": "DEBUG",
                    "WIPCAM_CAMERA_OPERATION_TIMEOUT": "180",
                    "WIPCAM_GATEWAY_TELNET_USER": "camera-root",
                    "WIPCAM_GATEWAY_TELNET_PASSWORD": "telnet-secret",
                    "WIPCAM_CAMERA_FILE_MAX_BYTES": "8192",
                }
            )
            with CameraRegistry(
                database_path,
                worker_ports=settings.worker_ports,
            ) as registry:
                app = create_management_app(
                    settings,
                    registry,
                    StaticSupervisor(),
                )

                async def get_settings():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        return await client.get(
                            "/settings",
                            headers={
                                "Authorization": "Basic "
                                + base64.b64encode(
                                    b"operator:must-not-appear"
                                ).decode()
                            },
                        )

                response = asyncio.run(get_settings())

                self.assertEqual(response.status_code, 200)
                for expected in (
                    "127.0.0.1:9080",
                    "192.0.2.2",
                    "14000–14003",
                    "9554",
                    "Basic",
                    "Enabled",
                    "12 seconds",
                    "2.5 seconds",
                    "5",
                    "camera-root",
                    "Configured",
                    "8192 bytes",
                    "DEBUG",
                    "180 seconds",
                    "640×480 at 10 fps",
                    "-sub",
                ):
                    self.assertIn(expected, response.text)
                self.assertNotIn("must-not-appear", response.text)
                self.assertNotIn("also-secret", response.text)
                self.assertNotIn("telnet-secret", response.text)

    def test_stream_key_change_is_explicit_and_removal_is_confirmed(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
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
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def exercise_actions():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                        follow_redirects=False,
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        csrf_token = session.json()["csrf_token"]
                        changed = await client.post(
                            f"/cameras/{camera.id}/stream-key",
                            headers=basic_header(),
                            data={
                                "_csrf_token": csrf_token,
                                "stream_key": "front-entrance",
                                "expected_updated_at": camera.updated_at,
                            },
                        )
                        current = registry.get_camera(camera.id)
                        rejected = await client.post(
                            f"/cameras/{camera.id}/delete",
                            headers=basic_header(),
                            data={
                                "_csrf_token": csrf_token,
                                "confirmation": "Front door",
                                "expected_updated_at": current.updated_at,
                            },
                        )
                        removed = await client.post(
                            f"/cameras/{camera.id}/delete",
                            headers=basic_header(),
                            data={
                                "_csrf_token": csrf_token,
                                "confirmation": (
                                    "Front door / front-entrance"
                                ),
                                "expected_updated_at": current.updated_at,
                            },
                        )
                    return changed, rejected, removed

                changed, rejected, removed = asyncio.run(exercise_actions())

                self.assertEqual(changed.status_code, 303)
                self.assertEqual(rejected.status_code, 409)
                self.assertEqual(removed.status_code, 303)
                self.assertEqual(removed.headers["location"], "/")
                self.assertEqual(registry.list_cameras(), [])
                self.assertEqual(supervisor.reconcile_calls, 2)

    def test_camera_can_be_validated_enabled_and_disabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                camera = registry.create_camera(
                    CameraCreate(
                        did="TEST-000001-CAMERA",
                        display_name="Front door",
                        stream_key="front-door",
                        lan_ip="192.0.2.10",
                        security_code="fake-test-code",
                        enabled=False,
                        video_profile="default",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=None,
                )
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def exercise_actions():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                        follow_redirects=False,
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        common = {
                            "_csrf_token": session.json()["csrf_token"],
                        }
                        validation = await client.post(
                            f"/cameras/{camera.id}/validate",
                            headers=basic_header(),
                            data=common,
                        )
                        enabled = await client.post(
                            f"/cameras/{camera.id}/enabled",
                            headers=basic_header(),
                            data={
                                **common,
                                "enabled": "true",
                                "expected_updated_at": camera.updated_at,
                            },
                        )
                        enabled_camera = registry.get_camera(camera.id)
                        disabled = await client.post(
                            f"/cameras/{camera.id}/enabled",
                            headers=basic_header(),
                            data={
                                **common,
                                "enabled": "false",
                                "expected_updated_at": (
                                    enabled_camera.updated_at
                                ),
                            },
                        )
                    return validation, enabled, disabled

                validation, enabled, disabled = asyncio.run(
                    exercise_actions()
                )

                self.assertEqual(validation.status_code, 200)
                self.assertIn("Connection test succeeded", validation.text)
                self.assertEqual(enabled.status_code, 303)
                self.assertEqual(disabled.status_code, 303)
                self.assertFalse(registry.get_camera(camera.id).enabled)
                self.assertEqual(
                    registry.get_diagnostics(camera.id)[
                        "last_validation_ok"
                    ],
                    1,
                )
                self.assertEqual(supervisor.reconcile_calls, 2)

    def test_camera_edit_is_optimistic_and_preserves_stream_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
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
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def edit_camera():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                        follow_redirects=False,
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        edit_page = await client.get(
                            f"/cameras/{camera.id}/edit",
                            headers=basic_header(),
                        )
                        payload = {
                            "_csrf_token": session.json()["csrf_token"],
                            "expected_updated_at": camera.updated_at,
                            "did": camera.did,
                            "display_name": "Front entrance",
                            "lan_ip": camera.lan_ip,
                            "security_code": camera.security_code,
                            "video_profile": "high",
                        }
                        saved = await client.post(
                            f"/cameras/{camera.id}/edit",
                            headers=basic_header(),
                            data=payload,
                        )
                        stale = await client.post(
                            f"/cameras/{camera.id}/edit",
                            headers=basic_header(),
                            data=payload,
                        )
                    return edit_page, saved, stale

                edit_page, saved, stale = asyncio.run(edit_camera())

                self.assertEqual(edit_page.status_code, 200)
                self.assertNotIn('name="stream_key"', edit_page.text)
                self.assertEqual(saved.status_code, 303)
                updated = registry.get_camera(camera.id)
                self.assertEqual(updated.display_name, "Front entrance")
                self.assertEqual(updated.stream_key, "front-door")
                self.assertEqual(updated.video_profile, "high")
                self.assertEqual(stale.status_code, 409)
                self.assertEqual(stale.json()["error"]["code"], "conflict")

    def test_discovered_camera_can_be_tested_then_saved_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def add_camera():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                        follow_redirects=False,
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        form = await client.get(
                            (
                                "/cameras/new?did=TEST-000002-CAMERA"
                                "&lan_ip=192.0.2.11"
                                "&display_name=Garage%20camera"
                            ),
                            headers=basic_header(),
                        )
                        tested = await client.post(
                            "/cameras/test",
                            headers=basic_header(),
                            data={
                                "_csrf_token": session.json()["csrf_token"],
                                "did": "TEST-000002-CAMERA",
                                "display_name": "Garage camera",
                                "stream_key": "garage-camera",
                                "lan_ip": "192.0.2.11",
                                "security_code": "fake-test-code",
                                "enabled": "on",
                                "video_profile": "high",
                            },
                        )
                        self.assertEqual(registry.list_cameras(), [])
                        created = await client.post(
                            "/cameras",
                            headers=basic_header(),
                            data={
                                "_csrf_token": session.json()["csrf_token"],
                                "did": "TEST-000002-CAMERA",
                                "display_name": "Garage camera",
                                "stream_key": "garage-camera",
                                "lan_ip": "192.0.2.11",
                                "security_code": "fake-test-code",
                                "enabled": "on",
                                "video_profile": "high",
                            },
                        )
                    return form, tested, created

                form, tested, created = asyncio.run(add_camera())

                self.assertEqual(form.status_code, 200)
                self.assertIn('value="Garage camera"', form.text)
                self.assertIn('value="garage-camera"', form.text)
                self.assertNotIn('name="validate"', form.text)
                self.assertIn('formaction="/cameras/test"', form.text)
                self.assertEqual(tested.status_code, 200)
                self.assertIn("Connection test succeeded", tested.text)
                self.assertEqual(created.status_code, 303)
                camera = registry.list_cameras()[0]
                self.assertTrue(camera.enabled)
                self.assertEqual(camera.video_profile, "high")
                self.assertEqual(
                    created.headers["location"],
                    f"/cameras/{camera.id}",
                )
                self.assertEqual(supervisor.reconcile_calls, 1)

    def test_first_time_setup_sets_verifies_and_saves_new_pin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def onboard():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                        follow_redirects=False,
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        form = await client.get(
                            "/cameras/new",
                            headers=basic_header(),
                        )
                        created = await client.post(
                            "/cameras",
                            headers=basic_header(),
                            data={
                                "_csrf_token": session.json()["csrf_token"],
                                "did": "TEST-000002-CAMERA",
                                "display_name": "Garage camera",
                                "stream_key": "garage-camera",
                                "lan_ip": "192.0.2.11",
                                "security_code": "old-test-code",
                                "new_security_code": "new-test-code",
                                "confirm_security_code": "new-test-code",
                                "enabled": "on",
                                "video_profile": "default",
                            },
                        )
                    return form, created

                form, created = asyncio.run(onboard())

                self.assertIn('name="new_security_code"', form.text)
                self.assertIn('name="confirm_security_code"', form.text)
                self.assertEqual(created.status_code, 303)
                camera = registry.list_cameras()[0]
                self.assertEqual(camera.security_code, "new-test-code")

    def test_first_time_setup_mismatch_stays_on_form_without_saving(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def submit():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        return await client.post(
                            "/cameras",
                            headers=basic_header(),
                            data={
                                "_csrf_token": session.json()["csrf_token"],
                                "did": "TEST-000002-CAMERA",
                                "display_name": "Garage camera",
                                "stream_key": "garage-camera",
                                "lan_ip": "192.0.2.11",
                                "security_code": "old-test-code",
                                "new_security_code": "new-test-code",
                                "confirm_security_code": "999999",
                                "enabled": "on",
                                "video_profile": "default",
                            },
                        )

                response = asyncio.run(submit())

                self.assertEqual(response.status_code, 422)
                self.assertIn("PIN confirmation does not match", response.text)
                self.assertEqual(registry.list_cameras(), [])

    def test_failed_pin_verification_stays_on_form_without_saving(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(
                        ValidationResult(
                            ok=False,
                            detail="fresh connection rejected the new PIN",
                        )
                    ),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def submit():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        return await client.post(
                            "/cameras",
                            headers=basic_header(),
                            data={
                                "_csrf_token": session.json()["csrf_token"],
                                "did": "TEST-000002-CAMERA",
                                "display_name": "Garage camera",
                                "stream_key": "garage-camera",
                                "lan_ip": "192.0.2.11",
                                "security_code": "old-test-code",
                                "new_security_code": "new-test-code",
                                "confirm_security_code": "new-test-code",
                                "enabled": "on",
                                "video_profile": "default",
                            },
                        )

                response = asyncio.run(submit())

                self.assertEqual(response.status_code, 422)
                self.assertIn(
                    "fresh connection rejected the new PIN",
                    response.text,
                )
                self.assertEqual(registry.list_cameras(), [])

    def test_add_page_runs_live_scan_and_renders_transient_candidates(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = StaticSupervisor()
                management = CameraManagement(
                    registry,
                    supervisor,
                    StaticScanner(),
                    StaticValidator(),
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    camera_management=management,
                )

                async def exercise_scan():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                        follow_redirects=False,
                    ) as client:
                        session = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                        rejected = await client.post(
                            "/scan",
                            headers=basic_header(),
                        )
                        accepted = await client.post(
                            "/scan",
                            headers=basic_header(),
                            data={
                                "_csrf_token": session.json()["csrf_token"],
                            },
                        )
                        results = await client.get(
                            "/cameras/new",
                            headers=basic_header(),
                        )
                    return rejected, accepted, results

                rejected, accepted, results = asyncio.run(exercise_scan())

                self.assertEqual(rejected.status_code, 403)
                self.assertEqual(accepted.status_code, 303)
                self.assertEqual(
                    accepted.headers["location"],
                    "/cameras/new",
                )
                self.assertEqual(results.status_code, 200)
                self.assertIn('action="/scan"', results.text)
                self.assertNotIn("Scan now", results.text)
                self.assertIn("Garage camera", results.text)
                self.assertIn("TEST-000002-CAMERA", results.text)
                self.assertIn("192.0.2.11", results.text)


if __name__ == "__main__":
    unittest.main()
