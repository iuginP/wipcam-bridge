from __future__ import annotations

import asyncio
import base64
import tempfile
import unittest
from pathlib import Path

from httpx import ASGITransport, AsyncClient
from starlette.responses import RedirectResponse

from wipcam_bridge.camera_registry import CameraCreate, CameraRegistry
from wipcam_bridge.observability import ReadinessReport
from wipcam_bridge.settings import DeploymentSettings
from wipcam_bridge.still_images import StillImageError
from wipcam_bridge.supervisor import CameraPublicState, CameraStatusSnapshot
from wipcam_bridge.web import create_management_app


def basic_settings(
    database_path: Path,
    **overrides: str,
) -> DeploymentSettings:
    return DeploymentSettings.from_env(
        {
            "WIPCAM_DATABASE_PATH": str(database_path),
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "basic",
            "WIPCAM_BASIC_USERNAME": "admin",
            "WIPCAM_BASIC_PASSWORD": "fake-admin-password",
            **overrides,
        }
    )


def basic_header(
    username: str = "admin",
    password: str = "fake-admin-password",
) -> dict[str, str]:
    value = base64.b64encode(f"{username}:{password}".encode()).decode()
    return {"Authorization": f"Basic {value}"}


def oidc_settings(database_path: Path) -> DeploymentSettings:
    return DeploymentSettings.from_env(
        {
            "WIPCAM_DATABASE_PATH": str(database_path),
            "WIPCAM_LAN_BIND_IP": "192.0.2.2",
            "WIPCAM_AUTH_MODE": "oidc",
            "WIPCAM_OIDC_ISSUER_URL": "https://identity.example",
            "WIPCAM_OIDC_CLIENT_ID": "camera-admin",
            "WIPCAM_OIDC_CLIENT_SECRET": "fake-client-secret",
            "WIPCAM_OIDC_REDIRECT_URI": (
                "https://camera.example/auth/callback"
            ),
            "WIPCAM_SESSION_SIGNING_SECRET": "fake-session-signing-secret",
        }
    )


class StaticSupervisor:
    def __init__(self, snapshots: dict[str, CameraStatusSnapshot]) -> None:
        self.snapshots = snapshots
        self.reconcile_calls = 0
        self.tick_calls = 0
        self.shutdown_calls = 0

    def snapshot(self):
        return dict(self.snapshots)

    def reconcile(self) -> None:
        self.reconcile_calls += 1

    def tick(self) -> None:
        self.tick_calls += 1

    def shutdown(self) -> None:
        self.shutdown_calls += 1


class StaticObservability:
    def readiness(self) -> ReadinessReport:
        return ReadinessReport(
            True,
            {
                "sqlite": "ok",
                "supervisor": "ok",
                "rendezvous": "ok",
                "mediamtx": "ok",
            },
        )

    def prometheus_metrics(self) -> str:
        return "wipcam_camera_state 1\n"

    def offline_warnings(self, threshold_seconds: float):
        del threshold_seconds
        return {}


class StaticStillImages:
    def __init__(self, image: bytes = b"fake-jpeg") -> None:
        self.image = image
        self.stream_keys: list[str] = []

    async def capture(self, stream_key: str) -> bytes:
        self.stream_keys.append(stream_key)
        return self.image


class FailingStillImages:
    async def capture(self, stream_key: str) -> bytes:
        del stream_key
        raise StillImageError("still image capture failed")


class FakeOidcClient:
    def __init__(self) -> None:
        self.redirect_uris: list[str] = []

    async def authorize_redirect(self, request, redirect_uri: str):
        del request
        self.redirect_uris.append(redirect_uri)
        return RedirectResponse("https://identity.example/authorize")

    async def authorize_access_token(self, request):
        del request
        return {
            "id_token": "fake-id-token",
            "userinfo": {
                "sub": "administrator-123",
                "email": "admin@example.test",
            },
        }


class FailingOidcClient(FakeOidcClient):
    async def authorize_access_token(self, request):
        del request
        raise ValueError("invalid state or token")


class ManagementWebTests(unittest.TestCase):
    def test_oidc_mode_fails_closed_without_a_client_adapter(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                with self.assertRaisesRegex(ValueError, "OIDC client"):
                    create_management_app(
                        oidc_settings(database_path),
                        registry,
                        StaticSupervisor({}),
                    )

    def test_oidc_callback_failure_does_not_create_a_session(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                app = create_management_app(
                    oidc_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    oidc_client=FailingOidcClient(),
                )

                async def reject_callback():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="https://camera.example",
                        follow_redirects=False,
                    ) as client:
                        await client.get("/login")
                        callback = await client.get(
                            "/auth/callback?code=bad&state=bad"
                        )
                        protected = await client.get("/api/status")
                    return callback, protected

                callback, protected = asyncio.run(reject_callback())

                self.assertEqual(callback.status_code, 401)
                self.assertEqual(protected.status_code, 401)

    def test_application_lifespan_runs_and_stops_supervision(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                supervisor = StaticSupervisor({})
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                    supervisor_poll_interval=0.001,
                )

                async def run_lifespan():
                    async with app.router.lifespan_context(app):
                        await asyncio.sleep(0.01)

                asyncio.run(run_lifespan())

                self.assertEqual(supervisor.reconcile_calls, 1)
                self.assertGreaterEqual(supervisor.tick_calls, 1)
                self.assertEqual(supervisor.shutdown_calls, 1)

    def test_oidc_logout_requires_csrf_and_clears_local_session(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                app = create_management_app(
                    oidc_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    oidc_client=FakeOidcClient(),
                )

                async def exercise_logout():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="https://camera.example",
                        follow_redirects=False,
                    ) as client:
                        await client.get("/login")
                        await client.get(
                            "/auth/callback?code=fake-code&state=fake-state"
                        )
                        session = await client.get("/api/status")
                        rejected = await client.post("/logout")
                        still_authenticated = await client.get("/")
                        accepted = await client.post(
                            "/logout",
                            headers={
                                "X-CSRF-Token": session.json()["csrf_token"]
                            },
                        )
                        protected = await client.get("/")
                    return (
                        rejected,
                        still_authenticated,
                        accepted,
                        protected,
                    )

                rejected, still_authenticated, accepted, protected = (
                    asyncio.run(exercise_logout())
                )

                self.assertEqual(rejected.status_code, 403)
                self.assertEqual(still_authenticated.status_code, 200)
                self.assertEqual(accepted.status_code, 303)
                self.assertEqual(accepted.headers["location"], "/login")
                self.assertEqual(protected.status_code, 303)

    def test_oidc_login_uses_exact_callback_and_establishes_admin_session(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                oidc = FakeOidcClient()
                app = create_management_app(
                    oidc_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    oidc_client=oidc,
                )

                async def complete_login():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="https://camera.example",
                        follow_redirects=False,
                    ) as client:
                        protected = await client.get("/")
                        login = await client.get("/login?next=/")
                        callback = await client.get(
                            "/auth/callback?code=fake-code&state=fake-state"
                        )
                        dashboard = await client.get("/")
                    return protected, login, callback, dashboard

                protected, login, callback, dashboard = asyncio.run(
                    complete_login()
                )

                self.assertEqual(protected.status_code, 303)
                self.assertEqual(protected.headers["location"], "/login?next=/")
                self.assertEqual(login.status_code, 307)
                self.assertEqual(
                    login.headers["location"],
                    "https://identity.example/authorize",
                )
                self.assertEqual(
                    oidc.redirect_uris,
                    ["https://camera.example/auth/callback"],
                )
                self.assertEqual(callback.status_code, 303)
                self.assertEqual(callback.headers["location"], "/")
                self.assertIn("session=", callback.headers["set-cookie"])
                session_cookie = callback.headers["set-cookie"].lower()
                self.assertIn("httponly", session_cookie)
                self.assertIn("samesite=lax", session_cookie)
                self.assertIn("secure", session_cookie)
                self.assertEqual(dashboard.status_code, 200)

    def test_oidc_login_rejects_a_backslash_external_next_target(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                app = create_management_app(
                    oidc_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    oidc_client=FakeOidcClient(),
                )

                async def complete_login():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="https://camera.example",
                        follow_redirects=False,
                    ) as client:
                        await client.get("/login?next=/%5C%5Cattacker.example")
                        return await client.get(
                            "/auth/callback?code=fake-code&state=fake-state"
                        )

                callback = asyncio.run(complete_login())

                self.assertEqual(callback.status_code, 303)
                self.assertEqual(callback.headers["location"], "/")

    def test_liveness_and_readiness_are_public_but_metrics_are_authenticated(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    observability=StaticObservability(),
                )

                async def get_health():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        health = await client.get("/healthz")
                        ready = await client.get("/readyz")
                        metrics_denied = await client.get("/metrics")
                        metrics = await client.get(
                            "/metrics", headers=basic_header()
                        )
                        private = await client.get("/api/status")
                    return health, ready, metrics_denied, metrics, private

                health, ready, metrics_denied, metrics, private = asyncio.run(
                    get_health()
                )

                self.assertEqual(health.status_code, 200)
                self.assertEqual(health.json(), {"status": "ok"})
                self.assertEqual(ready.status_code, 200)
                self.assertEqual(ready.json()["status"], "ready")
                self.assertEqual(metrics_denied.status_code, 401)
                self.assertEqual(metrics.status_code, 200)
                self.assertIn("wipcam_camera_state", metrics.text)
                self.assertEqual(private.status_code, 401)

    def test_private_status_api_returns_host_independent_rtsp_components(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            settings = basic_settings(
                database_path,
                WIPCAM_RTSP_READ_USERNAME="viewer@example.test",
                WIPCAM_RTSP_READ_PASSWORD="p:a/ss",
            )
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
                        video_profile="high",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                supervisor = StaticSupervisor(
                    {
                        camera.id: CameraStatusSnapshot(
                            camera_id=camera.id,
                            state=CameraPublicState.ONLINE,
                            detail="streaming",
                            generation=1,
                            worker_pid=1234,
                            last_transition_at=98.0,
                            stream_key=camera.stream_key,
                            rtsp_path="/front-door",
                            last_frame_at=100.0,
                            publisher_ready=True,
                            mediamtx_ready=True,
                            video_codec="H264",
                            width=1920,
                            height=1080,
                            source_fps=9.8,
                            source_max_gap_ms=145.0,
                            source_frame_age_ms=42.0,
                        )
                    }
                )
                app = create_management_app(settings, registry, supervisor)

                async def get_status():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://attacker.example",
                    ) as client:
                        denied = await client.get("/api/status")
                        allowed = await client.get(
                            "/api/status",
                            headers=basic_header(),
                        )
                    return denied, allowed

                denied, allowed = asyncio.run(get_status())

                self.assertEqual(denied.status_code, 401)
                self.assertEqual(allowed.status_code, 200)
                payload = allowed.json()
                self.assertNotIn("attacker.example", allowed.text)
                self.assertEqual(
                    payload["rtsp"],
                    {
                        "scheme": "rtsp",
                        "port": 8554,
                        "username": "viewer@example.test",
                        "password": "p:a/ss",
                        "low_suffix": "-sub",
                    },
                )
                self.assertEqual(
                    payload["cameras"][0]["rtsp_path_segments"],
                    ["front-door"],
                )
                self.assertEqual(
                    payload["cameras"][0]["low_rtsp_path_segments"],
                    ["front-door-sub"],
                )
                self.assertEqual(
                    payload["cameras"][0]["still_image_url"],
                    "/api/cameras/front-door/still.jpg",
                )
                self.assertEqual(
                    payload["cameras"][0]["low_stream_target_fps"],
                    10,
                )
                self.assertEqual(
                    payload["cameras"][0]["status"]["state"],
                    "online",
                )
                self.assertEqual(
                    payload["cameras"][0]["status"]["last_transition_at"],
                    98.0,
                )
                self.assertEqual(
                    payload["cameras"][0]["status"]["resolution"],
                    {"width": 1920, "height": 1080},
                )
                self.assertEqual(
                    payload["cameras"][0]["status"]["cadence"],
                    {
                        "source_fps": 9.8,
                        "max_gap_ms": 145.0,
                        "frame_age_ms": 42.0,
                    },
                )

    def test_still_image_url_accepts_reader_and_admin_credentials(self) -> None:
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
                        video_profile="high",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                still_images = StaticStillImages(b"\xff\xd8fake-jpeg\xff\xd9")
                app = create_management_app(
                    basic_settings(
                        database_path,
                        WIPCAM_RTSP_READ_USERNAME="viewer",
                        WIPCAM_RTSP_READ_PASSWORD="fake-viewer-password",
                    ),
                    registry,
                    StaticSupervisor({}),
                    still_images=still_images,
                )

                async def get_images():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        denied = await client.get(
                            "/api/cameras/front-door/still.jpg"
                        )
                        reader = await client.get(
                            "/api/cameras/front-door/still.jpg",
                            headers=basic_header(
                                "viewer",
                                "fake-viewer-password",
                            ),
                        )
                        administrator = await client.get(
                            "/api/cameras/front-door/still.jpg",
                            headers=basic_header(),
                        )
                        wrong_reader = await client.get(
                            "/api/cameras/front-door/still.jpg",
                            headers=basic_header("viewer", "wrong"),
                        )
                        missing = await client.get(
                            "/api/cameras/not-a-camera/still.jpg",
                            headers=basic_header(
                                "viewer",
                                "fake-viewer-password",
                            ),
                        )
                        old_id = await client.get(
                            f"/api/cameras/{camera.id}/still.jpg",
                            headers=basic_header(
                                "viewer",
                                "fake-viewer-password",
                            ),
                        )
                    return (
                        denied,
                        reader,
                        administrator,
                        wrong_reader,
                        missing,
                        old_id,
                    )

                (
                    denied,
                    reader,
                    administrator,
                    wrong_reader,
                    missing,
                    old_id,
                ) = asyncio.run(get_images())

                self.assertEqual(denied.status_code, 401)
                self.assertEqual(
                    denied.headers["www-authenticate"],
                    'Basic realm="WiPcam Media"',
                )
                self.assertEqual(reader.status_code, 200)
                self.assertEqual(administrator.status_code, 200)
                self.assertEqual(wrong_reader.status_code, 401)
                self.assertEqual(reader.headers["content-type"], "image/jpeg")
                self.assertEqual(reader.headers["cache-control"], "no-store")
                self.assertEqual(reader.content, b"\xff\xd8fake-jpeg\xff\xd9")
                self.assertEqual(
                    still_images.stream_keys,
                    ["front-door", "front-door"],
                )
                self.assertEqual(missing.status_code, 404)
                self.assertEqual(old_id.status_code, 404)

    def test_still_image_url_is_public_when_rtsp_reading_is_public(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            with CameraRegistry(
                database_path,
                worker_ports=range(13000, 13004),
            ) as registry:
                registry.create_camera(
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
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    still_images=StaticStillImages(),
                )

                async def get_image():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        return await client.get(
                            "/api/cameras/front-door/still.jpg"
                        )

                response = asyncio.run(get_image())

                self.assertEqual(response.status_code, 200)

    def test_still_image_url_reports_an_unavailable_stream(self) -> None:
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
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    StaticSupervisor({}),
                    still_images=FailingStillImages(),
                )

                async def get_image():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        return await client.get(
                            "/api/cameras/front-door/still.jpg",
                            headers=basic_header(),
                        )

                response = asyncio.run(get_image())

                self.assertEqual(response.status_code, 503)
                self.assertEqual(
                    response.json()["detail"],
                    "still image capture failed",
                )

    def test_authenticated_status_api_exposes_every_public_feed_state(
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
                        enabled=False,
                        video_profile="high",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                supervisor = StaticSupervisor({})
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                )

                async def get_states():
                    observed = []
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        for public_state in CameraPublicState:
                            supervisor.snapshots[camera.id] = (
                                CameraStatusSnapshot(
                                    camera_id=camera.id,
                                    state=public_state,
                                    detail=f"{public_state.value} detail",
                                    generation=1,
                                    worker_pid=None,
                                )
                            )
                            response = await client.get(
                                "/api/status",
                                headers=basic_header(),
                            )
                            observed.append(
                                response.json()["cameras"][0]["status"]["state"]
                            )
                    return observed

                observed = asyncio.run(get_states())

                self.assertEqual(
                    observed,
                    [public_state.value for public_state in CameraPublicState],
                )

    def test_authenticated_camera_details_show_diagnostics_and_counters(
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
                        video_profile="high",
                        enable_audio=True,
                        publish_audio=True,
                    ),
                    validation_ok=True,
                )
                supervisor = StaticSupervisor(
                    {
                        camera.id: CameraStatusSnapshot(
                            camera_id=camera.id,
                            state=CameraPublicState.ONLINE,
                            detail="streaming",
                            generation=2,
                            worker_pid=1234,
                            stream_key=camera.stream_key,
                            rtsp_path="/front-door",
                            last_frame_at=100.0,
                            publisher_ready=True,
                            mediamtx_ready=True,
                            video_codec="H264",
                            width=1920,
                            height=1080,
                            audio_codec="MPEG-4 Audio",
                            counters=(("video_packets", 42),),
                        )
                    }
                )
                app = create_management_app(
                    basic_settings(database_path),
                    registry,
                    supervisor,
                )

                async def get_details():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        detail = await client.get(
                            f"/cameras/{camera.id}",
                            headers=basic_header(),
                        )
                        missing = await client.get(
                            "/cameras/not-a-camera",
                            headers=basic_header(),
                        )
                    return detail, missing

                detail, missing = asyncio.run(get_details())

                self.assertEqual(detail.status_code, 200)
                self.assertIn("TEST-000001-CAMERA", detail.text)
                self.assertIn("MPEG-4 Audio", detail.text)
                self.assertIn("video_packets", detail.text)
                self.assertIn("42", detail.text)
                self.assertIn("succeeded", detail.text)
                self.assertIn('data-rtsp-path="front-door"', detail.text)
                self.assertIn(
                    'data-rtsp-path="front-door-sub"', detail.text
                )
                self.assertIn('class="still-image-url"', detail.text)
                self.assertIn("data-copy-still", detail.text)
                self.assertIn('data-status-field="state"', detail.text)
                self.assertIn('data-status-field="last_frame_at"', detail.text)
                self.assertIn('data-status-field="counters"', detail.text)
                self.assertEqual(missing.status_code, 404)

    def test_basic_auth_protects_dashboard_and_renders_registered_camera(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            database_path = Path(tmp) / "registry.sqlite3"
            settings = basic_settings(database_path)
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
                        video_profile="high",
                        enable_audio=False,
                        publish_audio=False,
                    ),
                    validation_ok=True,
                )
                supervisor = StaticSupervisor(
                    {
                        camera.id: CameraStatusSnapshot(
                            camera_id=camera.id,
                            state=CameraPublicState.ONLINE,
                            detail="streaming",
                            generation=1,
                            worker_pid=1234,
                            stream_key=camera.stream_key,
                            rtsp_path="/front-door",
                            publisher_ready=True,
                            mediamtx_ready=True,
                            video_codec="H264",
                            width=1920,
                            height=1080,
                        )
                    }
                )
                app = create_management_app(settings, registry, supervisor)

                async def exercise_dashboard():
                    async with AsyncClient(
                        transport=ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as client:
                        denied = await client.get("/")
                        allowed = await client.get(
                            "/",
                            headers=basic_header(),
                        )
                    return denied, allowed

                denied, allowed = asyncio.run(exercise_dashboard())

                self.assertEqual(denied.status_code, 401)
                self.assertEqual(
                    denied.headers["www-authenticate"],
                    'Basic realm="WiPcam Management"',
                )
                self.assertEqual(allowed.status_code, 200)
                self.assertIn("Front door", allowed.text)
                self.assertIn("1920×1080", allowed.text)
                self.assertIn("front-door", allowed.text)
                self.assertIn('data-status-field="state"', allowed.text)
                self.assertIn('data-status-field="media"', allowed.text)
                self.assertIn("data-copy-rtsp", allowed.text)
                self.assertIn('class="still-image-url"', allowed.text)
                self.assertIn("data-copy-still", allowed.text)
                self.assertNotIn(
                    'data-status-field="detail"', allowed.text
                )


if __name__ == "__main__":
    unittest.main()
