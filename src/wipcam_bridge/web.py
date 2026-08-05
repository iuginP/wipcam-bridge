from __future__ import annotations

import asyncio
import hashlib
import hmac
import secrets
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any, Mapping, Protocol
from urllib.parse import parse_qs, quote

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware
from starlette.responses import RedirectResponse, Response

from .camera_management import (
    CameraConfiguration,
    CameraManagement,
    ManagementConflict,
    ManagementError,
    ManagementNotFound,
    ManagementProvisioningFailed,
    ManagementUnavailable,
    ValidationResult,
    suggest_stream_key,
)
from .camera_files import CameraFiles
from .camera_controls import CameraControls
from .camera_operations import (
    CameraOperations,
    OperationCommand,
    OperationConflict,
    OperationError,
    OperationNotFound,
    OperationRisk,
    OperationState,
)
from .camera_registry import CameraCreate, CameraRecord, CameraRegistry
from .camera_shell import CAMERA_FILE_ALLOWLIST
from .camera_snapshots import (
    CameraSnapshotNotFound,
    CameraSnapshots,
)
from .settings import BasicAuthSettings, DeploymentSettings, OidcAuthSettings
from .still_images import (
    CachedStillImages,
    FfmpegStillImages,
    StillImageError,
    StillImageSource,
)
from .observability import ProductionObservability
from .supervisor import CameraStatusSnapshot
from .video_quality import MAPPED_PERSISTENT_QUALITIES


class SupervisorRuntime(Protocol):
    def reconcile(self) -> None: ...

    def tick(self) -> None: ...

    def snapshot(self) -> Mapping[str, CameraStatusSnapshot]: ...

    def shutdown(self) -> None: ...


class OidcClient(Protocol):
    async def authorize_redirect(
        self,
        request: Request,
        redirect_uri: str,
    ) -> Response: ...

    async def authorize_access_token(
        self,
        request: Request,
    ) -> Mapping[str, Any]: ...


_PACKAGE_DIR = Path(__file__).resolve().parent
_BASIC_CHALLENGE = {"WWW-Authenticate": 'Basic realm="WiPcam Management"'}
_MEDIA_CHALLENGE = {"WWW-Authenticate": 'Basic realm="WiPcam Media"'}


def _status_payload(
    status_snapshot: CameraStatusSnapshot | None,
) -> dict[str, object] | None:
    if status_snapshot is None:
        return None
    return {
        "state": status_snapshot.state.value,
        "detail": status_snapshot.detail,
        "generation": status_snapshot.generation,
        "worker_pid": status_snapshot.worker_pid,
        "last_transition_at": status_snapshot.last_transition_at,
        "last_error": status_snapshot.last_error,
        "next_retry_at": status_snapshot.next_retry_at,
        "last_frame_at": status_snapshot.last_frame_at,
        "publisher_ready": status_snapshot.publisher_ready,
        "mediamtx_ready": status_snapshot.mediamtx_ready,
        "low_publisher_ready": status_snapshot.low_publisher_ready,
        "low_mediamtx_ready": status_snapshot.low_mediamtx_ready,
        "video_codec": status_snapshot.video_codec,
        "resolution": {
            "width": status_snapshot.width,
            "height": status_snapshot.height,
        },
        "audio_codec": status_snapshot.audio_codec,
        "low_video_codec": status_snapshot.low_video_codec,
        "low_resolution": {
            "width": status_snapshot.low_width,
            "height": status_snapshot.low_height,
        },
        "cadence": {
            "source_fps": status_snapshot.source_fps,
            "max_gap_ms": status_snapshot.source_max_gap_ms,
            "frame_age_ms": status_snapshot.source_frame_age_ms,
        },
        "counters": dict(status_snapshot.counters),
    }


def _camera_payload(
    camera: CameraRecord,
    status_snapshot: CameraStatusSnapshot | None,
    diagnostics: dict[str, object],
    *,
    low_stream_suffix: str | None,
    low_stream_fps: int | None,
) -> dict[str, object]:
    low_stream_available = (
        camera.video_profile == "high"
        and low_stream_suffix is not None
    )
    return {
        "id": camera.id,
        "display_name": camera.display_name,
        "stream_key": camera.stream_key,
        "did": camera.did,
        "lan_ip": camera.lan_ip,
        "enabled": camera.enabled,
        "video_profile": camera.video_profile,
        "audio_requested": camera.enable_audio,
        "audio_published": camera.publish_audio,
        "audio_observed": bool(
            status_snapshot is not None and status_snapshot.audio_codec
        ),
        "still_image_url": f"/api/cameras/{camera.stream_key}/still.jpg",
        "rtsp_path_segments": [camera.stream_key],
        "low_rtsp_path_segments": (
            [f"{camera.stream_key}{low_stream_suffix}"]
            if low_stream_available
            else None
        ),
        "low_stream_target_fps": (
            low_stream_fps if low_stream_available else None
        ),
        "status": _status_payload(status_snapshot),
        "diagnostics": diagnostics,
    }


def create_management_app(
    settings: DeploymentSettings,
    registry: CameraRegistry,
    supervisor: SupervisorRuntime,
    *,
    oidc_client: OidcClient | None = None,
    camera_management: CameraManagement | None = None,
    camera_operations: CameraOperations | None = None,
    camera_files: CameraFiles | None = None,
    camera_controls: CameraControls | None = None,
    camera_snapshots: CameraSnapshots | None = None,
    still_images: StillImageSource | None = None,
    observability: ProductionObservability | None = None,
    supervisor_poll_interval: float = 0.25,
) -> FastAPI:
    if supervisor_poll_interval <= 0:
        raise ValueError("supervisor poll interval must be positive")
    if still_images is None:
        still_images = CachedStillImages(
            FfmpegStillImages(
                rtsp_port=settings.rtsp_port,
                username=settings.rtsp_read_username,
                password=settings.rtsp_read_password,
            ),
            max_age_seconds=settings.still_image_cache_seconds,
        )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        supervisor_task: asyncio.Task[None] | None = None

        async def supervise() -> None:
            while True:
                supervisor.tick()
                await asyncio.sleep(supervisor_poll_interval)

        try:
            supervisor.reconcile()
            supervisor_task = asyncio.create_task(
                supervise(),
                name="wipcam-supervisor",
            )
            yield
        finally:
            if supervisor_task is not None:
                supervisor_task.cancel()
                with suppress(asyncio.CancelledError):
                    await supervisor_task
            try:
                supervisor.shutdown()
            finally:
                try:
                    if camera_operations is not None:
                        camera_operations.close()
                finally:
                    registry.close()

    app = FastAPI(
        title="WiPcam Management",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    if isinstance(settings.auth, OidcAuthSettings):
        if oidc_client is None:
            raise ValueError("OIDC client is required in OIDC authentication mode")
        app.add_middleware(
            SessionMiddleware,
            secret_key=settings.auth.session_signing_secret,
            session_cookie="session",
            same_site="lax",
            https_only=settings.auth.redirect_uri.startswith("https://"),
            max_age=8 * 60 * 60,
        )
    app.mount(
        "/static",
        StaticFiles(directory=_PACKAGE_DIR / "static"),
        name="static",
    )
    templates = Jinja2Templates(directory=_PACKAGE_DIR / "templates")
    templates.env.globals.update(
        low_stream_enabled=settings.low_stream_enabled,
        low_stream_suffix=settings.low_stream.suffix,
        low_stream_fps=settings.low_stream.fps,
    )
    basic = HTTPBasic(auto_error=False)

    def basic_credentials_match(
        credentials: HTTPBasicCredentials | None,
        username: str,
        password: str,
    ) -> bool:
        supplied_username = credentials.username if credentials else ""
        supplied_password = credentials.password if credentials else ""
        username_matches = secrets.compare_digest(
            supplied_username,
            username,
        )
        password_matches = secrets.compare_digest(
            supplied_password,
            password,
        )
        return username_matches and password_matches

    def administrator_identity(
        request: Request,
        credentials: HTTPBasicCredentials | None,
    ) -> str | None:
        auth = settings.auth
        if isinstance(auth, BasicAuthSettings):
            return (
                auth.username
                if basic_credentials_match(
                    credentials,
                    auth.username,
                    auth.password,
                )
                else None
            )
        subject = request.session.get("oidc_subject")
        return subject if isinstance(subject, str) and subject else None

    @app.exception_handler(ManagementNotFound)
    async def management_not_found(
        _request: Request,
        exc: ManagementNotFound,
    ) -> JSONResponse:
        return JSONResponse(
            {"error": {"code": "not_found", "message": str(exc)}},
            status_code=status.HTTP_404_NOT_FOUND,
        )

    @app.exception_handler(ManagementConflict)
    async def management_conflict(
        _request: Request,
        exc: ManagementConflict,
    ) -> JSONResponse:
        return JSONResponse(
            {"error": {"code": "conflict", "message": str(exc)}},
            status_code=status.HTTP_409_CONFLICT,
        )

    @app.exception_handler(ManagementUnavailable)
    async def management_unavailable(
        _request: Request,
        exc: ManagementUnavailable,
    ) -> JSONResponse:
        return JSONResponse(
            {"error": {"code": "unavailable", "message": str(exc)}},
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    @app.exception_handler(ManagementError)
    async def management_invalid(
        _request: Request,
        exc: ManagementError,
    ) -> JSONResponse:
        return JSONResponse(
            {"error": {"code": "invalid_request", "message": str(exc)}},
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        )

    @app.get("/healthz")
    async def process_health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def dependency_readiness() -> JSONResponse:
        if observability is None:
            return JSONResponse(
                {"status": "unavailable", "checks": {}},
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            )
        report = observability.readiness()
        return JSONResponse(
            {
                "status": "ready" if report.ready else "unavailable",
                "checks": report.checks,
            },
            status_code=(
                status.HTTP_200_OK
                if report.ready
                else status.HTTP_503_SERVICE_UNAVAILABLE
            ),
        )

    async def require_administrator(
        request: Request,
        credentials: HTTPBasicCredentials | None = Depends(basic),
    ) -> str:
        identity = administrator_identity(request, credentials)
        if identity is not None:
            return identity
        if isinstance(settings.auth, BasicAuthSettings):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="authentication required",
                headers=_BASIC_CHALLENGE,
            )
        if request.url.path.startswith("/api/"):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="authentication required",
            )
        next_path = request.url.path
        if request.url.query:
            next_path = f"{next_path}?{request.url.query}"
        raise HTTPException(
            status_code=status.HTTP_303_SEE_OTHER,
            headers={
                "Location": f"/login?next={quote(next_path, safe='/?=&')}"
            },
        )

    async def require_media_reader(
        request: Request,
        credentials: HTTPBasicCredentials | None = Depends(basic),
    ) -> str:
        username = settings.rtsp_read_username
        password = settings.rtsp_read_password
        if username is None or password is None:
            return "anonymous"
        if basic_credentials_match(credentials, username, password):
            return username
        identity = administrator_identity(request, credentials)
        if identity is not None:
            return identity
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="media authentication required",
            headers=_MEDIA_CHALLENGE,
        )

    @app.get("/metrics")
    async def prometheus_metrics(
        _administrator: str = Depends(require_administrator),
    ) -> Response:
        if observability is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="metrics are unavailable",
            )
        return Response(
            observability.prometheus_metrics(),
            media_type="text/plain; version=0.0.4",
        )

    def csrf_token_for(request: Request, administrator: str) -> str:
        if isinstance(settings.auth, OidcAuthSettings):
            token = request.session.get("csrf_token")
            if isinstance(token, str) and token:
                return token
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="CSRF session is missing",
            )
        return hmac.new(
            settings.auth.password.encode(),
            f"wipcam-csrf:{administrator}".encode(),
            hashlib.sha256,
        ).hexdigest()

    async def form_values(request: Request) -> dict[str, str]:
        content_type = request.headers.get("content-type", "")
        if not content_type.startswith("application/x-www-form-urlencoded"):
            return {}
        body = await request.body()
        if len(body) > 64 * 1024:
            raise HTTPException(
                status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                detail="form body is too large",
            )
        try:
            parsed = parse_qs(
                body.decode("utf-8"),
                keep_blank_values=True,
                strict_parsing=False,
            )
        except UnicodeDecodeError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="form body must be UTF-8",
            ) from exc
        return {
            name: values[-1]
            for name, values in parsed.items()
            if values
        }

    async def require_csrf(
        request: Request,
        administrator: str = Depends(require_administrator),
        csrf_header: str | None = Header(
            default=None,
            alias="X-CSRF-Token",
        ),
    ) -> str:
        expected = csrf_token_for(request, administrator)
        supplied = csrf_header
        if supplied is None:
            supplied = (await form_values(request)).get("_csrf_token")
        if (
            supplied is None
            or not secrets.compare_digest(supplied, expected)
        ):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="invalid CSRF token",
            )
        return administrator

    @app.get("/login")
    async def oidc_login(
        request: Request,
        next: str = "/",
    ) -> Response:
        if not isinstance(settings.auth, OidcAuthSettings) or oidc_client is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        safe_next = (
            next
            if (
                next.startswith("/")
                and not next.startswith("//")
                and "\\" not in next
            )
            else "/"
        )
        request.session["login_next"] = safe_next
        return await oidc_client.authorize_redirect(
            request,
            settings.auth.redirect_uri,
        )

    @app.get("/auth/callback")
    async def oidc_callback(request: Request) -> Response:
        if not isinstance(settings.auth, OidcAuthSettings) or oidc_client is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        try:
            token = await oidc_client.authorize_access_token(request)
        except Exception as exc:
            request.session.clear()
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="OIDC authentication failed",
            ) from exc
        userinfo = token.get("userinfo")
        subject = (
            userinfo.get("sub")
            if isinstance(userinfo, Mapping)
            else None
        )
        if not isinstance(subject, str) or not subject:
            request.session.clear()
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="OIDC response did not contain a subject",
            )
        next_path = request.session.get("login_next", "/")
        if not isinstance(next_path, str):
            next_path = "/"
        request.session.clear()
        request.session["oidc_subject"] = subject
        request.session["csrf_token"] = secrets.token_urlsafe(32)
        return RedirectResponse(next_path, status_code=status.HTTP_303_SEE_OTHER)

    @app.post("/logout")
    async def logout(
        request: Request,
        _administrator: str = Depends(require_csrf),
    ) -> Response:
        if isinstance(settings.auth, OidcAuthSettings):
            request.session.clear()
            return RedirectResponse(
                "/login",
                status_code=status.HTTP_303_SEE_OTHER,
            )
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    @app.get("/", response_class=HTMLResponse)
    async def dashboard(
        request: Request,
        administrator: str = Depends(require_administrator),
    ) -> HTMLResponse:
        statuses = supervisor.snapshot()
        offline_warnings = (
            observability.offline_warnings(
                settings.offline_warning_seconds
            )
            if observability is not None
            else {}
        )
        cameras = [
            {
                "record": camera,
                "status": statuses.get(camera.id),
                "diagnostics": registry.get_diagnostics(camera.id),
                "offline_warning": offline_warnings.get(camera.id),
            }
            for camera in registry.list_cameras()
        ]
        return templates.TemplateResponse(
            request=request,
            name="dashboard.html",
            context={
                "cameras": cameras,
                "mutations_enabled": camera_management is not None,
                "csrf_token": (
                    csrf_token_for(request, administrator)
                    if camera_management is not None or camera_files is not None
                    else None
                ),
            },
        )

    @app.get("/settings", response_class=HTMLResponse)
    async def settings_page(
        request: Request,
        _administrator: str = Depends(require_administrator),
    ) -> HTMLResponse:
        auth = settings.auth
        if isinstance(auth, BasicAuthSettings):
            management_auth = "Basic"
            management_identity = auth.username
        else:
            management_auth = "OIDC"
            management_identity = f"{auth.client_id} via {auth.issuer_url}"
        rtsp_auth = (
            f"Enabled ({settings.rtsp_read_username})"
            if settings.rtsp_read_username is not None
            else "Disabled"
        )
        worker_range = (
            f"{settings.worker_ports[0]}–{settings.worker_ports[-1]}"
        )
        setting_groups = (
            {
                "title": "Network",
                "items": (
                    {
                        "label": "Web listener",
                        "value": (
                            f"{settings.web_bind_host}:{settings.web_port}"
                        ),
                    },
                    {"label": "LAN bind IP", "value": settings.lan_bind_ip},
                    {"label": "RTSP port", "value": settings.rtsp_port},
                    {
                        "label": "Still image cache",
                        "value": (
                            f"{settings.still_image_cache_seconds:g} seconds"
                        ),
                    },
                    {
                        "label": "Discovery port",
                        "value": settings.discovery_port,
                    },
                    {
                        "label": "Rendezvous port",
                        "value": settings.rendezvous_port,
                    },
                    {"label": "Worker ports", "value": worker_range},
                ),
            },
            {
                "title": "Authentication",
                "items": (
                    {"label": "Management mode", "value": management_auth},
                    {
                        "label": "Management identity",
                        "value": management_identity,
                    },
                    {"label": "RTSP authentication", "value": rtsp_auth},
                    {
                        "label": "Camera Telnet user",
                        "value": settings.telnet_username,
                    },
                    {
                        "label": "Camera Telnet password",
                        "value": (
                            "Configured"
                            if settings.telnet_password is not None
                            else "Not configured"
                        ),
                    },
                    {
                        "label": "Camera file limit",
                        "value": (
                            f"{settings.camera_file_max_bytes} bytes"
                        ),
                    },
                    {
                        "label": "Camera reboot command",
                        "value": settings.telnet_reboot_command,
                    },
                ),
            },
            {
                "title": "Recovery",
                "items": (
                    {
                        "label": "Stream stall timeout",
                        "value": f"{settings.stream_stall_seconds:g} seconds",
                    },
                    {
                        "label": "Restart delay",
                        "value": f"{settings.stream_restart_delay:g} seconds",
                    },
                    {
                        "label": "Session reset after retries",
                        "value": (
                            settings.session_reset_after_stream_restarts
                        ),
                    },
                    {
                        "label": "Reboot boot grace",
                        "value": f"{settings.camera_reboot_grace_seconds:g} seconds",
                    },
                    {
                        "label": "Reboot recovery timeout",
                        "value": f"{settings.camera_reboot_recovery_timeout:g} seconds",
                    },
                    {
                        "label": "Worker quiesce timeout",
                        "value": f"{settings.camera_quiesce_timeout:g} seconds",
                    },
                    {
                        "label": "Camera operation timeout",
                        "value": (
                            f"{settings.camera_operation_timeout:g} seconds"
                        ),
                    },
                    {
                        "label": "Offline warning threshold",
                        "value": f"{settings.offline_warning_seconds:g} seconds",
                    },
                    {
                        "label": "Supervisor stale threshold",
                        "value": f"{settings.supervisor_stale_seconds:g} seconds",
                    },
                ),
            },
            {
                "title": "Storage and publishing",
                "items": (
                    {
                        "label": "Database",
                        "value": str(settings.database_path),
                    },
                    {
                        "label": "Log level",
                        "value": settings.log_level,
                    },
                    {
                        "label": "MediaMTX API",
                        "value": settings.mediamtx_api_url,
                    },
                    {
                        "label": "Low stream",
                        "value": (
                            "Enabled for High Quality"
                            if settings.low_stream_enabled
                            else "Disabled"
                        ),
                    },
                    {
                        "label": "Low stream output",
                        "value": (
                            f"{settings.low_stream.width}×"
                            f"{settings.low_stream.height} at "
                            f"{settings.low_stream.fps} fps · "
                            f"{settings.low_stream.bitrate} · "
                            f"{settings.low_stream.preset}"
                        ),
                    },
                    {
                        "label": "Low stream suffix",
                        "value": settings.low_stream.suffix,
                    },
                ),
            },
        )
        return templates.TemplateResponse(
            request=request,
            name="settings.html",
            context={"setting_groups": setting_groups},
        )

    @app.get("/scan")
    async def scan_page(
        _administrator: str = Depends(require_administrator),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        return RedirectResponse(
            "/cameras/new",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/scan")
    async def start_scan(
        _administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        await camera_management.scan()
        return RedirectResponse(
            "/cameras/new",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    def new_camera_context(
        request: Request,
        administrator: str,
        values: Mapping[str, str] | None = None,
        *,
        validation_result: ValidationResult | None = None,
        result_label: str = "Connection test",
    ) -> dict[str, object]:
        submitted = dict(values or {})
        display_name = submitted.get(
            "display_name",
            request.query_params.get("display_name", ""),
        )
        return {
            "camera": None,
            "did": submitted.get(
                "did",
                request.query_params.get("did", ""),
            ),
            "display_name": display_name,
            "stream_key": submitted.get(
                "stream_key",
                suggest_stream_key(display_name),
            ),
            "lan_ip": submitted.get(
                "lan_ip",
                request.query_params.get("lan_ip", ""),
            ),
            "security_code": submitted.get("security_code", ""),
            "new_security_code": submitted.get("new_security_code", ""),
            "confirm_security_code": submitted.get(
                "confirm_security_code",
                "",
            ),
            "video_profile": submitted.get("video_profile", "default"),
            "enable_audio": submitted.get("enable_audio") == "on",
            "publish_audio": submitted.get("publish_audio") == "on",
            "enabled": (
                submitted.get("enabled") == "on"
                if values is not None
                else True
            ),
            "scan": (
                camera_management.scan_snapshot()
                if camera_management is not None
                else None
            ),
            "validation_result": validation_result,
            "result_label": result_label,
            "csrf_token": csrf_token_for(request, administrator),
        }

    def recent_operations(camera_id: str) -> list[object]:
        if camera_operations is None:
            return []
        return camera_operations.list_for_camera(camera_id, limit=10)

    @app.get("/cameras/new", response_class=HTMLResponse)
    async def new_camera_page(
        request: Request,
        administrator: str = Depends(require_administrator),
    ) -> HTMLResponse:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        return templates.TemplateResponse(
            request=request,
            name="camera_form.html",
            context=new_camera_context(request, administrator),
        )

    def camera_from_form(values: Mapping[str, str]) -> CameraCreate:
        return CameraCreate(
            did=values.get("did", ""),
            display_name=values.get("display_name", ""),
            stream_key=values.get("stream_key", ""),
            lan_ip=values.get("lan_ip", ""),
            security_code=values.get("security_code", ""),
            enabled=values.get("enabled") == "on",
            video_profile=values.get("video_profile", "default"),
            enable_audio=values.get("enable_audio") == "on",
            publish_audio=values.get("publish_audio") == "on",
            experimental_features_enabled=False,
        )

    @app.post("/cameras/test", response_class=HTMLResponse)
    async def test_new_camera(
        request: Request,
        administrator: str = Depends(require_csrf),
    ) -> HTMLResponse:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        validation_result = await camera_management.test_camera(
            camera_from_form(values)
        )
        return templates.TemplateResponse(
            request=request,
            name="camera_form.html",
            context=new_camera_context(
                request,
                administrator,
                values,
                validation_result=validation_result,
            ),
        )

    @app.post("/cameras")
    async def create_camera(
        request: Request,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        current_security_code = values.get("security_code", "")
        new_security_code = values.get("new_security_code", "")
        confirmation = values.get("confirm_security_code", "")

        def setup_error(detail: str) -> HTMLResponse:
            return templates.TemplateResponse(
                request=request,
                name="camera_form.html",
                context=new_camera_context(
                    request,
                    administrator,
                    values,
                    validation_result=ValidationResult(
                        ok=False,
                        detail=detail,
                    ),
                    result_label="Camera setup",
                ),
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            )

        if current_security_code == "123456" and not new_security_code:
            return setup_error(
                "A new PIN is required while the factory PIN is active."
            )
        if new_security_code and new_security_code == current_security_code:
            return setup_error(
                "The new PIN must be different from the current PIN."
            )
        if new_security_code and confirmation != new_security_code:
            return setup_error(
                "PIN confirmation does not match the new PIN."
            )
        try:
            result = await camera_management.add_camera(
                camera_from_form(values),
                new_security_code=new_security_code or None,
            )
        except ManagementProvisioningFailed as exc:
            return setup_error(str(exc))
        return RedirectResponse(
            f"/cameras/{result.camera.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.get("/cameras/{camera_id}/edit", response_class=HTMLResponse)
    async def edit_camera_page(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_administrator),
    ) -> HTMLResponse:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        try:
            camera = registry.get_camera(camera_id)
        except KeyError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="camera not found",
            ) from exc
        return templates.TemplateResponse(
            request=request,
            name="camera_form.html",
            context={
                "camera": camera,
                "validation_result": None,
                "csrf_token": csrf_token_for(request, administrator),
                "camera_controls_enabled": camera_controls is not None,
                "experimental_camera_writes_enabled": camera.experimental_features_enabled,
                "persistent_quality_writes_enabled": (
                    settings.experimental_camera_writes_enabled
                    and camera.experimental_features_enabled
                ),
                "persistent_quality_configs": MAPPED_PERSISTENT_QUALITIES,
            },
        )

    @app.post("/cameras/{camera_id}/edit")
    async def edit_camera(
        request: Request,
        camera_id: str,
        _administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        updated = camera_management.edit_camera(
            camera_id,
            CameraConfiguration(
                did=values.get("did", ""),
                display_name=values.get("display_name", ""),
                lan_ip=values.get("lan_ip", ""),
                security_code=values.get("security_code", ""),
                video_profile=values.get("video_profile", "default"),
                enable_audio=values.get("enable_audio") == "on",
                publish_audio=values.get("publish_audio") == "on",
                experimental_features_enabled=(
                    values.get("experimental_features_enabled") == "on"
                ),
            ),
            expected_updated_at=values.get("expected_updated_at", ""),
        )
        return RedirectResponse(
            f"/cameras/{updated.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post(
        "/cameras/{camera_id}/validate",
        response_class=HTMLResponse,
    )
    async def validate_camera(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_csrf),
    ) -> HTMLResponse:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        validation_result = await camera_management.validate_camera(camera_id)
        camera = registry.get_camera(camera_id)
        return templates.TemplateResponse(
            request=request,
            name="camera_details.html",
            context={
                "camera": camera,
                "feed": supervisor.snapshot().get(camera_id),
                "diagnostics": registry.get_diagnostics(camera_id),
                "mutations_enabled": True,
                "camera_controls_enabled": camera_controls is not None,
                "experimental_camera_writes_enabled": camera.experimental_features_enabled,
                "validation_result": validation_result,
                "operations": recent_operations(camera_id),
                "camera_file_allowlist": (
                    CAMERA_FILE_ALLOWLIST
                    if camera.experimental_features_enabled and camera_files is not None
                    else {}
                ),
                "csrf_token": csrf_token_for(request, administrator),
            },
        )

    @app.post("/cameras/{camera_id}/enabled")
    async def set_camera_enabled(
        request: Request,
        camera_id: str,
        _administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        enabled_value = values.get("enabled")
        if enabled_value not in {"true", "false"}:
            raise ManagementError("enabled must be true or false")
        updated = camera_management.set_enabled(
            camera_id,
            enabled_value == "true",
            expected_updated_at=values.get("expected_updated_at", ""),
        )
        return RedirectResponse(
            "/" if values.get("return_to") == "/" else f"/cameras/{updated.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/files")
    async def inspect_camera_file(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_operations is None or camera_files is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        file_id = values.get("file_id", "")
        if file_id not in CAMERA_FILE_ALLOWLIST:
            raise ManagementError("camera file is not allowlisted")
        result_view = values.get("result_view", "raw")
        if result_view not in {"raw", "factory"}:
            raise ManagementError("camera file view is invalid")
        try:
            camera = registry.get_camera(camera_id)
            if not camera.experimental_features_enabled:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            operation = camera_operations.submit(
                OperationCommand(
                    camera_id=camera.id,
                    operation_type="inspect_file",
                    risk=OperationRisk.READ_ONLY,
                    parameters={
                        "file_id": file_id,
                        "result_view": result_view,
                    },
                    initiated_by=administrator,
                    expected_camera_updated_at=values.get(
                        "expected_updated_at",
                        "",
                    ),
                )
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except OperationError as exc:
            raise ManagementError(str(exc)) from exc
        try:
            completed = await asyncio.to_thread(
                camera_operations.wait,
                operation.id,
                timeout=5,
            )
        except TimeoutError:
            return RedirectResponse(
                f"/operations/{operation.id}",
                status_code=status.HTTP_303_SEE_OTHER,
            )
        if completed.state is OperationState.SUCCEEDED:
            version_id = completed.result.get("version_id")
            if not isinstance(version_id, str):
                raise ManagementError("camera file version was not retained")
            target = (
                f"/cameras/{camera.id}/files/{quote(file_id)}"
                f"?version={quote(version_id)}"
            )
            if result_view == "factory":
                if camera_snapshots is None:
                    raise ManagementError("factory baseline is unavailable")
                baseline = camera_snapshots.baseline(camera.id, file_id)
                target += f"&compare_from={quote(baseline.id)}"
            return RedirectResponse(
                target,
                status_code=status.HTTP_303_SEE_OTHER,
            )
        return RedirectResponse(
            f"/operations/{operation.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/stream-key")
    async def change_camera_stream_key(
        request: Request,
        camera_id: str,
        _administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        updated = camera_management.change_stream_key(
            camera_id,
            values.get("stream_key", ""),
            expected_updated_at=values.get("expected_updated_at", ""),
        )
        return RedirectResponse(
            f"/cameras/{updated.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/reboot")
    async def reboot_camera(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_operations is None or camera_controls is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        try:
            camera = registry.get_camera(camera_id)
            if not camera.experimental_features_enabled:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            if not camera.enabled:
                raise ManagementConflict("enable the camera before rebooting it")
            expected_confirmation = (
                f"{camera.display_name} / {camera.stream_key}"
            )
            if values.get("confirmation") != expected_confirmation:
                raise ManagementError("camera reboot confirmation did not match")
            operation = camera_operations.submit(
                OperationCommand(
                    camera_id=camera.id,
                    operation_type="reboot",
                    risk=OperationRisk.DISRUPTIVE,
                    parameters={},
                    initiated_by=administrator,
                    expected_camera_updated_at=values.get(
                        "expected_updated_at", ""
                    ),
                )
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except OperationError as exc:
            raise ManagementError(str(exc)) from exc
        return RedirectResponse(
            f"/operations/{operation.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/profile")
    async def select_camera_profile(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_operations is None or camera_controls is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        profile = values.get("profile", "")
        if profile not in {"default", "high"}:
            raise ManagementError("invalid live-view profile")
        try:
            camera = registry.get_camera(camera_id)
            if not camera.enabled:
                raise ManagementConflict(
                    "enable the camera before changing its live-view profile"
                )
            operation = camera_operations.submit(
                OperationCommand(
                    camera_id=camera.id,
                    operation_type="select_profile",
                    risk=OperationRisk.DISRUPTIVE,
                    parameters={"profile": profile},
                    initiated_by=administrator,
                    expected_camera_updated_at=values.get(
                        "expected_updated_at", ""
                    ),
                )
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except OperationError as exc:
            raise ManagementError(str(exc)) from exc
        return RedirectResponse(
            f"/operations/{operation.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/profile-mode")
    async def select_camera_profile_mode(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_operations is None or camera_controls is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        mode = values.get("profile_mode", "")
        stock_profiles = {
            "quality_0": "default",
            "quality_2": "high",
        }
        persistent_qualities = {
            f"persistent_quality_{quality.value}": quality.value
            for quality in MAPPED_PERSISTENT_QUALITIES
        }
        if mode not in {
            *stock_profiles,
            *persistent_qualities,
            "force_substream_config",
        }:
            raise ManagementError("invalid camera profile mode")
        persistent_quality = mode in persistent_qualities
        experimental = (
            mode == "force_substream_config" or persistent_quality
        )
        if experimental:
            try:
                experimental_camera = registry.get_camera(camera_id)
            except KeyError as exc:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND) from exc
            if not experimental_camera.experimental_features_enabled:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            if (
                persistent_quality
                and not settings.experimental_camera_writes_enabled
            ):
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            if values.get("experimental_acknowledgement") != "on":
                raise ManagementError(
                    "experimental camera recovery acknowledgement is required"
                )
        try:
            camera = registry.get_camera(camera_id)
            if experimental and not camera.experimental_features_enabled:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            if not camera.enabled:
                raise ManagementConflict(
                    "enable the camera before changing its profile"
                )
            if experimental:
                expected_confirmation = (
                    f"{camera.display_name} / {camera.stream_key}"
                )
                if values.get("confirmation") != expected_confirmation:
                    raise ManagementError(
                        "experimental profile confirmation did not match"
                    )
                operation_type = (
                    "set_persistent_quality"
                    if persistent_quality
                    else "force_resolution"
                )
                risk = OperationRisk.PERSISTENT_WRITE
                parameters = (
                    {"quality": persistent_qualities[mode]}
                    if persistent_quality
                    else {"mode": mode}
                )
            else:
                operation_type = "select_profile"
                risk = OperationRisk.DISRUPTIVE
                parameters = {"profile": stock_profiles[mode]}
            operation = camera_operations.submit(
                OperationCommand(
                    camera_id=camera.id,
                    operation_type=operation_type,
                    risk=risk,
                    parameters=parameters,
                    initiated_by=administrator,
                    expected_camera_updated_at=values.get(
                        "expected_updated_at", ""
                    ),
                )
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except OperationError as exc:
            raise ManagementError(str(exc)) from exc
        return RedirectResponse(
            f"/operations/{operation.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/force-resolution")
    async def force_camera_resolution(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if (
            camera_operations is None
            or camera_controls is None
        ):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        if values.get("experimental_acknowledgement") != "on":
            raise ManagementError(
                "experimental camera recovery acknowledgement is required"
            )
        try:
            camera = registry.get_camera(camera_id)
            if not camera.experimental_features_enabled:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            if not camera.enabled:
                raise ManagementConflict(
                    "enable the camera before forcing its resolution"
                )
            expected_confirmation = (
                f"{camera.display_name} / {camera.stream_key}"
            )
            if values.get("confirmation") != expected_confirmation:
                raise ManagementError(
                    "forced resolution confirmation did not match"
                )
            operation = camera_operations.submit(
                OperationCommand(
                    camera_id=camera.id,
                    operation_type="force_resolution",
                    risk=OperationRisk.PERSISTENT_WRITE,
                    parameters={"mode": "force_substream_config"},
                    initiated_by=administrator,
                    expected_camera_updated_at=values.get(
                        "expected_updated_at", ""
                    ),
                )
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except OperationError as exc:
            raise ManagementError(str(exc)) from exc
        return RedirectResponse(
            f"/operations/{operation.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.post("/cameras/{camera_id}/delete")
    async def delete_camera(
        request: Request,
        camera_id: str,
        _administrator: str = Depends(require_csrf),
    ) -> Response:
        if camera_management is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        camera_management.remove_camera(
            camera_id,
            confirmation=values.get("confirmation", ""),
            expected_updated_at=values.get("expected_updated_at", ""),
        )
        return RedirectResponse(
            "/",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.get("/cameras/{camera_id}", response_class=HTMLResponse)
    async def camera_details(
        request: Request,
        camera_id: str,
        administrator: str = Depends(require_administrator),
    ) -> HTMLResponse:
        try:
            camera = registry.get_camera(camera_id)
            diagnostics = registry.get_diagnostics(camera_id)
        except KeyError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="camera not found",
            ) from exc
        return templates.TemplateResponse(
            request=request,
            name="camera_details.html",
            context={
                "camera": camera,
                "feed": supervisor.snapshot().get(camera_id),
                "diagnostics": diagnostics,
                "validation_result": None,
                "mutations_enabled": camera_management is not None,
                "camera_controls_enabled": camera_controls is not None,
                "experimental_camera_writes_enabled": camera.experimental_features_enabled,
                "operations": recent_operations(camera_id),
                "camera_file_allowlist": (
                    CAMERA_FILE_ALLOWLIST
                    if camera.experimental_features_enabled and camera_files is not None
                    else {}
                ),
                "csrf_token": (
                    csrf_token_for(request, administrator)
                    if (
                        camera_management is not None
                        or camera_controls is not None
                        or camera_files is not None
                    )
                    else None
                ),
            },
        )

    @app.post(
        "/cameras/{camera_id}/files/config_xml/versions/{snapshot_id}/restore",
    )
    async def restore_camera_snapshot(
        request: Request,
        camera_id: str,
        snapshot_id: str,
        administrator: str = Depends(require_csrf),
    ) -> Response:
        if (
            camera_snapshots is None
            or camera_operations is None
            or camera_controls is None
        ):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        values = await form_values(request)
        if values.get("experimental_acknowledgement") != "on":
            raise ManagementError(
                "experimental camera recovery acknowledgement is required"
            )
        try:
            camera = registry.get_camera(camera_id)
            if not camera.experimental_features_enabled:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
            snapshot = camera_snapshots.get(camera_id, snapshot_id)
            if snapshot.file_id != "config_xml":
                raise ManagementError(
                    "only config.xml snapshots can be restored"
                )
            if not camera.enabled:
                raise ManagementConflict(
                    "enable the camera before restoring its configuration"
                )
            expected_confirmation = (
                f"{camera.display_name} / {camera.stream_key}"
            )
            if values.get("confirmation") != expected_confirmation:
                raise ManagementError(
                    "snapshot restore confirmation did not match"
                )
            operation = camera_operations.submit(
                OperationCommand(
                    camera_id=camera.id,
                    operation_type="restore_snapshot",
                    risk=OperationRisk.PERSISTENT_WRITE,
                    parameters={"snapshot_id": snapshot_id},
                    initiated_by=administrator,
                    expected_camera_updated_at=values.get(
                        "expected_updated_at", ""
                    ),
                )
            )
        except (KeyError, CameraSnapshotNotFound) as exc:
            raise ManagementNotFound("camera snapshot not found") from exc
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except OperationError as exc:
            raise ManagementError(str(exc)) from exc
        return RedirectResponse(
            f"/operations/{operation.id}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    @app.get("/operations/{operation_id}", response_class=HTMLResponse)
    async def operation_details(
        request: Request,
        operation_id: str,
        _administrator: str = Depends(require_administrator),
    ) -> HTMLResponse:
        if camera_operations is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        try:
            operation = camera_operations.get(operation_id)
            camera = registry.get_camera(operation.camera_id)
        except (OperationNotFound, KeyError) as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="camera operation not found",
            ) from exc
        file_result = None
        if (
            camera_snapshots is not None
            and operation.operation_type == "inspect_file"
            and operation.state is OperationState.SUCCEEDED
        ):
            try:
                version_id = operation.result.get("version_id")
                if isinstance(version_id, str):
                    camera_snapshots.get(operation.camera_id, version_id)
                    file_id = operation.result.get("file_id")
                    if (
                        isinstance(file_id, str)
                        and file_id in CAMERA_FILE_ALLOWLIST
                    ):
                        base_url = (
                            f"/cameras/{camera.id}/files/{quote(file_id)}"
                            f"?version={quote(version_id)}"
                        )
                        baseline = camera_snapshots.baseline(
                            camera.id, file_id
                        )
                        file_result = {
                            "view_url": base_url,
                            "factory_url": (
                                f"{base_url}&compare_from="
                                f"{quote(baseline.id)}"
                            ),
                            "download_url": f"{base_url}&download=true",
                        }
            except CameraSnapshotNotFound:
                pass
        return templates.TemplateResponse(
            request=request,
            name="operation_details.html",
            context={
                "operation": operation,
                "camera": camera,
                "file_result": file_result,
            },
        )

    @app.get(
        "/cameras/{camera_id}/files/{file_id}",
        response_class=HTMLResponse,
    )
    async def camera_file_versions(
        request: Request,
        camera_id: str,
        file_id: str,
        version: str | None = None,
        compare_from: str | None = None,
        download: bool = False,
        administrator: str = Depends(require_administrator),
    ) -> Response:
        if camera_snapshots is None or file_id not in CAMERA_FILE_ALLOWLIST:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
        try:
            camera = registry.get_camera(camera_id)
            versions = camera_snapshots.versions(camera_id, file_id)
            if not versions:
                raise CameraSnapshotNotFound("camera file has no versions")
            selected = (
                camera_snapshots.get(camera_id, version)
                if version is not None
                else versions[0]
            )
            if selected.file_id != file_id:
                raise CameraSnapshotNotFound("camera file version mismatch")
            comparison = (
                camera_snapshots.get(camera_id, compare_from)
                if compare_from is not None
                else None
            )
            if comparison is not None and comparison.file_id != file_id:
                raise CameraSnapshotNotFound("camera file version mismatch")
        except (KeyError, CameraSnapshotNotFound) as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="camera file version not found",
            ) from exc
        headers = {
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        }
        if download:
            filename = Path(CAMERA_FILE_ALLOWLIST[file_id]).name
            headers["Content-Disposition"] = (
                f'attachment; filename="{filename}"'
            )
            return Response(
                selected.content,
                media_type="application/octet-stream",
                headers=headers,
            )
        version_diff = (
            camera_snapshots.diff_versions(
                camera_id,
                comparison.id,
                selected.id,
            )
            if comparison is not None
            else ()
        )
        return templates.TemplateResponse(
            request=request,
            name="camera_file.html",
            context={
                "camera": camera,
                "file_id": file_id,
                "path": CAMERA_FILE_ALLOWLIST[file_id],
                "versions": versions,
                "selected": selected,
                "comparison": comparison,
                "content": selected.content.decode(
                    "utf-8",
                    errors="replace",
                ),
                "version_diff": version_diff,
                "restore_enabled": (
                    file_id == "config_xml"
                    and camera.experimental_features_enabled
                    and camera_controls is not None
                    and camera_operations is not None
                    and camera.enabled
                ),
                "csrf_token": csrf_token_for(request, administrator),
            },
            headers=headers,
        )

    @app.get("/api/status")
    async def private_status(
        request: Request,
        administrator: str = Depends(require_administrator),
    ) -> dict[str, object]:
        statuses = supervisor.snapshot()
        return {
            "csrf_token": csrf_token_for(request, administrator),
            "rtsp": {
                "scheme": "rtsp",
                "port": settings.rtsp_port,
                "username": settings.rtsp_read_username,
                "password": settings.rtsp_read_password,
                "low_suffix": (
                    settings.low_stream.suffix
                    if settings.low_stream_enabled
                    else None
                ),
            },
            "cameras": [
                _camera_payload(
                    camera,
                    statuses.get(camera.id),
                    registry.get_diagnostics(camera.id),
                    low_stream_suffix=(
                        settings.low_stream.suffix
                        if settings.low_stream_enabled
                        else None
                    ),
                    low_stream_fps=(
                        settings.low_stream.fps
                        if settings.low_stream_enabled
                        else None
                    ),
                )
                for camera in registry.list_cameras()
            ],
        }

    @app.get("/api/cameras/{stream_key}/still.jpg")
    async def camera_still_image(
        stream_key: str,
        _reader: str = Depends(require_media_reader),
    ) -> Response:
        try:
            camera = registry.get_camera_by_stream_key(stream_key)
        except KeyError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="camera not found",
            ) from exc
        try:
            content = await still_images.capture(camera.stream_key)
        except StillImageError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc
        return Response(
            content=content,
            media_type="image/jpeg",
            headers={"Cache-Control": "no-store"},
        )

    return app
