from __future__ import annotations

from urllib.parse import urlparse

import uvicorn
from authlib.integrations.starlette_client import OAuth
from fastapi import FastAPI

from .camera_controls import CameraControls
from .camera_files import CameraFiles
from .camera_management import (
    CameraManagement,
    ControlCameraValidator,
    LanCameraScanner,
)
from .camera_operations import CameraOperations
from .camera_registry import CameraRecord, CameraRegistry
from .camera_shell import CameraShell
from .camera_snapshots import CameraSnapshots
from .camera_runtime import GatewayRuntimeConfig
from .mediamtx import MediaMtxClient
from .logging_utils import configure_logging
from .observability import ProductionObservability
from .rendezvous_broker import RendezvousBroker
from .settings import DeploymentSettings, OidcAuthSettings
from .supervisor import Supervisor
from .web import OidcClient, create_management_app
from .worker_process import MultiprocessingWorkerFactory


def _runtime_for(
    settings: DeploymentSettings,
    camera: CameraRecord,
) -> GatewayRuntimeConfig:
    return GatewayRuntimeConfig(
        did=camera.did,
        security_code=camera.security_code,
        camera_ip=camera.lan_ip,
        local_ip=settings.lan_bind_ip,
        local_port=camera.worker_port,
        video_profile=camera.video_profile,
        enable_audio=camera.enable_audio,
        publish_audio=camera.publish_audio,
        publish_url=None,
        low_publish_url=None,
        low_stream=(
            settings.low_stream
            if settings.low_stream_enabled
            else None
        ),
        rendezvous_enabled=False,
        rendezvous_bind_ip=settings.lan_bind_ip,
        rendezvous_port=settings.rendezvous_port,
        lan_rendezvous_enabled=True,
        stream_stall_seconds=settings.stream_stall_seconds,
        stream_restart_delay=settings.stream_restart_delay,
        session_reset_after_stream_restarts=(
            settings.session_reset_after_stream_restarts
        ),
    )


def _oidc_discovery_url(issuer_url: str) -> str:
    parsed = urlparse(issuer_url)
    if parsed.path.rstrip("/").endswith(
        "/.well-known/openid-configuration"
    ):
        return issuer_url
    return (
        f"{issuer_url.rstrip('/')}"
        "/.well-known/openid-configuration"
    )


def _authlib_oidc_client(auth: OidcAuthSettings) -> OidcClient:
    oauth = OAuth()
    oauth.register(
        name="oidc",
        client_id=auth.client_id,
        client_secret=auth.client_secret,
        server_metadata_url=_oidc_discovery_url(auth.issuer_url),
        client_kwargs={"scope": "openid profile email"},
    )
    client = oauth.create_client("oidc")
    if client is None:
        raise RuntimeError("failed to create OIDC client")
    return client


def create_service_app(
    settings: DeploymentSettings | None = None,
) -> FastAPI:
    deployment = settings or DeploymentSettings.from_env()
    registry = CameraRegistry(
        deployment.database_path,
        worker_ports=range(
            deployment.worker_ports[0],
            deployment.worker_ports[-1] + 1,
        ),
    )
    mediamtx_client = MediaMtxClient(deployment.mediamtx_api_url)
    supervisor = Supervisor(
        registry,
        MultiprocessingWorkerFactory(),
        lambda camera: _runtime_for(deployment, camera),
        rendezvous_broker=RendezvousBroker(
            deployment.lan_bind_ip,
            deployment.rendezvous_port,
        ),
        publisher_rtsp_port=deployment.rtsp_port,
        media_readiness=mediamtx_client,
        media_freshness_seconds=(
            deployment.stream_stall_seconds
            if deployment.stream_stall_seconds > 0
            else 8.0
        ),
    )
    oidc_client = (
        _authlib_oidc_client(deployment.auth)
        if isinstance(deployment.auth, OidcAuthSettings)
        else None
    )
    camera_shell = CameraShell(
        username=deployment.telnet_username,
        password=deployment.telnet_password,
        timeout=deployment.telnet_timeout,
        max_file_bytes=deployment.camera_file_max_bytes,
    )
    camera_snapshots = CameraSnapshots(
        registry.database_path,
        max_snapshot_bytes=deployment.camera_file_max_bytes,
    )
    camera_files = CameraFiles(
        camera_shell,
        snapshots=camera_snapshots,
    )
    camera_controls = CameraControls(
        supervisor,
        camera_shell,
        registry,
        reboot_command=deployment.telnet_reboot_command,
        boot_grace_seconds=deployment.camera_reboot_grace_seconds,
        recovery_timeout=deployment.camera_reboot_recovery_timeout,
        quiesce_timeout=deployment.camera_quiesce_timeout,
        snapshots=camera_snapshots,
    )
    operation_handlers = {
        "inspect_file": camera_files.inspect,
        "reboot": camera_controls.reboot,
        "select_profile": camera_controls.select_profile,
        "set_persistent_quality": camera_controls.set_persistent_quality,
        "force_resolution": camera_controls.force_resolution,
        "restore_snapshot": camera_controls.restore_snapshot,
    }
    camera_operations = CameraOperations(
        registry,
        handlers=operation_handlers,
        operation_timeout=deployment.camera_operation_timeout,
    )
    camera_management = CameraManagement(
        registry,
        supervisor,
        LanCameraScanner(
            deployment.lan_bind_ip,
            deployment.discovery_port,
        ),
        ControlCameraValidator(
            deployment.lan_bind_ip,
            deployment.rendezvous_port,
        ),
        operation_guard=camera_operations,
    )
    observability = ProductionObservability(
        registry.database_path,
        registry,
        supervisor,
        mediamtx_client,
        expected_schema_version=registry.schema_version,
        supervisor_stale_seconds=deployment.supervisor_stale_seconds,
    )
    return create_management_app(
        deployment,
        registry,
        supervisor,
        oidc_client=oidc_client,
        camera_management=camera_management,
        camera_operations=camera_operations,
        camera_files=camera_files,
        camera_controls=camera_controls,
        camera_snapshots=camera_snapshots,
        observability=observability,
    )


def main() -> None:
    settings = DeploymentSettings.from_env()
    configure_logging(settings.log_level)
    uvicorn.run(
        create_service_app(settings),
        host=settings.web_bind_host,
        port=settings.web_port,
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    main()
