from __future__ import annotations

import ipaddress
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping
from urllib.parse import urlparse

from .camera_runtime import LowStreamConfig


class SettingsError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class BasicAuthSettings:
    username: str
    password: str


@dataclass(frozen=True, slots=True)
class OidcAuthSettings:
    issuer_url: str
    client_id: str
    client_secret: str
    redirect_uri: str
    session_signing_secret: str


@dataclass(frozen=True, slots=True)
class DeploymentSettings:
    database_path: Path
    log_level: str
    web_bind_host: str
    web_port: int
    lan_bind_ip: str
    worker_ports: tuple[int, ...]
    rendezvous_port: int
    discovery_port: int
    rtsp_port: int
    still_image_cache_seconds: float
    low_stream_enabled: bool
    low_stream: LowStreamConfig
    mediamtx_api_url: str
    auth: BasicAuthSettings | OidcAuthSettings
    rtsp_read_username: str | None
    rtsp_read_password: str | None
    telnet_username: str
    telnet_password: str | None
    telnet_timeout: float
    camera_file_max_bytes: int
    telnet_reboot_command: str
    camera_reboot_grace_seconds: float
    camera_reboot_recovery_timeout: float
    camera_quiesce_timeout: float
    camera_operation_timeout: float
    experimental_camera_writes_enabled: bool
    stream_stall_seconds: float
    stream_restart_delay: float
    session_reset_after_stream_restarts: int
    offline_warning_seconds: float
    supervisor_stale_seconds: float

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
    ) -> DeploymentSettings:
        values = os.environ if environ is None else environ

        def required(name: str) -> str:
            value = values.get(name, "").strip()
            if not value:
                raise SettingsError(f"{name} is required")
            return value

        def integer(name: str, default: int) -> int:
            raw = values.get(name, str(default))
            try:
                value = int(raw)
            except ValueError as exc:
                raise SettingsError(f"{name} must be an integer") from exc
            if not 1 <= value <= 65535:
                raise SettingsError(f"{name} must be between 1 and 65535")
            return value

        lan_bind_ip = required("WIPCAM_LAN_BIND_IP")
        try:
            address = ipaddress.ip_address(lan_bind_ip)
        except ValueError as exc:
            raise SettingsError("WIPCAM_LAN_BIND_IP must be a valid IPv4 address") from exc
        if address.version != 4:
            raise SettingsError("WIPCAM_LAN_BIND_IP must be a valid IPv4 address")

        auth_mode = required("WIPCAM_AUTH_MODE").lower()
        if auth_mode == "basic":
            auth: BasicAuthSettings | OidcAuthSettings = BasicAuthSettings(
                username=required("WIPCAM_BASIC_USERNAME"),
                password=required("WIPCAM_BASIC_PASSWORD"),
            )
        elif auth_mode == "oidc":
            issuer_url = required("WIPCAM_OIDC_ISSUER_URL")
            parsed_issuer = urlparse(issuer_url)
            try:
                parsed_issuer.port
            except ValueError as exc:
                raise SettingsError(
                    "WIPCAM_OIDC_ISSUER_URL must be an absolute HTTP(S) URI"
                ) from exc
            if (
                parsed_issuer.scheme not in {"http", "https"}
                or not parsed_issuer.netloc
                or parsed_issuer.hostname is None
                or parsed_issuer.username is not None
                or parsed_issuer.password is not None
                or parsed_issuer.params
                or parsed_issuer.query
                or parsed_issuer.fragment
            ):
                raise SettingsError(
                    "WIPCAM_OIDC_ISSUER_URL must be an absolute HTTP(S) URI"
                )
            redirect_uri = required("WIPCAM_OIDC_REDIRECT_URI")
            parsed_redirect = urlparse(redirect_uri)
            if parsed_redirect.scheme not in {"http", "https"} or not parsed_redirect.netloc:
                raise SettingsError("WIPCAM_OIDC_REDIRECT_URI must be an absolute HTTP(S) URI")
            auth = OidcAuthSettings(
                issuer_url=issuer_url,
                client_id=required("WIPCAM_OIDC_CLIENT_ID"),
                client_secret=required("WIPCAM_OIDC_CLIENT_SECRET"),
                redirect_uri=redirect_uri,
                session_signing_secret=required("WIPCAM_SESSION_SIGNING_SECRET"),
            )
        else:
            raise SettingsError("WIPCAM_AUTH_MODE must be 'basic' or 'oidc'")

        worker_range = values.get("WIPCAM_WORKER_PORT_RANGE", "13000-13099")
        try:
            start_raw, end_raw = worker_range.split("-", 1)
            start, end = int(start_raw), int(end_raw)
        except ValueError as exc:
            raise SettingsError(
                "WIPCAM_WORKER_PORT_RANGE must use START-END syntax"
            ) from exc
        if not 1 <= start <= end <= 65535:
            raise SettingsError("WIPCAM_WORKER_PORT_RANGE contains invalid ports")

        rtsp_username = values.get("WIPCAM_RTSP_READ_USERNAME") or None
        rtsp_password = values.get("WIPCAM_RTSP_READ_PASSWORD") or None
        if (rtsp_username is None) != (rtsp_password is None):
            raise SettingsError(
                "WIPCAM_RTSP_READ_USERNAME and WIPCAM_RTSP_READ_PASSWORD must be set together"
            )

        def floating(name: str, default: float) -> float:
            try:
                value = float(values.get(name, str(default)))
            except ValueError as exc:
                raise SettingsError(f"{name} must be numeric") from exc
            if value < 0:
                raise SettingsError(f"{name} must not be negative")
            return value

        def positive_integer(name: str, default: int) -> int:
            try:
                value = int(values.get(name, str(default)))
            except ValueError as exc:
                raise SettingsError(f"{name} must be an integer") from exc
            if value <= 0:
                raise SettingsError(f"{name} must be positive")
            return value

        def positive_floating(name: str, default: float) -> float:
            value = floating(name, default)
            if value <= 0:
                raise SettingsError(f"{name} must be positive")
            return value

        def boolean(name: str, default: bool = False) -> bool:
            raw = values.get(
                name, "true" if default else "false"
            ).strip().lower()
            if raw not in {"true", "false"}:
                raise SettingsError(f"{name} must be 'true' or 'false'")
            return raw == "true"

        log_level = values.get("WIPCAM_LOG_LEVEL", "INFO").strip().upper()
        if log_level not in {
            "DEBUG",
            "INFO",
            "WARNING",
            "ERROR",
            "CRITICAL",
        }:
            raise SettingsError(
                "WIPCAM_LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, "
                "or CRITICAL"
            )

        reset_count_raw = values.get("WIPCAM_SESSION_RESET_AFTER_STREAM_RESTARTS", "3")
        try:
            reset_count = int(reset_count_raw)
        except ValueError as exc:
            raise SettingsError(
                "WIPCAM_SESSION_RESET_AFTER_STREAM_RESTARTS must be an integer"
            ) from exc
        if reset_count < 0:
            raise SettingsError(
                "WIPCAM_SESSION_RESET_AFTER_STREAM_RESTARTS must not be negative"
            )

        mediamtx_api_url = values.get(
            "WIPCAM_MEDIAMTX_API_URL",
            "http://127.0.0.1:9997",
        ).strip()
        parsed_mediamtx = urlparse(mediamtx_api_url)
        try:
            mediamtx_host = ipaddress.ip_address(parsed_mediamtx.hostname or "")
            mediamtx_port = parsed_mediamtx.port
        except ValueError as exc:
            raise SettingsError(
                "WIPCAM_MEDIAMTX_API_URL must be a loopback HTTP URL"
            ) from exc
        if (
            parsed_mediamtx.scheme != "http"
            or not mediamtx_host.is_loopback
            or mediamtx_port is None
            or parsed_mediamtx.username is not None
            or parsed_mediamtx.password is not None
            or parsed_mediamtx.path not in {"", "/"}
            or parsed_mediamtx.params
            or parsed_mediamtx.query
            or parsed_mediamtx.fragment
        ):
            raise SettingsError(
                "WIPCAM_MEDIAMTX_API_URL must be a loopback HTTP URL"
            )

        try:
            low_stream = LowStreamConfig(
                suffix=values.get(
                    "WIPCAM_LOW_STREAM_SUFFIX", "-sub"
                ).strip(),
                width=positive_integer(
                    "WIPCAM_LOW_STREAM_WIDTH", 640
                ),
                height=positive_integer(
                    "WIPCAM_LOW_STREAM_HEIGHT", 480
                ),
                fps=positive_integer("WIPCAM_LOW_STREAM_FPS", 10),
                bitrate=values.get(
                    "WIPCAM_LOW_STREAM_BITRATE", "512k"
                ).strip(),
                preset=values.get(
                    "WIPCAM_LOW_STREAM_PRESET", "veryfast"
                ).strip(),
            )
        except ValueError as exc:
            raise SettingsError(str(exc)) from exc

        return cls(
            database_path=Path(values.get("WIPCAM_DATABASE_PATH", "/data/wipcam.sqlite3")),
            log_level=log_level,
            web_bind_host=values.get("WIPCAM_WEB_BIND_HOST", "0.0.0.0"),
            web_port=integer("WIPCAM_WEB_PORT", 8080),
            lan_bind_ip=lan_bind_ip,
            worker_ports=tuple(range(start, end + 1)),
            rendezvous_port=integer("WIPCAM_RENDEZVOUS_PORT", 32100),
            discovery_port=integer("WIPCAM_DISCOVERY_PORT", 7200),
            rtsp_port=integer("WIPCAM_RTSP_PORT", 8554),
            still_image_cache_seconds=positive_floating(
                "WIPCAM_STILL_IMAGE_CACHE_SECONDS",
                5.0,
            ),
            low_stream_enabled=boolean(
                "WIPCAM_LOW_STREAM_ENABLED", True
            ),
            low_stream=low_stream,
            mediamtx_api_url=mediamtx_api_url.rstrip("/"),
            auth=auth,
            rtsp_read_username=rtsp_username,
            rtsp_read_password=rtsp_password,
            telnet_username=(
                values.get("WIPCAM_GATEWAY_TELNET_USER", "root").strip()
                or "root"
            ),
            telnet_password=(
                values.get("WIPCAM_GATEWAY_TELNET_PASSWORD") or None
            ),
            telnet_timeout=positive_floating(
                "WIPCAM_GATEWAY_TELNET_TIMEOUT",
                5.0,
            ),
            camera_file_max_bytes=positive_integer(
                "WIPCAM_CAMERA_FILE_MAX_BYTES",
                256 * 1024,
            ),
            telnet_reboot_command=(
                values.get("WIPCAM_GATEWAY_TELNET_REBOOT_COMMAND", "reboot").strip()
                or "reboot"
            ),
            camera_reboot_grace_seconds=floating(
                "WIPCAM_CAMERA_REBOOT_GRACE_SECONDS", 10.0
            ),
            camera_reboot_recovery_timeout=positive_floating(
                "WIPCAM_CAMERA_REBOOT_RECOVERY_TIMEOUT", 120.0
            ),
            camera_quiesce_timeout=positive_floating(
                "WIPCAM_CAMERA_QUIESCE_TIMEOUT", 15.0
            ),
            camera_operation_timeout=positive_floating(
                "WIPCAM_CAMERA_OPERATION_TIMEOUT",
                300.0,
            ),
            experimental_camera_writes_enabled=boolean(
                "WIPCAM_EXPERIMENTAL_CAMERA_WRITES_ENABLED"
            ),
            stream_stall_seconds=floating("WIPCAM_STREAM_STALL_SECONDS", 8.0),
            stream_restart_delay=floating("WIPCAM_STREAM_RESTART_DELAY", 1.0),
            session_reset_after_stream_restarts=reset_count,
            offline_warning_seconds=positive_floating(
                "WIPCAM_OFFLINE_WARNING_SECONDS", 60.0
            ),
            supervisor_stale_seconds=positive_floating(
                "WIPCAM_SUPERVISOR_STALE_SECONDS", 5.0
            ),
        )
