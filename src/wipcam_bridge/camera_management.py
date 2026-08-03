from __future__ import annotations

import asyncio
import logging
import re
import secrets
import time
import uuid
from dataclasses import dataclass, replace
from typing import Callable, Protocol

from .camera_registry import (
    CameraCreate,
    CameraRecord,
    CameraRegistry,
    RegistryConflict,
    RegistryError,
)
from .camera_operations import OperationConflict
from .camera_runtime import GatewayRuntimeConfig, StatusSink
from .control import ControlSession, encode_security_code_field
from .gateway import LoggingStatusSink
from .discovery import discover_cameras


LOGGER = logging.getLogger("wipcam_bridge.camera_management")


class ManagementError(ValueError):
    pass


class ManagementConflict(ManagementError):
    pass


class ManagementNotFound(ManagementError):
    pass


class ManagementUnavailable(ManagementError):
    pass


class ManagementProvisioningFailed(ManagementError):
    pass


def suggest_stream_key(display_name: str) -> str:
    stream_key = re.sub(r"[^a-z0-9]+", "-", display_name.lower()).strip("-")
    return stream_key or "camera"


@dataclass(frozen=True, slots=True)
class CameraConfiguration:
    did: str
    display_name: str
    lan_ip: str
    security_code: str
    video_profile: str
    enable_audio: bool
    publish_audio: bool
    experimental_features_enabled: bool = False


@dataclass(frozen=True, slots=True)
class CameraCandidate:
    did: str
    label: str
    lan_ip: str


@dataclass(frozen=True, slots=True)
class ScanCandidate:
    did: str
    label: str
    lan_ip: str
    existing_camera_id: str | None


@dataclass(frozen=True, slots=True)
class ScanSnapshot:
    running: bool
    candidates: tuple[ScanCandidate, ...]
    expires_at: float | None


@dataclass(frozen=True, slots=True)
class ValidationResult:
    ok: bool
    detail: str


@dataclass(frozen=True, slots=True)
class CameraMutation:
    camera: CameraRecord
    validation: ValidationResult | None = None


class Scanner(Protocol):
    async def discover(self) -> tuple[CameraCandidate, ...]: ...


class Validator(Protocol):
    async def validate(
        self,
        camera: CameraCreate,
        *,
        local_port: int,
    ) -> ValidationResult: ...

    async def provision(
        self,
        camera: CameraCreate,
        *,
        new_security_code: str,
        local_port: int,
    ) -> ValidationResult: ...


class Reconciler(Protocol):
    def reconcile(self) -> None: ...


class OperationGuard(Protocol):
    def ensure_idle(self, camera_id: str) -> None: ...


class CameraManagement:
    def __init__(
        self,
        registry: CameraRegistry,
        reconciler: Reconciler,
        scanner: Scanner,
        validator: Validator,
        *,
        operation_guard: OperationGuard | None = None,
        clock: Callable[[], float] = time.monotonic,
        scan_ttl_seconds: float = 60.0,
    ) -> None:
        if scan_ttl_seconds <= 0:
            raise ValueError("scan result TTL must be positive")
        self.registry = registry
        self.reconciler = reconciler
        self.scanner = scanner
        self.validator = validator
        self.operation_guard = operation_guard
        self.clock = clock
        self.scan_ttl_seconds = scan_ttl_seconds
        self._scan_lock = asyncio.Lock()
        self._scan_candidates: tuple[CameraCandidate, ...] = ()
        self._scan_expires_at: float | None = None

    async def scan(self) -> ScanSnapshot:
        if self._scan_lock.locked():
            raise ManagementConflict("a camera scan is already running")
        async with self._scan_lock:
            try:
                discovered = await self.scanner.discover()
            except Exception as exc:
                raise ManagementUnavailable(
                    f"camera scan failed: {exc}"
                ) from exc
            by_did: dict[str, CameraCandidate] = {}
            for candidate in discovered:
                by_did.setdefault(candidate.did, candidate)
            self._scan_candidates = tuple(by_did.values())
            self._scan_expires_at = self.clock() + self.scan_ttl_seconds
        return self.scan_snapshot()

    def scan_snapshot(self) -> ScanSnapshot:
        candidates = self._scan_candidates
        expires_at = self._scan_expires_at
        if expires_at is not None and self.clock() >= expires_at:
            candidates = ()
            expires_at = None
            self._scan_candidates = ()
            self._scan_expires_at = None
        existing_by_did = {
            camera.did: camera.id
            for camera in self.registry.list_cameras()
        }
        return ScanSnapshot(
            running=self._scan_lock.locked(),
            candidates=tuple(
                ScanCandidate(
                    did=candidate.did,
                    label=candidate.label,
                    lan_ip=candidate.lan_ip,
                    existing_camera_id=existing_by_did.get(candidate.did),
                )
                for candidate in candidates
            ),
            expires_at=expires_at,
        )

    async def add_camera(
        self,
        camera: CameraCreate,
        *,
        new_security_code: str | None = None,
    ) -> CameraMutation:
        LOGGER.debug(
            "first enrollment started did=%s ip=%s pin_change=%s",
            camera.did, camera.lan_ip, new_security_code is not None,
        )
        try:
            self.registry.validate_camera_create(camera)
        except RegistryConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except RegistryError as exc:
            raise ManagementError(str(exc)) from exc
        validation: ValidationResult | None = None
        if new_security_code is not None:
            try:
                encode_security_code_field(new_security_code)
            except (UnicodeEncodeError, ValueError) as exc:
                raise ManagementError(str(exc)) from exc
            validation = await self._run_provisioning(
                camera,
                new_security_code=new_security_code,
            )
            if not validation.ok:
                LOGGER.debug("first enrollment PIN provisioning failed did=%s detail=%s", camera.did, validation.detail)
                raise ManagementProvisioningFailed(validation.detail)
            camera = replace(
                camera,
                security_code=new_security_code,
            )
        try:
            created = self.registry.create_camera(
                camera,
                validation_ok=True if validation is not None else None,
            )
        except RegistryConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except RegistryError as exc:
            raise ManagementError(str(exc)) from exc
        self.reconciler.reconcile()
        LOGGER.debug("first enrollment persisted did=%s camera_id=%s validated=%s", created.did, created.id, validation is not None)
        return CameraMutation(camera=created, validation=validation)

    async def test_camera(self, camera: CameraCreate) -> ValidationResult:
        return await self._run_validation(camera)

    async def validate_camera(self, camera_id: str) -> ValidationResult:
        try:
            camera = self.registry.get_camera(camera_id)
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        validation = await self._run_validation(self._camera_input(camera))
        try:
            current = self.registry.get_camera(camera_id)
            if current.updated_at != camera.updated_at:
                raise ManagementConflict(
                    "camera was changed while validation was running"
                )
            self.registry.record_validation(
                camera_id,
                ok=validation.ok,
                error=None if validation.ok else validation.detail,
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        return validation

    def edit_camera(
        self,
        camera_id: str,
        configuration: CameraConfiguration,
        *,
        expected_updated_at: str,
    ) -> CameraRecord:
        return self._update_camera(
            camera_id,
            expected_updated_at=expected_updated_at,
            replacement=lambda current: CameraCreate(
                did=configuration.did,
                display_name=configuration.display_name,
                stream_key=current.stream_key,
                lan_ip=configuration.lan_ip,
                security_code=configuration.security_code,
                enabled=current.enabled,
                video_profile=configuration.video_profile,
                enable_audio=configuration.enable_audio,
                publish_audio=configuration.publish_audio,
                experimental_features_enabled=configuration.experimental_features_enabled,
            ),
        )

    def set_enabled(
        self,
        camera_id: str,
        enabled: bool,
        *,
        expected_updated_at: str,
    ) -> CameraRecord:
        return self._update_camera(
            camera_id,
            expected_updated_at=expected_updated_at,
            replacement=lambda current: CameraCreate(
                did=current.did,
                display_name=current.display_name,
                stream_key=current.stream_key,
                lan_ip=current.lan_ip,
                security_code=current.security_code,
                enabled=enabled,
                video_profile=current.video_profile,
                enable_audio=current.enable_audio,
                publish_audio=current.publish_audio,
                experimental_features_enabled=current.experimental_features_enabled,
            ),
        )

    def change_stream_key(
        self,
        camera_id: str,
        stream_key: str,
        *,
        expected_updated_at: str,
    ) -> CameraRecord:
        return self._update_camera(
            camera_id,
            expected_updated_at=expected_updated_at,
            replacement=lambda current: CameraCreate(
                did=current.did,
                display_name=current.display_name,
                stream_key=stream_key,
                lan_ip=current.lan_ip,
                security_code=current.security_code,
                enabled=current.enabled,
                video_profile=current.video_profile,
                enable_audio=current.enable_audio,
                publish_audio=current.publish_audio,
                experimental_features_enabled=current.experimental_features_enabled,
            ),
        )

    def remove_camera(
        self,
        camera_id: str,
        *,
        confirmation: str,
        expected_updated_at: str,
    ) -> CameraRecord:
        try:
            camera = self.registry.get_camera(camera_id)
            self._ensure_operation_idle(camera_id)
            expected_confirmation = (
                f"{camera.display_name} / {camera.stream_key}"
            )
            if not secrets.compare_digest(
                confirmation,
                expected_confirmation,
            ):
                raise ManagementConflict(
                    "removal confirmation must contain the current "
                    "display name and stream key"
                )
            removed = self.registry.delete_camera(
                camera_id,
                expected_updated_at=expected_updated_at,
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except RegistryConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        self.reconciler.reconcile()
        return removed

    def _update_camera(
        self,
        camera_id: str,
        *,
        expected_updated_at: str,
        replacement: Callable[[CameraRecord], CameraCreate],
    ) -> CameraRecord:
        try:
            self._ensure_operation_idle(camera_id)
            current = self.registry.get_camera(camera_id)
            if current.updated_at != expected_updated_at:
                raise ManagementConflict(
                    "camera was changed by another request"
                )
            requested = replacement(current)
            if requested == self._camera_input(current):
                return current
            updated = self.registry.update_camera(
                camera_id,
                requested,
                expected_updated_at=expected_updated_at,
            )
        except KeyError as exc:
            raise ManagementNotFound("camera not found") from exc
        except RegistryConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except RegistryError as exc:
            raise ManagementError(str(exc)) from exc
        self.reconciler.reconcile()
        return updated

    def _ensure_operation_idle(self, camera_id: str) -> None:
        if self.operation_guard is None:
            return
        try:
            self.operation_guard.ensure_idle(camera_id)
        except OperationConflict as exc:
            raise ManagementConflict(str(exc)) from exc

    async def _run_validation(
        self,
        camera: CameraCreate,
    ) -> ValidationResult:
        owner = f"validation-{uuid.uuid4()}"
        try:
            with self.registry.temporary_port_lease(owner) as local_port:
                return await self.validator.validate(
                    camera,
                    local_port=local_port,
                )
        except RegistryConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except RegistryError as exc:
            raise ManagementError(str(exc)) from exc

    async def _run_provisioning(
        self,
        camera: CameraCreate,
        *,
        new_security_code: str,
    ) -> ValidationResult:
        owner = f"provisioning-{uuid.uuid4()}"
        try:
            with self.registry.temporary_port_lease(owner) as local_port:
                return await self.validator.provision(
                    camera,
                    new_security_code=new_security_code,
                    local_port=local_port,
                )
        except RegistryConflict as exc:
            raise ManagementConflict(str(exc)) from exc
        except RegistryError as exc:
            raise ManagementError(str(exc)) from exc

    @staticmethod
    def _camera_input(camera: CameraRecord) -> CameraCreate:
        return CameraCreate(
            did=camera.did,
            display_name=camera.display_name,
            stream_key=camera.stream_key,
            lan_ip=camera.lan_ip,
            security_code=camera.security_code,
            enabled=camera.enabled,
            video_profile=camera.video_profile,
            enable_audio=camera.enable_audio,
            publish_audio=camera.publish_audio,
            experimental_features_enabled=camera.experimental_features_enabled,
        )


class LanCameraScanner:
    def __init__(
        self,
        bind_ip: str,
        discovery_port: int,
        *,
        timeout: float = 2.0,
        broadcast_ip: str = "255.255.255.255",
    ) -> None:
        self.bind_ip = bind_ip
        self.discovery_port = discovery_port
        self.timeout = timeout
        self.broadcast_ip = broadcast_ip

    async def discover(self) -> tuple[CameraCandidate, ...]:
        blocking_scan = asyncio.create_task(
            asyncio.to_thread(
                discover_cameras,
                bind_ip=self.bind_ip,
                broadcast_ip=self.broadcast_ip,
                discovery_port=self.discovery_port,
                timeout=self.timeout,
            )
        )
        try:
            result = await asyncio.shield(blocking_scan)
        except asyncio.CancelledError:
            await blocking_scan
            raise
        return tuple(
            CameraCandidate(
                did=candidate.did,
                label=candidate.label,
                lan_ip=candidate.source_ip,
            )
            for candidate in result.candidates
            if candidate.source_ip is not None
        )


class ControlCameraValidator:
    def __init__(
        self,
        bind_ip: str,
        rendezvous_port: int,
        *,
        timeout: float = 20.0,
        status_sink: StatusSink | None = None,
    ) -> None:
        self.bind_ip = bind_ip
        self.rendezvous_port = rendezvous_port
        self.timeout = timeout
        self.status_sink = status_sink or LoggingStatusSink(
            logging.getLogger("wipcam_bridge.control")
        )

    async def validate(
        self,
        camera: CameraCreate,
        *,
        local_port: int,
    ) -> ValidationResult:
        runtime = self._runtime(camera, local_port=local_port)
        try:
            result = await self._run_session(
                ControlSession(runtime, status_sink=self.status_sink)
            )
        except Exception as exc:
            return ValidationResult(
                ok=False,
                detail=f"camera validation failed: {exc}",
            )
        return ValidationResult(ok=result.ok, detail=result.detail)

    async def provision(
        self,
        camera: CameraCreate,
        *,
        new_security_code: str,
        local_port: int,
    ) -> ValidationResult:
        try:
            change = await self._run_session(
                ControlSession(
                    self._runtime(camera, local_port=local_port),
                    new_security_code=new_security_code,
                    status_sink=self.status_sink,
                )
            )
            if not change.ok or not change.changed:
                return ValidationResult(ok=False, detail=change.detail)
            updated = replace(camera, security_code=new_security_code)
            verification = await self._run_session(
                ControlSession(
                    self._runtime(updated, local_port=local_port),
                    status_sink=self.status_sink,
                )
            )
        except Exception as exc:
            return ValidationResult(
                ok=False,
                detail=f"camera PIN setup failed: {exc}",
            )
        if not verification.ok:
            return ValidationResult(
                ok=False,
                detail=(
                    "camera accepted the PIN change but a fresh connection "
                    f"with the new PIN failed: {verification.detail}"
                ),
            )
        return ValidationResult(
            ok=True,
            detail="camera PIN changed and verified with a fresh new PIN connection",
        )

    def _runtime(
        self,
        camera: CameraCreate,
        *,
        local_port: int,
    ) -> GatewayRuntimeConfig:
        return GatewayRuntimeConfig(
            did=camera.did,
            security_code=camera.security_code,
            camera_ip=camera.lan_ip,
            local_ip=self.bind_ip,
            local_port=local_port,
            video_profile=camera.video_profile,
            publish_url=None,
            rendezvous_enabled=False,
            rendezvous_bind_ip=self.bind_ip,
            rendezvous_port=self.rendezvous_port,
            lan_rendezvous_enabled=True,
            status_interval=0.0,
            run_seconds=self.timeout,
            stream_stall_seconds=0.0,
        )

    @staticmethod
    async def _run_session(session: ControlSession):
        blocking_validation = asyncio.create_task(
            asyncio.to_thread(session.run)
        )
        try:
            return await asyncio.shield(blocking_validation)
        except asyncio.CancelledError:
            await blocking_validation
            raise
