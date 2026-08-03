from __future__ import annotations

import hashlib
import time
from typing import Callable, Mapping, Protocol

from .camera_operations import OperationContext, OperationState
from .camera_registry import CameraRegistry
from .camera_configuration_writes import (
    force_substream_to_main_resolution,
    validate_config_xml,
)
from .camera_shell import CameraFile
from .camera_snapshots import CameraSnapshots
from .supervisor import CameraPublicState, CameraStatusSnapshot
from .video_quality import mapped_persistent_quality


class CameraControlError(RuntimeError):
    pass


class SupervisorControl(Protocol):
    def quiesce_camera(self, camera_id: str, *, reason: str) -> None: ...
    def camera_is_quiesced(self, camera_id: str) -> bool: ...
    def resume_camera(self, camera_id: str) -> None: ...
    def snapshot(self) -> Mapping[str, CameraStatusSnapshot]: ...
    def set_video_profile(
        self,
        camera_id: str,
        profile: str,
        *,
        persist: Callable[[], str],
    ) -> str: ...
    def set_persistent_video_quality(
        self,
        camera_id: str,
        quality: int,
    ) -> str: ...
    def command_result(self, request_id: str) -> tuple[bool, str] | None: ...


class CameraRebooter(Protocol):
    def reboot(self, host: str, command: str) -> None: ...
    def read_file(self, host: str, file_id: str) -> CameraFile: ...
    def replace_config(self, host: str, content: bytes) -> None: ...


class CameraControls:
    def __init__(
        self,
        supervisor: SupervisorControl,
        rebooter: CameraRebooter,
        registry: CameraRegistry,
        *,
        reboot_command: str,
        boot_grace_seconds: float,
        recovery_timeout: float,
        quiesce_timeout: float,
        snapshots: CameraSnapshots | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        poll_interval: float = 0.25,
    ) -> None:
        if not reboot_command.strip():
            raise ValueError("reboot command is required")
        if min(recovery_timeout, quiesce_timeout, poll_interval) <= 0:
            raise ValueError("control timeouts must be positive")
        if boot_grace_seconds < 0:
            raise ValueError("boot grace must not be negative")
        self.supervisor = supervisor
        self.rebooter = rebooter
        self.registry = registry
        self.reboot_command = reboot_command
        self.boot_grace_seconds = boot_grace_seconds
        self.recovery_timeout = recovery_timeout
        self.quiesce_timeout = quiesce_timeout
        self.snapshots = snapshots
        self.clock = clock
        self.sleep = sleep
        self.poll_interval = poll_interval

    def reboot(self, context: OperationContext) -> None:
        operation = context.operation
        camera_id = operation.camera_id
        quiesced = False
        try:
            context.phase(
                OperationState.PREPARING,
                "stopping this camera's stream before reboot",
            )
            self.supervisor.quiesce_camera(
                camera_id, reason="operator requested reboot"
            )
            quiesced = True
            self._wait_until(
                lambda: self.supervisor.camera_is_quiesced(camera_id),
                self.quiesce_timeout,
                "camera stream did not stop before reboot",
                context=context,
            )
            context.phase(OperationState.REBOOTING, "sending camera reboot command")
            self.rebooter.reboot(
                operation.camera_lan_ip,
                self.reboot_command,
            )
            context.phase(
                OperationState.WAITING_FOR_CAMERA,
                "waiting for camera boot grace period",
            )
            self._wait_delay(context, self.boot_grace_seconds)
            self.supervisor.resume_camera(camera_id)
            quiesced = False
            context.phase(
                OperationState.WAITING_FOR_STREAM,
                "waiting for the camera feed to return online",
            )
            self._wait_until(
                lambda: (
                    (snapshot := self.supervisor.snapshot().get(camera_id))
                    is not None
                    and snapshot.state is CameraPublicState.ONLINE
                ),
                self.recovery_timeout,
                "camera feed did not return before the recovery timeout",
                context=context,
            )
            snapshot = self.supervisor.snapshot()[camera_id]
            context.succeed(
                "camera rebooted and its feed is online",
                result={
                    "generation": snapshot.generation,
                    "width": snapshot.width,
                    "height": snapshot.height,
                },
            )
        finally:
            if quiesced:
                self.supervisor.resume_camera(camera_id)

    def select_profile(self, context: OperationContext) -> None:
        operation = context.operation
        profile = operation.parameters.get("profile")
        if profile not in {"default", "high"}:
            raise CameraControlError("invalid live-view profile")
        baseline = self.supervisor.snapshot().get(operation.camera_id)
        baseline_frame = baseline.last_frame_at if baseline is not None else None
        context.phase(
            OperationState.PREPARING,
            f"persisting {profile} live-view profile",
        )
        request_id = self.supervisor.set_video_profile(
            operation.camera_id,
            profile,
            persist=lambda: self.registry.update_video_profile_for_operation(
                operation.camera_id,
                profile,
                expected_updated_at=operation.camera_updated_at,
            ),
        )
        context.phase(
            OperationState.WAITING_FOR_STREAM,
            f"selector {2 if profile == 'high' else 0} sent; "
            "waiting for observed stream resolution",
        )
        command_result: tuple[bool, str] | None = None

        def command_completed() -> bool:
            nonlocal command_result
            command_result = self.supervisor.command_result(request_id)
            return command_result is not None

        self._wait_until(
            command_completed,
            self.quiesce_timeout,
            "camera worker did not acknowledge the profile selector",
            context=context,
        )
        assert command_result is not None
        if not command_result[0]:
            raise CameraControlError(command_result[1])

        observed: CameraStatusSnapshot | None = None

        def fresh_resolution_observed() -> bool:
            nonlocal observed
            observed = self.supervisor.snapshot().get(operation.camera_id)
            return bool(
                observed is not None
                and observed.state is CameraPublicState.ONLINE
                and observed.width
                and observed.height
                and observed.last_frame_at is not None
                and (
                    baseline_frame is None
                    or observed.last_frame_at > baseline_frame
                )
            )

        self._wait_until(
            fresh_resolution_observed,
            self.recovery_timeout,
            "no fresh observed resolution before the recovery timeout",
            context=context,
        )
        assert observed is not None
        context.succeed(
            (
                f"{profile} selector applied; observed "
                f"{observed.width}×{observed.height}"
            ),
            result={
                "requested_profile": profile,
                "requested_selector": 2 if profile == "high" else 0,
                "observed_width": observed.width,
                "observed_height": observed.height,
                "generation": observed.generation,
            },
        )

    def set_persistent_quality(self, context: OperationContext) -> None:
        operation = context.operation
        quality_value = operation.parameters.get("quality")
        if not isinstance(quality_value, int):
            raise CameraControlError("invalid persistent video quality")
        try:
            quality = mapped_persistent_quality(quality_value)
        except ValueError as exc:
            raise CameraControlError(str(exc)) from exc
        baseline = self.supervisor.snapshot().get(operation.camera_id)
        baseline_frame = baseline.last_frame_at if baseline is not None else None
        context.phase(
            OperationState.PREPARING,
            f"requesting persistent encoder quality {quality.value}",
        )
        request_id = self.supervisor.set_persistent_video_quality(
            operation.camera_id,
            quality.value,
        )
        context.phase(
            OperationState.WAITING_FOR_STREAM,
            f"quality {quality.value} sent; awaiting camera confirmation "
            "and fresh observed stream resolution",
        )
        command_result: tuple[bool, str] | None = None

        def command_completed() -> bool:
            nonlocal command_result
            command_result = self.supervisor.command_result(request_id)
            return command_result is not None

        self._wait_until(
            command_completed,
            self.quiesce_timeout,
            "camera did not confirm the persistent video quality",
            context=context,
        )
        assert command_result is not None
        if not command_result[0]:
            raise CameraControlError(command_result[1])

        observed: CameraStatusSnapshot | None = None

        def fresh_resolution_observed() -> bool:
            nonlocal observed
            observed = self.supervisor.snapshot().get(operation.camera_id)
            return bool(
                observed is not None
                and observed.state is CameraPublicState.ONLINE
                and observed.width
                and observed.height
                and observed.last_frame_at is not None
                and (
                    baseline_frame is None
                    or observed.last_frame_at > baseline_frame
                )
            )

        self._wait_until(
            fresh_resolution_observed,
            self.recovery_timeout,
            "no fresh observed resolution after the quality change",
            context=context,
        )
        assert observed is not None
        context.succeed(
            (
                f"persistent quality {quality.value} confirmed; observed "
                f"{observed.width}×{observed.height}"
            ),
            result={
                "requested_quality": quality.value,
                "expected_main_width": quality.main.width,
                "expected_main_height": quality.main.height,
                "expected_main_fps": quality.main.fps,
                "expected_main_bitrate_kbps": quality.main.bitrate_kbps,
                "expected_sub_width": quality.sub.width,
                "expected_sub_height": quality.sub.height,
                "expected_sub_fps": quality.sub.fps,
                "expected_sub_bitrate_kbps": quality.sub.bitrate_kbps,
                "observed_width": observed.width,
                "observed_height": observed.height,
                "generation": observed.generation,
            },
        )

    def force_resolution(self, context: OperationContext) -> None:
        if self.snapshots is None:
            raise CameraControlError("camera snapshots are unavailable")
        operation = context.operation
        camera_id = operation.camera_id
        quiesced = False
        snapshot_id: str | None = None
        applied_snapshot_id: str | None = None
        try:
            context.phase(
                OperationState.PREPARING,
                "stopping this camera's stream before config.xml write",
            )
            self.supervisor.quiesce_camera(
                camera_id,
                reason="experimental config.xml write",
            )
            quiesced = True
            self._wait_until(
                lambda: self.supervisor.camera_is_quiesced(camera_id),
                self.quiesce_timeout,
                "camera stream did not stop before config.xml write",
                context=context,
            )
            context.phase(
                OperationState.SNAPSHOTTING,
                "reading and retaining the current config.xml",
            )
            current = self.rebooter.read_file(
                operation.camera_lan_ip,
                "config_xml",
            )
            self.snapshots.capture_baseline(
                camera_id,
                current.content,
                source_operation_id=operation.id,
            )
            pre_change = self.snapshots.capture_pre_change(
                camera_id,
                current.content,
                source_operation_id=operation.id,
            )
            snapshot_id = pre_change.id
            candidate, width, height = (
                force_substream_to_main_resolution(current.content)
            )
            context.phase(
                OperationState.WRITING,
                "integrity-checking and replacing config.xml",
            )
            self.rebooter.replace_config(
                operation.camera_lan_ip,
                candidate,
            )
            applied = self.snapshots.capture_applied(
                camera_id,
                candidate,
                source_operation_id=operation.id,
            )
            applied_snapshot_id = applied.id
            context.phase(
                OperationState.REBOOTING,
                "config.xml replaced; sending camera reboot command",
            )
            self.rebooter.reboot(
                operation.camera_lan_ip,
                self.reboot_command,
            )
            context.phase(
                OperationState.WAITING_FOR_CAMERA,
                "waiting for camera boot grace period",
            )
            self._wait_delay(context, self.boot_grace_seconds)
            self.supervisor.resume_camera(camera_id)
            quiesced = False
            context.phase(
                OperationState.WAITING_FOR_STREAM,
                f"waiting to observe {width}×{height}",
            )
            observed: CameraStatusSnapshot | None = None

            def expected_resolution_online() -> bool:
                nonlocal observed
                observed = self.supervisor.snapshot().get(camera_id)
                return bool(
                    observed is not None
                    and observed.state is CameraPublicState.ONLINE
                    and observed.width == width
                    and observed.height == height
                )

            self._wait_until(
                expected_resolution_online,
                self.recovery_timeout,
                f"camera returned without the requested {width}×{height} "
                "resolution",
                context=context,
            )
            assert observed is not None
            self.snapshots.mark_outcome(
                camera_id,
                pre_change.id,
                "succeeded",
            )
            self.snapshots.mark_outcome(
                camera_id,
                applied.id,
                "succeeded",
            )
            context.succeed(
                f"config.xml updated; observed {width}×{height}",
                result={
                    "requested_width": width,
                    "requested_height": height,
                    "observed_width": observed.width,
                    "observed_height": observed.height,
                    "before_sha256": current.sha256,
                    "after_sha256": hashlib.sha256(candidate).hexdigest(),
                    "snapshot_id": pre_change.id,
                    "applied_snapshot_id": applied.id,
                },
            )
        except Exception:
            if snapshot_id is not None:
                self.snapshots.mark_outcome(
                    camera_id,
                    snapshot_id,
                    "failed",
                )
            if applied_snapshot_id is not None:
                self.snapshots.mark_outcome(
                    camera_id,
                    applied_snapshot_id,
                    "failed",
                )
            raise
        finally:
            if quiesced:
                self.supervisor.resume_camera(camera_id)

    def restore_snapshot(self, context: OperationContext) -> None:
        if self.snapshots is None:
            raise CameraControlError("camera snapshots are unavailable")
        operation = context.operation
        selected_id = operation.parameters.get("snapshot_id")
        if not isinstance(selected_id, str) or not selected_id:
            raise CameraControlError("snapshot ID is required")
        selected = self.snapshots.get(operation.camera_id, selected_id)
        validate_config_xml(selected.content)
        camera_id = operation.camera_id
        quiesced = False
        pre_restore_id: str | None = None
        try:
            context.phase(
                OperationState.PREPARING,
                "stopping this camera's stream before snapshot restore",
            )
            self.supervisor.quiesce_camera(
                camera_id,
                reason="experimental config.xml restore",
            )
            quiesced = True
            self._wait_until(
                lambda: self.supervisor.camera_is_quiesced(camera_id),
                self.quiesce_timeout,
                "camera stream did not stop before snapshot restore",
                context=context,
            )
            context.phase(
                OperationState.SNAPSHOTTING,
                "retaining the current config.xml before restore",
            )
            current = self.rebooter.read_file(
                operation.camera_lan_ip,
                "config_xml",
            )
            pre_restore = self.snapshots.capture_pre_restore(
                camera_id,
                current.content,
                source_operation_id=operation.id,
                preserve_snapshot_id=selected.id,
            )
            pre_restore_id = pre_restore.id
            context.phase(
                OperationState.WRITING,
                "integrity-checking and restoring config.xml snapshot",
            )
            self.rebooter.replace_config(
                operation.camera_lan_ip,
                selected.content,
            )
            context.phase(
                OperationState.REBOOTING,
                "snapshot restored; sending camera reboot command",
            )
            self.rebooter.reboot(
                operation.camera_lan_ip,
                self.reboot_command,
            )
            context.phase(
                OperationState.WAITING_FOR_CAMERA,
                "waiting for camera boot grace period",
            )
            self._wait_delay(context, self.boot_grace_seconds)
            self.supervisor.resume_camera(camera_id)
            quiesced = False
            context.phase(
                OperationState.WAITING_FOR_STREAM,
                "waiting for the restored camera feed to return online",
            )
            observed: CameraStatusSnapshot | None = None

            def stream_online() -> bool:
                nonlocal observed
                observed = self.supervisor.snapshot().get(camera_id)
                return bool(
                    observed is not None
                    and observed.state is CameraPublicState.ONLINE
                    and observed.width
                    and observed.height
                )

            self._wait_until(
                stream_online,
                self.recovery_timeout,
                "restored camera feed did not return before timeout",
                context=context,
            )
            assert observed is not None
            self.snapshots.mark_outcome(
                camera_id,
                pre_restore.id,
                "succeeded",
            )
            context.succeed(
                "configuration snapshot restored and feed is online",
                result={
                    "restored_snapshot_id": selected.id,
                    "restored_sha256": selected.sha256,
                    "pre_restore_snapshot_id": pre_restore.id,
                    "observed_width": observed.width,
                    "observed_height": observed.height,
                },
            )
        except Exception:
            if pre_restore_id is not None:
                self.snapshots.mark_outcome(
                    camera_id,
                    pre_restore_id,
                    "failed",
                )
            raise
        finally:
            if quiesced:
                self.supervisor.resume_camera(camera_id)

    def _wait_until(
        self,
        predicate: Callable[[], bool],
        timeout: float,
        message: str,
        *,
        context: OperationContext,
    ) -> None:
        deadline = self.clock() + timeout
        while not predicate():
            context.check_active()
            if self.clock() >= deadline:
                raise CameraControlError(message)
            self.sleep(min(self.poll_interval, max(0.0, deadline - self.clock())))

    def _wait_delay(
        self,
        context: OperationContext,
        seconds: float,
    ) -> None:
        deadline = self.clock() + seconds
        while self.clock() < deadline:
            context.check_active()
            self.sleep(
                min(
                    self.poll_interval,
                    max(0.0, deadline - self.clock()),
                )
            )
