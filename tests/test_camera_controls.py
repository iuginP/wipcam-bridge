from __future__ import annotations

import unittest
from dataclasses import replace
from types import SimpleNamespace

from wipcam_bridge.camera_controls import CameraControlError, CameraControls
from wipcam_bridge.camera_operations import OperationState
from wipcam_bridge.supervisor import (
    CameraPublicState,
    CameraStatusSnapshot,
)


class CameraControlsTests(unittest.TestCase):
    def test_persistent_quality_reports_mapping_and_fresh_observed_resolution(
        self,
    ) -> None:
        clock = FakeClock()
        supervisor = FakeSupervisor(clock)
        context = FakeContext(parameters={"quality": 4})
        controls = CameraControls(
            supervisor,
            FakeRebooter(),
            FakeRegistry(),
            reboot_command="reboot",
            boot_grace_seconds=0,
            recovery_timeout=5,
            quiesce_timeout=2,
            clock=clock,
            sleep=clock.sleep,
            poll_interval=1,
        )

        controls.set_persistent_quality(context)

        self.assertEqual(supervisor.quality_requests, [("camera-1", 4)])
        self.assertEqual(context.succeeded["requested_quality"], 4)
        self.assertEqual(context.succeeded["expected_sub_bitrate_kbps"], 768)
        self.assertEqual(context.succeeded["expected_main_width"], 1280)
        self.assertEqual(context.succeeded["expected_main_height"], 720)
        self.assertEqual(context.succeeded["observed_width"], 640)
        self.assertEqual(context.succeeded["observed_height"], 480)

    def test_profile_reports_requested_selector_and_fresh_observed_resolution(
        self,
    ) -> None:
        clock = FakeClock()
        supervisor = FakeSupervisor(clock)
        registry = FakeRegistry()
        context = FakeContext(parameters={"profile": "high"})
        controls = CameraControls(
            supervisor,
            FakeRebooter(),
            registry,
            reboot_command="reboot",
            boot_grace_seconds=0,
            recovery_timeout=5,
            quiesce_timeout=2,
            clock=clock,
            sleep=clock.sleep,
            poll_interval=1,
        )

        controls.select_profile(context)

        self.assertEqual(
            registry.calls,
            [("camera-1", "high", "old-revision")],
        )
        self.assertEqual(supervisor.profile_requests, [("camera-1", "high")])
        self.assertEqual(context.succeeded["requested_selector"], 2)
        self.assertEqual(context.succeeded["observed_width"], 640)
        self.assertEqual(context.succeeded["observed_height"], 480)

    def test_reboot_quiesces_only_target_and_waits_for_online(self) -> None:
        clock = FakeClock()
        supervisor = FakeSupervisor(clock)
        rebooter = FakeRebooter()
        context = FakeContext()
        controls = CameraControls(
            supervisor,
            rebooter,
            FakeRegistry(),
            reboot_command="reboot",
            boot_grace_seconds=2,
            recovery_timeout=10,
            quiesce_timeout=5,
            clock=clock,
            sleep=clock.sleep,
            poll_interval=1,
        )

        controls.reboot(context)

        self.assertEqual(rebooter.calls, [("192.0.2.10", "reboot")])
        self.assertEqual(supervisor.quiesced, [])
        self.assertEqual(supervisor.untouched_state, CameraPublicState.ONLINE)
        self.assertEqual(context.succeeded["generation"], 2)
        self.assertEqual(
            context.phases,
            [
                OperationState.PREPARING,
                OperationState.REBOOTING,
                OperationState.WAITING_FOR_CAMERA,
                OperationState.WAITING_FOR_STREAM,
            ],
        )

    def test_failure_resumes_supervision(self) -> None:
        clock = FakeClock()
        supervisor = FakeSupervisor(clock, recover=False)
        context = FakeContext()
        controls = CameraControls(
            supervisor,
            FakeRebooter(),
            FakeRegistry(),
            reboot_command="reboot",
            boot_grace_seconds=0,
            recovery_timeout=2,
            quiesce_timeout=2,
            clock=clock,
            sleep=clock.sleep,
            poll_interval=1,
        )

        with self.assertRaises(CameraControlError):
            controls.reboot(context)

        self.assertEqual(supervisor.quiesced, [])


class FakeClock:
    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += seconds


class FakeSupervisor:
    def __init__(self, clock: FakeClock, recover: bool = True) -> None:
        self.clock = clock
        self.recover = recover
        self.quiesced: list[str] = []
        self.resumed_at: float | None = None
        self.untouched_state = CameraPublicState.ONLINE
        self.target = CameraStatusSnapshot(
            camera_id="camera-1",
            state=CameraPublicState.ONLINE,
            detail="online",
            generation=1,
            worker_pid=10,
            last_frame_at=1,
            width=640,
            height=480,
        )
        self.profile_requests: list[tuple[str, str]] = []
        self.profile_requested_at: float | None = None
        self.quality_requests: list[tuple[str, int]] = []
        self.quality_requested_at: float | None = None

    def quiesce_camera(self, camera_id: str, *, reason: str) -> None:
        self.quiesced.append(camera_id)

    def camera_is_quiesced(self, camera_id: str) -> bool:
        return camera_id in self.quiesced

    def resume_camera(self, camera_id: str) -> None:
        self.quiesced.remove(camera_id)
        self.resumed_at = self.clock()

    def snapshot(self):
        target = self.target
        if (
            self.recover
            and self.resumed_at is not None
            and self.clock() >= self.resumed_at + 1
        ):
            target = replace(
                target,
                state=CameraPublicState.ONLINE,
                generation=2,
            )
        elif self.resumed_at is not None:
            target = replace(target, state=CameraPublicState.CONNECTING)
        if (
            self.profile_requested_at is not None
            or self.quality_requested_at is not None
        ):
            target = replace(
                target,
                state=CameraPublicState.ONLINE,
                last_frame_at=2,
                width=640,
                height=480,
            )
        return {
            "camera-1": target,
            "camera-2": CameraStatusSnapshot(
                camera_id="camera-2",
                state=self.untouched_state,
                detail="online",
                generation=1,
                worker_pid=11,
            ),
        }

    def set_video_profile(self, camera_id, profile, *, persist):
        persist()
        self.profile_requests.append((camera_id, profile))
        self.profile_requested_at = self.clock()
        return "request-1"

    def set_persistent_video_quality(self, camera_id, quality):
        self.quality_requests.append((camera_id, quality))
        self.quality_requested_at = self.clock()
        return "quality-request-1"

    def command_result(self, request_id):
        return (True, "accepted")


class FakeRebooter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def reboot(self, host: str, command: str) -> None:
        self.calls.append((host, command))


class FakeRegistry:
    def __init__(self):
        self.calls = []

    def update_video_profile_for_operation(
        self, camera_id, profile, *, expected_updated_at
    ):
        self.calls.append((camera_id, profile, expected_updated_at))
        return "new-revision"


class FakeContext:
    def __init__(self, parameters=None) -> None:
        self.operation = SimpleNamespace(
            camera_id="camera-1",
            camera_lan_ip="192.0.2.10",
            camera_updated_at="old-revision",
            parameters=parameters or {},
        )
        self.phases: list[OperationState] = []
        self.succeeded: dict[str, object] = {}

    def phase(self, state: OperationState, detail: str) -> None:
        self.phases.append(state)

    def check_active(self):
        return self.operation

    def succeed(self, detail: str, *, result) -> None:
        self.succeeded = dict(result)


if __name__ == "__main__":
    unittest.main()
