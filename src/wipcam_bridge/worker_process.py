from __future__ import annotations

import logging
import multiprocessing
import queue
import time
import uuid
from collections.abc import Callable
from typing import Any

from .camera_runtime import (
    GatewayEventKind,
    GatewayStatusEvent,
    WorkerCommand,
    WorkerCommandKind,
    WorkerEvent,
    WorkerEventKind,
)
from .gateway import GatewaySession
from .supervisor import WorkerLaunchConfig


def gateway_worker_main(
    config: WorkerLaunchConfig,
    commands: Any,
    events: Any,
) -> None:
    worker_logger = logging.getLogger("wipcam_bridge.worker")

    def emit_status(status: GatewayStatusEvent) -> None:
        if status.kind == GatewayEventKind.LOG:
            level = logging.getLevelName((status.level or "INFO").upper())
            if not isinstance(level, int):
                level = logging.INFO
            worker_logger.log(level, "camera=%s %s", config.camera_id, status.detail)
            return
        events.put(
            WorkerEvent(
                protocol_version=1,
                kind=WorkerEventKind.STATUS,
                camera_id=config.camera_id,
                generation=config.generation,
                status=status,
            )
        )

    def emit_control_result(
        request_id: str,
        accepted: bool,
        detail: str,
    ) -> None:
        events.put(
            WorkerEvent(
                protocol_version=1,
                kind=WorkerEventKind.COMMAND_RESULT,
                camera_id=config.camera_id,
                generation=config.generation,
                detail=detail,
                request_id=request_id,
                accepted=accepted,
            )
        )

    session = GatewaySession(
        config.runtime,
        emit_status,
        emit_control_result,
    )

    def stop_requested() -> bool:
        should_stop = False
        while True:
            try:
                command = commands.get_nowait()
            except queue.Empty:
                break
            if not isinstance(command, WorkerCommand) or command.protocol_version != 1:
                events.put(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.FATAL_ERROR,
                        camera_id=config.camera_id,
                        generation=config.generation,
                        detail="invalid worker command protocol",
                    )
                )
                return True
            if command.kind == WorkerCommandKind.STOP:
                should_stop = True
            elif command.kind == WorkerCommandKind.SNAPSHOT_STATUS:
                emit_status(
                    GatewayStatusEvent(
                        protocol_version=1,
                        kind=GatewayEventKind.SNAPSHOT,
                        phase=session.current_phase,
                        timestamp=time.time(),
                        counters=tuple(sorted(session.stats.items())),
                        last_frame_at=session.last_video_frame_at,
                        publisher_running=session.publisher_is_running(),
                    )
                )
            elif command.kind == WorkerCommandKind.SET_VIDEO_PROFILE:
                accepted = False
                detail = "invalid video profile command"
                if (
                    command.request_id
                    and command.video_profile in {"default", "high"}
                ):
                    try:
                        session.select_video_profile(command.video_profile)
                    except Exception as exc:
                        detail = str(exc)
                    else:
                        accepted = True
                        detail = (
                            f"{command.video_profile} profile selector accepted"
                        )
                events.put(
                    WorkerEvent(
                        protocol_version=1,
                        kind=WorkerEventKind.COMMAND_RESULT,
                        camera_id=config.camera_id,
                        generation=config.generation,
                        detail=detail,
                        request_id=command.request_id,
                        accepted=accepted,
                    )
                )
            elif command.kind == WorkerCommandKind.SET_PERSISTENT_VIDEO_QUALITY:
                if (
                    not command.request_id
                    or command.persistent_video_quality is None
                ):
                    emit_control_result(
                        command.request_id or "",
                        False,
                        "invalid persistent video quality command",
                    )
                    continue
                try:
                    session.set_persistent_video_quality(
                        command.persistent_video_quality,
                        request_id=command.request_id,
                    )
                except Exception as exc:
                    emit_control_result(
                        command.request_id,
                        False,
                        str(exc),
                    )
        return should_stop

    try:
        session.run(stop_requested=stop_requested)
    except Exception as exc:
        events.put(
            WorkerEvent(
                protocol_version=1,
                kind=WorkerEventKind.FATAL_ERROR,
                camera_id=config.camera_id,
                generation=config.generation,
                detail=str(exc),
            )
        )
        raise
    else:
        events.put(
            WorkerEvent(
                protocol_version=1,
                kind=WorkerEventKind.CLEAN_EXIT,
                camera_id=config.camera_id,
                generation=config.generation,
            )
        )


class MultiprocessingWorker:
    def __init__(self, process: Any, commands: Any, events: Any) -> None:
        self.process = process
        self.commands = commands
        self.event_queue = events
        self._stop_requested = False

    @property
    def pid(self) -> int:
        if self.process.pid is None:
            raise RuntimeError("worker process has not started")
        return int(self.process.pid)

    def is_alive(self) -> bool:
        return bool(self.process.is_alive())

    def request_stop(self) -> None:
        if self._stop_requested:
            return
        self._stop_requested = True
        self.commands.put(
            WorkerCommand(protocol_version=1, kind=WorkerCommandKind.STOP)
        )

    def request_video_profile(self, profile: str) -> str:
        request_id = str(uuid.uuid4())
        self.commands.put(
            WorkerCommand(
                protocol_version=1,
                kind=WorkerCommandKind.SET_VIDEO_PROFILE,
                request_id=request_id,
                video_profile=profile,
            )
        )
        return request_id

    def request_persistent_video_quality(self, quality: int) -> str:
        request_id = str(uuid.uuid4())
        self.commands.put(
            WorkerCommand(
                protocol_version=1,
                kind=WorkerCommandKind.SET_PERSISTENT_VIDEO_QUALITY,
                request_id=request_id,
                persistent_video_quality=quality,
            )
        )
        return request_id

    def events(self) -> list[WorkerEvent]:
        received: list[WorkerEvent] = []
        while True:
            try:
                event = self.event_queue.get_nowait()
            except queue.Empty:
                return received
            if isinstance(event, WorkerEvent):
                received.append(event)

    def join(self, timeout: float = 0.0) -> None:
        self.process.join(timeout=timeout)

    def terminate(self) -> None:
        self.process.terminate()

    def close(self) -> None:
        self.commands.close()
        self.event_queue.close()
        self.commands.join_thread()
        self.event_queue.join_thread()

    @property
    def exitcode(self) -> int | None:
        return self.process.exitcode


class MultiprocessingWorkerFactory:
    def __init__(
        self,
        *,
        target: Callable[[WorkerLaunchConfig, Any, Any], None] = gateway_worker_main,
        context: multiprocessing.context.BaseContext | None = None,
    ) -> None:
        self.target = target
        self.context = context or multiprocessing.get_context()

    def start(self, config: WorkerLaunchConfig) -> MultiprocessingWorker:
        commands = self.context.Queue()
        events = self.context.Queue()
        process = self.context.Process(
            target=self.target,
            args=(config, commands, events),
            name=f"wipcam-{config.camera_id[:8]}-g{config.generation}",
        )
        process.start()
        return MultiprocessingWorker(process, commands, events)
