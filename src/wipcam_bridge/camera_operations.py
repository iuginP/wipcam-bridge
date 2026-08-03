from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Callable, Mapping

from .camera_registry import CameraRegistry


AUDIT_LOGGER = logging.getLogger("wipcam_bridge.audit")
LOGGER = logging.getLogger(__name__)


class OperationError(RuntimeError):
    pass


class OperationConflict(OperationError):
    pass


class OperationNotFound(OperationError):
    pass


class OperationRisk(StrEnum):
    READ_ONLY = "read_only"
    DISRUPTIVE = "disruptive"
    PERSISTENT_WRITE = "persistent_write"


class OperationState(StrEnum):
    QUEUED = "queued"
    PREPARING = "preparing"
    READING = "reading"
    SNAPSHOTTING = "snapshotting"
    WRITING = "writing"
    REBOOTING = "rebooting"
    WAITING_FOR_CAMERA = "waiting_for_camera"
    WAITING_FOR_STREAM = "waiting_for_stream"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    UNKNOWN_OUTCOME = "unknown_outcome"
    CANCELLED = "cancelled"


ACTIVE_STATES = frozenset(
    {
        OperationState.QUEUED,
        OperationState.PREPARING,
        OperationState.READING,
        OperationState.SNAPSHOTTING,
        OperationState.WRITING,
        OperationState.REBOOTING,
        OperationState.WAITING_FOR_CAMERA,
        OperationState.WAITING_FOR_STREAM,
    }
)
TERMINAL_STATES = frozenset(set(OperationState) - ACTIVE_STATES)


@dataclass(frozen=True, slots=True)
class OperationCommand:
    camera_id: str
    operation_type: str
    risk: OperationRisk
    parameters: Mapping[str, object]
    initiated_by: str
    expected_camera_updated_at: str


@dataclass(frozen=True, slots=True)
class OperationSnapshot:
    id: str
    camera_id: str
    camera_lan_ip: str
    operation_type: str
    risk: OperationRisk
    state: OperationState
    parameters: dict[str, object]
    initiated_by: str
    camera_updated_at: str
    detail: str
    error: str | None
    result: dict[str, object]
    created_at: str
    started_at: str | None
    updated_at: str
    completed_at: str | None


class OperationContext:
    def __init__(self, operations: CameraOperations, operation_id: str) -> None:
        self._operations = operations
        self.operation_id = operation_id

    @property
    def operation(self) -> OperationSnapshot:
        return self._operations.get(self.operation_id)

    def check_active(self) -> OperationSnapshot:
        operation = self.operation
        if operation.state not in ACTIVE_STATES:
            raise OperationConflict(
                f"operation is already {operation.state.value}"
            )
        return operation

    def phase(self, state: OperationState, detail: str) -> OperationSnapshot:
        self.check_active()
        if state not in ACTIVE_STATES or state is OperationState.QUEUED:
            raise ValueError("phase must be an active execution state")
        return self._operations._transition(self.operation_id, state, detail)

    def succeed(
        self,
        detail: str,
        *,
        result: Mapping[str, object] | None = None,
    ) -> OperationSnapshot:
        return self._operations._transition(
            self.operation_id,
            OperationState.SUCCEEDED,
            detail,
            result=result,
        )

    def fail(self, detail: str) -> OperationSnapshot:
        return self._operations._transition(
            self.operation_id,
            OperationState.FAILED,
            detail,
            error=detail,
        )


OperationHandler = Callable[[OperationContext], object]


class CameraOperations:
    def __init__(
        self,
        registry: CameraRegistry,
        *,
        handlers: Mapping[str, OperationHandler] | None = None,
        max_workers: int = 4,
        operation_timeout: float = 300.0,
    ) -> None:
        if max_workers <= 0:
            raise ValueError("operation worker count must be positive")
        if operation_timeout <= 0:
            raise ValueError("operation timeout must be positive")
        self.registry = registry
        self.database_path = registry.database_path
        self.handlers = dict(handlers or {})
        self.operation_timeout = operation_timeout
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="camera-operation",
        )
        self._futures: dict[str, Future[None]] = {}
        self._active_by_camera: dict[str, str] = {}
        self._timers: dict[str, threading.Timer] = {}
        self._lock = threading.Lock()
        self._closed = False
        self._recover_interrupted()

    def __enter__(self) -> CameraOperations:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=5)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    def _recover_interrupted(self) -> None:
        now = datetime.now(UTC).isoformat()
        with closing(self._connect()) as connection, connection:
            connection.execute(
                """
                UPDATE camera_operations SET
                    state = CASE
                        WHEN risk = 'read_only' THEN 'failed'
                        ELSE 'unknown_outcome'
                    END,
                    detail = CASE
                        WHEN risk = 'read_only'
                            THEN 'read-only operation interrupted by service restart; submit it again'
                        ELSE 'operation outcome is unknown because the service restarted'
                    END,
                    error = 'service restarted during operation',
                    updated_at = ?,
                    completed_at = ?
                WHERE state IN (
                    'queued', 'preparing', 'reading', 'snapshotting',
                    'writing', 'rebooting', 'waiting_for_camera',
                    'waiting_for_stream'
                )
                """,
                (now, now),
            )

    @staticmethod
    def _snapshot(row: sqlite3.Row) -> OperationSnapshot:
        return OperationSnapshot(
            id=row["id"],
            camera_id=row["camera_id"],
            camera_lan_ip=row["camera_lan_ip"],
            operation_type=row["operation_type"],
            risk=OperationRisk(row["risk"]),
            state=OperationState(row["state"]),
            parameters=json.loads(row["parameters_json"]),
            initiated_by=row["initiated_by"],
            camera_updated_at=row["camera_updated_at"],
            detail=row["detail"],
            error=row["error"],
            result=json.loads(row["result_json"]),
            created_at=row["created_at"],
            started_at=row["started_at"],
            updated_at=row["updated_at"],
            completed_at=row["completed_at"],
        )

    def submit(self, command: OperationCommand) -> OperationSnapshot:
        with self._lock:
            if self._closed:
                raise OperationError("camera operations are shutting down")
        if command.operation_type not in self.handlers:
            raise OperationError(
                f"unsupported camera operation: {command.operation_type}"
            )
        if not command.operation_type.strip():
            raise OperationError("operation type is required")
        if not command.initiated_by.strip():
            raise OperationError("operation initiator is required")
        camera = self.registry.get_camera(command.camera_id)
        if camera.updated_at != command.expected_camera_updated_at:
            raise OperationConflict("camera was changed by another request")
        try:
            parameters_json = json.dumps(
                dict(command.parameters),
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
        except (TypeError, ValueError) as exc:
            raise OperationError(
                "operation parameters must be JSON values"
            ) from exc
        if len(parameters_json.encode()) > 16 * 1024:
            raise OperationError("operation parameters are too large")

        operation_id = str(uuid.uuid4())
        now = datetime.now(UTC).isoformat()
        try:
            with closing(self._connect()) as connection, connection:
                connection.execute(
                    """
                    INSERT INTO camera_operations (
                        id, camera_id, operation_type, risk, state,
                        parameters_json, initiated_by, camera_updated_at,
                        detail, created_at, updated_at, camera_lan_ip
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        operation_id,
                        command.camera_id,
                        command.operation_type,
                        command.risk.value,
                        OperationState.QUEUED.value,
                        parameters_json,
                        command.initiated_by,
                        camera.updated_at,
                        "queued",
                        now,
                        now,
                        camera.lan_ip,
                    ),
                )
        except sqlite3.IntegrityError as exc:
            raise OperationError(str(exc)) from exc

        with self._lock:
            if self._closed:
                self._transition(
                    operation_id,
                    OperationState.CANCELLED,
                    "operation cancelled during service shutdown",
                )
                raise OperationError("camera operations are shutting down")
            self._schedule_next_locked(command.camera_id)
        AUDIT_LOGGER.info(
            "operation_submitted operation_id=%s camera_id=%s type=%s "
            "risk=%s initiator=%s",
            operation_id,
            command.camera_id,
            command.operation_type,
            command.risk.value,
            command.initiated_by,
        )
        return self.get(operation_id)

    def _schedule_next_locked(self, camera_id: str) -> None:
        if self._closed or camera_id in self._active_by_camera:
            return
        with closing(self._connect()) as connection:
            row = connection.execute(
                """
                SELECT id FROM camera_operations
                WHERE camera_id = ? AND state = 'queued'
                ORDER BY created_at, rowid
                LIMIT 1
                """,
                (camera_id,),
            ).fetchone()
        if row is None:
            return
        operation_id = str(row["id"])
        self._active_by_camera[camera_id] = operation_id
        future = self._executor.submit(
            self._run,
            operation_id,
            camera_id,
        )
        self._futures[operation_id] = future

    def _finish_execution(
        self,
        operation_id: str,
        camera_id: str,
    ) -> None:
        with self._lock:
            self._futures.pop(operation_id, None)
            timer = self._timers.pop(operation_id, None)
            if timer is not None:
                timer.cancel()
            if self._active_by_camera.get(camera_id) == operation_id:
                self._active_by_camera.pop(camera_id, None)
                self._schedule_next_locked(camera_id)

    def _run(self, operation_id: str, camera_id: str) -> None:
        operation = self.get(operation_id)
        timer = threading.Timer(
            self.operation_timeout,
            self._expire,
            args=(operation_id, camera_id, operation.risk),
        )
        timer.daemon = True
        with self._lock:
            if self._active_by_camera.get(camera_id) != operation_id:
                return
            self._timers[operation_id] = timer
        timer.start()
        LOGGER.debug(
            "operation_handler_start operation_id=%s camera_id=%s "
            "type=%s timeout=%g",
            operation_id,
            camera_id,
            operation.operation_type,
            self.operation_timeout,
        )
        try:
            self._transition(
                operation_id,
                OperationState.PREPARING,
                "preparing operation",
            )
            self.handlers[operation.operation_type](
                OperationContext(self, operation_id)
            )
            current = self.get(operation_id)
            if current.state in ACTIVE_STATES:
                self._transition(
                    operation_id,
                    OperationState.SUCCEEDED,
                    "operation completed",
                )
        except Exception as exc:
            LOGGER.debug(
                "operation_handler_failed operation_id=%s camera_id=%s "
                "type=%s",
                operation_id,
                camera_id,
                operation.operation_type,
                exc_info=True,
            )
            current = self.get(operation_id)
            if current.state in ACTIVE_STATES:
                detail = str(exc).strip() or type(exc).__name__
                self._transition(
                    operation_id,
                    OperationState.FAILED,
                    detail,
                    error=detail,
                )
        finally:
            LOGGER.debug(
                "operation_handler_finished operation_id=%s camera_id=%s "
                "type=%s state=%s",
                operation_id,
                camera_id,
                operation.operation_type,
                self.get(operation_id).state.value,
            )
            self._finish_execution(operation_id, camera_id)

    def _expire(
        self,
        operation_id: str,
        camera_id: str,
        risk: OperationRisk,
    ) -> None:
        state = (
            OperationState.FAILED
            if risk is OperationRisk.READ_ONLY
            else OperationState.UNKNOWN_OUTCOME
        )
        detail = (
            f"operation exceeded the {self.operation_timeout:g} second "
            "execution timeout"
        )
        try:
            self._transition(
                operation_id,
                state,
                detail,
                error=detail,
            )
        except (OperationConflict, OperationNotFound):
            return
        AUDIT_LOGGER.warning(
            "operation_timeout operation_id=%s camera_id=%s risk=%s",
            operation_id,
            camera_id,
            risk.value,
        )
        self._finish_execution(operation_id, camera_id)

    def _transition(
        self,
        operation_id: str,
        state: OperationState,
        detail: str,
        *,
        error: str | None = None,
        result: Mapping[str, object] | None = None,
    ) -> OperationSnapshot:
        detail = detail.strip()
        if not detail:
            raise ValueError("operation detail is required")
        now = datetime.now(UTC).isoformat()
        terminal = state in TERMINAL_STATES
        result_json = None
        if result is not None:
            try:
                result_json = json.dumps(
                    dict(result),
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
            except (TypeError, ValueError) as exc:
                raise OperationError(
                    "operation result must contain JSON values"
                ) from exc
            if len(result_json.encode()) > 16 * 1024:
                raise OperationError("operation result is too large")
        with closing(self._connect()) as connection, connection:
            cursor = connection.execute(
                """
                UPDATE camera_operations SET
                    state = ?,
                    detail = ?,
                    error = ?,
                    result_json = COALESCE(?, result_json),
                    started_at = CASE
                        WHEN started_at IS NULL AND ? != 'queued' THEN ?
                        ELSE started_at
                    END,
                    updated_at = ?,
                    completed_at = CASE WHEN ? THEN ? ELSE NULL END
                WHERE id = ? AND state IN (
                    'queued', 'preparing', 'reading', 'snapshotting',
                    'writing', 'rebooting', 'waiting_for_camera',
                    'waiting_for_stream'
                )
                """,
                (
                    state.value,
                    detail,
                    error,
                    result_json,
                    state.value,
                    now,
                    now,
                    int(terminal),
                    now,
                    operation_id,
                ),
            )
        if cursor.rowcount != 1:
            try:
                current = self.get(operation_id)
            except OperationNotFound:
                raise
            raise OperationConflict(
                f"operation is already {current.state.value}"
            )
        AUDIT_LOGGER.info(
            "operation_transition operation_id=%s state=%s terminal=%s",
            operation_id,
            state.value,
            terminal,
        )
        return self.get(operation_id)

    def get(self, operation_id: str) -> OperationSnapshot:
        with closing(self._connect()) as connection, connection:
            row = connection.execute(
                "SELECT * FROM camera_operations WHERE id = ?",
                (operation_id,),
            ).fetchone()
        if row is None:
            raise OperationNotFound("camera operation not found")
        return self._snapshot(row)

    def list_for_camera(
        self,
        camera_id: str,
        *,
        limit: int = 20,
    ) -> list[OperationSnapshot]:
        if not 1 <= limit <= 100:
            raise ValueError("operation history limit must be between 1 and 100")
        with closing(self._connect()) as connection, connection:
            rows = connection.execute(
                """
                SELECT * FROM camera_operations
                WHERE camera_id = ?
                ORDER BY created_at DESC, id DESC
                LIMIT ?
                """,
                (camera_id, limit),
            ).fetchall()
        return [self._snapshot(row) for row in rows]

    def ensure_idle(self, camera_id: str) -> None:
        with closing(self._connect()) as connection, connection:
            row = connection.execute(
                """
                SELECT id FROM camera_operations
                WHERE camera_id = ? AND state IN (
                    'queued', 'preparing', 'reading', 'snapshotting',
                    'writing', 'rebooting', 'waiting_for_camera',
                    'waiting_for_stream'
                )
                LIMIT 1
                """,
                (camera_id,),
            ).fetchone()
        if row is not None:
            raise OperationConflict(
                "another camera operation is already running"
            )

    def wait(
        self,
        operation_id: str,
        *,
        timeout: float | None = None,
    ) -> OperationSnapshot:
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            operation = self.get(operation_id)
            if operation.state in TERMINAL_STATES:
                return operation
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("camera operation did not finish")
            time.sleep(0.01)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._executor.shutdown(wait=True, cancel_futures=False)
