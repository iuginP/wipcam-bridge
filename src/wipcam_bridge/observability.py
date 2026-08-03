from __future__ import annotations

import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Protocol

from .camera_registry import CameraRegistry
from .supervisor import (
    CameraPublicState,
    CameraStatusSnapshot,
)


class ObservableSupervisor(Protocol):
    def last_tick_age(self) -> float: ...
    def rendezvous_snapshot(self): ...
    def snapshot(self) -> Mapping[str, CameraStatusSnapshot]: ...


class MediaMtxReadiness(Protocol):
    def reachable(self) -> None: ...


@dataclass(frozen=True, slots=True)
class ReadinessReport:
    ready: bool
    checks: dict[str, str]


@dataclass(frozen=True, slots=True)
class OfflineWarning:
    warning: bool
    age_seconds: float | None


class ProductionObservability:
    def __init__(
        self,
        database_path: str | Path,
        registry: CameraRegistry,
        supervisor: ObservableSupervisor,
        mediamtx: MediaMtxReadiness,
        *,
        expected_schema_version: int,
        supervisor_stale_seconds: float,
        wall_clock=time.time,
    ) -> None:
        self.database_path = Path(database_path)
        self.registry = registry
        self.supervisor = supervisor
        self.mediamtx = mediamtx
        self.expected_schema_version = expected_schema_version
        self.supervisor_stale_seconds = supervisor_stale_seconds
        self.wall_clock = wall_clock

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.database_path, timeout=5)

    def readiness(self) -> ReadinessReport:
        checks: dict[str, str] = {}
        try:
            with closing(self._connect()) as connection:
                integrity = connection.execute(
                    "PRAGMA quick_check"
                ).fetchone()
                version = connection.execute(
                    "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"
                ).fetchone()
                connection.execute("BEGIN IMMEDIATE")
                connection.execute(
                    "UPDATE schema_migrations SET applied_at = applied_at "
                    "WHERE 0"
                )
                connection.rollback()
            if integrity != ("ok",):
                raise RuntimeError("SQLite quick_check failed")
            if int(version[0]) != self.expected_schema_version:
                raise RuntimeError("SQLite schema is not current")
        except Exception:
            checks["sqlite"] = "unavailable"
        else:
            checks["sqlite"] = "ok"

        try:
            tick_age = self.supervisor.last_tick_age()
            if tick_age > self.supervisor_stale_seconds:
                raise RuntimeError("supervisor heartbeat is stale")
        except Exception:
            checks["supervisor"] = "stale"
        else:
            checks["supervisor"] = "ok"

        try:
            rendezvous = self.supervisor.rendezvous_snapshot()
            if rendezvous is not None and rendezvous.last_error:
                raise RuntimeError("rendezvous broker has an error")
        except Exception:
            checks["rendezvous"] = "unavailable"
        else:
            checks["rendezvous"] = "ok"

        try:
            self.mediamtx.reachable()
        except Exception:
            checks["mediamtx"] = "unavailable"
        else:
            checks["mediamtx"] = "ok"
        return ReadinessReport(
            ready=all(value == "ok" for value in checks.values()),
            checks=checks,
        )

    def offline_warnings(
        self,
        threshold_seconds: float,
    ) -> dict[str, OfflineWarning]:
        now = self.wall_clock()
        statuses = self.supervisor.snapshot()
        warnings: dict[str, OfflineWarning] = {}
        for camera in self.registry.list_cameras():
            snapshot = statuses.get(camera.id)
            if (
                not camera.enabled
                or snapshot is None
                or snapshot.state
                in {CameraPublicState.ONLINE, CameraPublicState.DISABLED}
            ):
                warnings[camera.id] = OfflineWarning(False, None)
                continue
            age = (
                max(0.0, now - snapshot.last_transition_at)
                if snapshot.last_transition_at is not None
                else None
            )
            warnings[camera.id] = OfflineWarning(
                age is not None and age >= threshold_seconds,
                age,
            )
        return warnings

    def prometheus_metrics(self) -> str:
        lines = [
            "# HELP wipcam_camera_state Camera state as a one-hot gauge.",
            "# TYPE wipcam_camera_state gauge",
        ]
        statuses = self.supervisor.snapshot()
        now = self.wall_clock()
        for camera in self.registry.list_cameras():
            snapshot = statuses.get(camera.id)
            state = (
                snapshot.state.value
                if snapshot is not None
                else "unknown"
            )
            camera_id = _label(camera.id)
            lines.append(
                f'wipcam_camera_state{{camera_id="{camera_id}",'
                f'state="{_label(state)}"}} 1'
            )
            counters = dict(snapshot.counters) if snapshot is not None else {}
            lines.append(
                f'wipcam_camera_reconnects_total{{camera_id="{camera_id}"}} '
                f'{counters.get("stream_restarts", 0)}'
            )
            age = (
                max(0.0, now - snapshot.last_frame_at)
                if snapshot is not None
                and snapshot.last_frame_at is not None
                else -1
            )
            lines.append(
                f'wipcam_camera_last_frame_age_seconds'
                f'{{camera_id="{camera_id}"}} {age:g}'
            )
            lines.append(
                f'wipcam_camera_publisher_ready{{camera_id="{camera_id}"}} '
                f'{int(bool(snapshot and snapshot.publisher_ready))}'
            )
            lines.append(
                f'wipcam_camera_mediamtx_ready{{camera_id="{camera_id}"}} '
                f'{int(bool(snapshot and snapshot.mediamtx_ready))}'
            )
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT state, COUNT(*)
                FROM camera_operations GROUP BY state ORDER BY state
                """
            ).fetchall()
            duration = connection.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(
                    (julianday(completed_at) - julianday(started_at)) * 86400
                ), 0)
                FROM camera_operations
                WHERE completed_at IS NOT NULL AND started_at IS NOT NULL
                """
            ).fetchone()
        lines.extend(
            [
                "# HELP wipcam_operations_total Operations by terminal/current state.",
                "# TYPE wipcam_operations_total gauge",
            ]
        )
        counts = {str(state): int(count) for state, count in rows}
        for state, count in counts.items():
            lines.append(
                f'wipcam_operations_total{{state="{_label(state)}"}} {count}'
            )
        lines.append(
            "wipcam_operation_duration_seconds_count "
            f"{int(duration[0])}"
        )
        lines.append(
            "wipcam_operation_duration_seconds_sum "
            f"{float(duration[1]):g}"
        )
        lines.append(
            "wipcam_operation_failures_total "
            f"{counts.get('failed', 0)}"
        )
        lines.append(
            "wipcam_operation_unknown_outcomes_total "
            f"{counts.get('unknown_outcome', 0)}"
        )
        return "\n".join(lines) + "\n"


def _label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')
