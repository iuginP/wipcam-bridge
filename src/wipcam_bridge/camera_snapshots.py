from __future__ import annotations

import difflib
import hashlib
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Mapping

from .camera_shell import CAMERA_FILE_ALLOWLIST


class CameraSnapshotError(RuntimeError):
    pass


class CameraSnapshotNotFound(CameraSnapshotError):
    pass


@dataclass(frozen=True, slots=True)
class CameraSnapshot:
    id: str
    camera_id: str
    file_id: str
    content: bytes
    byte_length: int
    sha256: str
    source_operation_id: str | None
    reason: str
    captured_at: str
    immutable_baseline: bool
    operation_outcome: str | None


class CameraSnapshots:
    def __init__(
        self,
        database_path: str | Path,
        *,
        max_snapshot_bytes: int = 256 * 1024,
        retained_pre_change: int = 5,
        retained_observed: int = 10,
    ) -> None:
        if max_snapshot_bytes <= 0:
            raise ValueError("snapshot size limit must be positive")
        if retained_pre_change <= 0:
            raise ValueError("snapshot retention must be positive")
        if retained_observed <= 0:
            raise ValueError("observed version retention must be positive")
        self.database_path = Path(database_path)
        self.max_snapshot_bytes = max_snapshot_bytes
        self.retained_pre_change = retained_pre_change
        self.retained_observed = retained_observed

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=5)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    @staticmethod
    def _snapshot(row: sqlite3.Row) -> CameraSnapshot:
        return CameraSnapshot(
            id=row["id"],
            camera_id=row["camera_id"],
            file_id=row["file_id"],
            content=bytes(row["content"]),
            byte_length=int(row["byte_length"]),
            sha256=row["sha256"],
            source_operation_id=row["source_operation_id"],
            reason=row["reason"],
            captured_at=row["captured_at"],
            immutable_baseline=bool(row["immutable_baseline"]),
            operation_outcome=row["operation_outcome"],
        )

    def capture_baseline(
        self,
        camera_id: str,
        content: bytes,
        *,
        source_operation_id: str | None,
        file_id: str = "config_xml",
    ) -> CameraSnapshot:
        return self.capture_baselines(
            camera_id,
            {file_id: content},
            source_operation_id=source_operation_id,
        )[file_id]

    def capture_baselines(
        self,
        camera_id: str,
        contents: Mapping[str, bytes],
        *,
        source_operation_id: str | None,
    ) -> dict[str, CameraSnapshot]:
        if not contents:
            raise CameraSnapshotError("factory baseline set is empty")
        unknown = set(contents) - set(CAMERA_FILE_ALLOWLIST)
        if unknown:
            raise CameraSnapshotError("camera baseline file is not allowlisted")
        for content in contents.values():
            self._validate_content(content)
        captured_at = datetime.now(UTC).isoformat()
        with closing(self._connect()) as connection, connection:
            for file_id, content in contents.items():
                connection.execute(
                    """
                    INSERT OR IGNORE INTO camera_file_snapshots (
                        id, camera_id, file_id, content, byte_length, sha256,
                        source_operation_id, reason, captured_at,
                        immutable_baseline
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'baseline', ?, 1)
                    """,
                    (
                        str(uuid.uuid4()),
                        camera_id,
                        file_id,
                        content,
                        len(content),
                        hashlib.sha256(content).hexdigest(),
                        source_operation_id,
                        captured_at,
                    ),
                )
            placeholders = ",".join("?" for _ in contents)
            rows = connection.execute(
                f"""
                SELECT * FROM camera_file_snapshots
                WHERE camera_id = ? AND file_id IN ({placeholders})
                    AND immutable_baseline = 1
                """,
                (camera_id, *contents),
            ).fetchall()
        snapshots = {
            row["file_id"]: self._snapshot(row)
            for row in rows
        }
        if snapshots.keys() != contents.keys():
            raise CameraSnapshotError("failed to retain camera file baselines")
        return snapshots

    def baseline_file_ids(self, camera_id: str) -> set[str]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT file_id FROM camera_file_snapshots
                WHERE camera_id = ? AND immutable_baseline = 1
                """,
                (camera_id,),
            ).fetchall()
        return {str(row["file_id"]) for row in rows}

    def capture_observed(
        self,
        camera_id: str,
        file_id: str,
        content: bytes,
        *,
        source_operation_id: str | None,
    ) -> CameraSnapshot:
        if file_id not in CAMERA_FILE_ALLOWLIST:
            raise CameraSnapshotError("camera version file is not allowlisted")
        self._validate_content(content)
        digest = hashlib.sha256(content).hexdigest()
        with closing(self._connect()) as connection, connection:
            previous = connection.execute(
                """
                SELECT * FROM camera_file_snapshots
                WHERE camera_id = ? AND file_id = ? AND reason = 'observed'
                ORDER BY captured_at DESC, id DESC
                LIMIT 1
                """,
                (camera_id, file_id),
            ).fetchone()
            if previous is not None and previous["sha256"] == digest:
                return self._snapshot(previous)
            snapshot_id = str(uuid.uuid4())
            connection.execute(
                """
                INSERT INTO camera_file_snapshots (
                    id, camera_id, file_id, content, byte_length, sha256,
                    source_operation_id, reason, captured_at,
                    immutable_baseline
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'observed', ?, 0)
                """,
                (
                    snapshot_id,
                    camera_id,
                    file_id,
                    content,
                    len(content),
                    digest,
                    source_operation_id,
                    datetime.now(UTC).isoformat(),
                ),
            )
            connection.execute(
                """
                DELETE FROM camera_file_snapshots
                WHERE id IN (
                    SELECT id FROM camera_file_snapshots
                    WHERE camera_id = ? AND file_id = ?
                        AND reason = 'observed'
                    ORDER BY captured_at DESC, id DESC
                    LIMIT -1 OFFSET ?
                )
                """,
                (camera_id, file_id, self.retained_observed),
            )
            row = connection.execute(
                "SELECT * FROM camera_file_snapshots WHERE id = ?",
                (snapshot_id,),
            ).fetchone()
        if row is None:
            raise CameraSnapshotError("new camera file version was not retained")
        return self._snapshot(row)

    def capture_pre_change(
        self,
        camera_id: str,
        content: bytes,
        *,
        source_operation_id: str | None,
        preserve_snapshot_id: str | None = None,
    ) -> CameraSnapshot:
        return self._capture_change(
            camera_id,
            content,
            source_operation_id=source_operation_id,
            reason="pre_change",
            preserve_snapshot_id=preserve_snapshot_id,
        )

    def capture_pre_restore(
        self,
        camera_id: str,
        content: bytes,
        *,
        source_operation_id: str | None,
        preserve_snapshot_id: str,
    ) -> CameraSnapshot:
        return self._capture_change(
            camera_id,
            content,
            source_operation_id=source_operation_id,
            reason="pre_restore",
            preserve_snapshot_id=preserve_snapshot_id,
        )

    def capture_applied(
        self,
        camera_id: str,
        content: bytes,
        *,
        source_operation_id: str,
    ) -> CameraSnapshot:
        return self._capture_change(
            camera_id,
            content,
            source_operation_id=source_operation_id,
            reason="applied",
            preserve_snapshot_id=None,
        )

    def _capture_change(
        self,
        camera_id: str,
        content: bytes,
        *,
        source_operation_id: str | None,
        reason: str,
        preserve_snapshot_id: str | None,
    ) -> CameraSnapshot:
        self._validate_content(content)
        snapshot_id = str(uuid.uuid4())
        captured_at = datetime.now(UTC).isoformat()
        digest = hashlib.sha256(content).hexdigest()
        with closing(self._connect()) as connection, connection:
            connection.execute(
                """
                INSERT INTO camera_file_snapshots (
                    id, camera_id, file_id, content, byte_length, sha256,
                    source_operation_id, reason, captured_at,
                    immutable_baseline
                ) VALUES (?, ?, 'config_xml', ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    snapshot_id,
                    camera_id,
                    content,
                    len(content),
                    digest,
                    source_operation_id,
                    reason,
                    captured_at,
                ),
            )
            connection.execute(
                """
                DELETE FROM camera_file_snapshots
                WHERE id IN (
                    SELECT id FROM camera_file_snapshots
                    WHERE camera_id = ?
                        AND reason = ?
                        AND immutable_baseline = 0
                        AND COALESCE(operation_outcome, '') NOT IN (
                            'failed', 'unknown_outcome'
                        )
                        AND (? IS NULL OR id != ?)
                        AND NOT EXISTS (
                            SELECT 1 FROM camera_operations AS operation
                            WHERE operation.id =
                                camera_file_snapshots.source_operation_id
                                AND operation.state != 'succeeded'
                        )
                    ORDER BY captured_at DESC, id DESC
                    LIMIT -1 OFFSET ?
                )
                """,
                (
                    camera_id,
                    reason,
                    preserve_snapshot_id,
                    preserve_snapshot_id,
                    self.retained_pre_change,
                ),
            )
            row = connection.execute(
                "SELECT * FROM camera_file_snapshots WHERE id = ?",
                (snapshot_id,),
            ).fetchone()
        if row is None:
            raise CameraSnapshotError("new snapshot was pruned unexpectedly")
        return self._snapshot(row)

    def mark_outcome(
        self,
        camera_id: str,
        snapshot_id: str,
        outcome: str,
    ) -> CameraSnapshot:
        if outcome not in {"succeeded", "failed", "unknown_outcome"}:
            raise ValueError("invalid snapshot operation outcome")
        with closing(self._connect()) as connection, connection:
            cursor = connection.execute(
                """
                UPDATE camera_file_snapshots
                SET operation_outcome = ?
                WHERE id = ? AND camera_id = ? AND immutable_baseline = 0
                """,
                (outcome, snapshot_id, camera_id),
            )
            if cursor.rowcount != 1:
                raise CameraSnapshotNotFound("mutable camera snapshot not found")
            row = connection.execute(
                "SELECT * FROM camera_file_snapshots WHERE id = ?",
                (snapshot_id,),
            ).fetchone()
        assert row is not None
        return self._snapshot(row)

    def get(self, camera_id: str, snapshot_id: str) -> CameraSnapshot:
        with closing(self._connect()) as connection:
            row = connection.execute(
                """
                SELECT * FROM camera_file_snapshots
                WHERE id = ? AND camera_id = ?
                """,
                (snapshot_id, camera_id),
            ).fetchone()
        if row is None:
            raise CameraSnapshotNotFound("camera snapshot not found")
        return self._snapshot(row)

    def list(self, camera_id: str) -> list[CameraSnapshot]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT * FROM camera_file_snapshots
                WHERE camera_id = ?
                ORDER BY immutable_baseline DESC, captured_at DESC, id DESC
                """,
                (camera_id,),
            ).fetchall()
        return [self._snapshot(row) for row in rows]

    def versions(
        self,
        camera_id: str,
        file_id: str,
    ) -> list[CameraSnapshot]:
        if file_id not in CAMERA_FILE_ALLOWLIST:
            raise CameraSnapshotError("camera version file is not allowlisted")
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT * FROM camera_file_snapshots
                WHERE camera_id = ? AND file_id = ?
                ORDER BY immutable_baseline ASC, captured_at DESC, id DESC
                """,
                (camera_id, file_id),
            ).fetchall()
        return [self._snapshot(row) for row in rows]

    def baseline(
        self,
        camera_id: str,
        file_id: str,
    ) -> CameraSnapshot:
        baseline = next(
            (
                snapshot
                for snapshot in self.versions(camera_id, file_id)
                if snapshot.immutable_baseline
            ),
            None,
        )
        if baseline is None:
            raise CameraSnapshotNotFound("camera file baseline not found")
        return baseline

    def diff_versions(
        self,
        camera_id: str,
        from_snapshot_id: str,
        to_snapshot_id: str,
    ) -> tuple[str, ...]:
        source = self.get(camera_id, from_snapshot_id)
        target = self.get(camera_id, to_snapshot_id)
        if source.file_id != target.file_id:
            raise CameraSnapshotError(
                "camera file versions must belong to the same file"
            )
        filename = Path(CAMERA_FILE_ALLOWLIST[source.file_id]).name
        return tuple(
            difflib.unified_diff(
                source.content.decode(
                    "utf-8",
                    errors="replace",
                ).splitlines(),
                target.content.decode(
                    "utf-8",
                    errors="replace",
                ).splitlines(),
                fromfile=f"{source.reason}/{source.id}/{filename}",
                tofile=f"{target.reason}/{target.id}/{filename}",
                lineterm="",
            )
        )

    def _validate_content(self, content: bytes) -> None:
        if len(content) > self.max_snapshot_bytes:
            raise CameraSnapshotError(
                f"snapshot exceeds {self.max_snapshot_bytes} byte limit"
            )
