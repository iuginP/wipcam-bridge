from __future__ import annotations

import ipaddress
import re
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from collections.abc import Iterator
from typing import Self


MIGRATIONS = (
    (
        1,
        """
        CREATE TABLE cameras (
            id TEXT PRIMARY KEY,
            did TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            stream_key TEXT NOT NULL UNIQUE,
            lan_ip TEXT NOT NULL,
            security_code TEXT NOT NULL,
            enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
            video_profile TEXT NOT NULL CHECK (video_profile IN ('default', 'high')),
            enable_audio INTEGER NOT NULL CHECK (enable_audio IN (0, 1)),
            publish_audio INTEGER NOT NULL CHECK (publish_audio IN (0, 1)),
            worker_port INTEGER UNIQUE,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            CHECK (publish_audio = 0 OR enable_audio = 1),
            CHECK (enabled = 0 OR worker_port IS NOT NULL)
        );

        CREATE UNIQUE INDEX cameras_enabled_lan_ip
        ON cameras(lan_ip) WHERE enabled = 1;

        CREATE TABLE camera_diagnostics (
            camera_id TEXT PRIMARY KEY
                REFERENCES cameras(id) ON DELETE CASCADE,
            last_validation_at TEXT,
            last_validation_ok INTEGER CHECK (last_validation_ok IN (0, 1)),
            last_validation_error TEXT,
            last_connected_at TEXT,
            last_disconnected_at TEXT,
            last_error TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE temporary_port_leases (
            port INTEGER PRIMARY KEY,
            owner TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL
        );
        """,
    ),
    (
        2,
        """
        CREATE TABLE camera_operations (
            id TEXT PRIMARY KEY,
            camera_id TEXT NOT NULL
                REFERENCES cameras(id) ON DELETE CASCADE,
            operation_type TEXT NOT NULL,
            risk TEXT NOT NULL CHECK (
                risk IN ('read_only', 'disruptive', 'persistent_write')
            ),
            state TEXT NOT NULL CHECK (
                state IN (
                    'queued', 'preparing', 'reading', 'snapshotting',
                    'writing', 'rebooting', 'waiting_for_camera',
                    'waiting_for_stream', 'succeeded', 'failed',
                    'unknown_outcome', 'cancelled'
                )
            ),
            parameters_json TEXT NOT NULL,
            initiated_by TEXT NOT NULL,
            camera_updated_at TEXT NOT NULL,
            detail TEXT NOT NULL,
            error TEXT,
            result_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            started_at TEXT,
            updated_at TEXT NOT NULL,
            completed_at TEXT
        );

        CREATE UNIQUE INDEX camera_operations_one_active_per_camera
        ON camera_operations(camera_id)
        WHERE state IN (
            'queued', 'preparing', 'reading', 'snapshotting', 'writing',
            'rebooting', 'waiting_for_camera', 'waiting_for_stream'
        );

        CREATE INDEX camera_operations_camera_history
        ON camera_operations(camera_id, created_at DESC, id DESC);
        """,
    ),
    (
        3,
        """
        ALTER TABLE camera_operations ADD COLUMN camera_lan_ip TEXT;

        UPDATE camera_operations
        SET camera_lan_ip = (
            SELECT lan_ip FROM cameras
            WHERE cameras.id = camera_operations.camera_id
        );
        """,
    ),
    (
        4,
        """
        CREATE TABLE camera_file_snapshots (
            id TEXT PRIMARY KEY,
            camera_id TEXT NOT NULL
                REFERENCES cameras(id) ON DELETE CASCADE,
            file_id TEXT NOT NULL CHECK (file_id = 'config_xml'),
            content BLOB NOT NULL,
            byte_length INTEGER NOT NULL CHECK (
                byte_length >= 0 AND byte_length = length(content)
            ),
            sha256 TEXT NOT NULL,
            source_operation_id TEXT
                REFERENCES camera_operations(id) ON DELETE SET NULL,
            reason TEXT NOT NULL CHECK (
                reason IN ('baseline', 'pre_change', 'pre_restore')
            ),
            captured_at TEXT NOT NULL,
            immutable_baseline INTEGER NOT NULL
                CHECK (immutable_baseline IN (0, 1)),
            operation_outcome TEXT CHECK (
                operation_outcome IS NULL OR operation_outcome IN (
                    'succeeded', 'failed', 'unknown_outcome'
                )
            )
        );

        CREATE UNIQUE INDEX camera_file_snapshots_one_baseline
        ON camera_file_snapshots(camera_id, file_id)
        WHERE immutable_baseline = 1;

        CREATE INDEX camera_file_snapshots_history
        ON camera_file_snapshots(camera_id, captured_at DESC, id DESC);
        """,
    ),
    (
        5,
        """
        ALTER TABLE camera_file_snapshots
        RENAME TO camera_file_snapshots_v4;

        CREATE TABLE camera_file_snapshots (
            id TEXT PRIMARY KEY,
            camera_id TEXT NOT NULL
                REFERENCES cameras(id) ON DELETE CASCADE,
            file_id TEXT NOT NULL CHECK (file_id = 'config_xml'),
            content BLOB NOT NULL,
            byte_length INTEGER NOT NULL CHECK (
                byte_length >= 0 AND byte_length = length(content)
            ),
            sha256 TEXT NOT NULL,
            source_operation_id TEXT
                REFERENCES camera_operations(id) ON DELETE SET NULL,
            reason TEXT NOT NULL CHECK (
                reason IN (
                    'baseline', 'pre_change', 'pre_restore', 'applied'
                )
            ),
            captured_at TEXT NOT NULL,
            immutable_baseline INTEGER NOT NULL
                CHECK (immutable_baseline IN (0, 1)),
            operation_outcome TEXT CHECK (
                operation_outcome IS NULL OR operation_outcome IN (
                    'succeeded', 'failed', 'unknown_outcome'
                )
            )
        );

        INSERT INTO camera_file_snapshots
        SELECT * FROM camera_file_snapshots_v4;

        DROP TABLE camera_file_snapshots_v4;

        CREATE UNIQUE INDEX camera_file_snapshots_one_baseline
        ON camera_file_snapshots(camera_id, file_id)
        WHERE immutable_baseline = 1;

        CREATE INDEX camera_file_snapshots_history
        ON camera_file_snapshots(camera_id, captured_at DESC, id DESC);
        """,
    ),
    (
        6,
        """
        ALTER TABLE camera_file_snapshots
        RENAME TO camera_file_snapshots_v5;

        CREATE TABLE camera_file_snapshots (
            id TEXT PRIMARY KEY,
            camera_id TEXT NOT NULL
                REFERENCES cameras(id) ON DELETE CASCADE,
            file_id TEXT NOT NULL CHECK (
                file_id IN (
                    'config_xml', 'did_cfg', 'p2pcam_xml', 'wifi_xml',
                    'wpa_conf', 'hostapd_conf', 'udhcpd_conf', 'time_tag',
                    'config_8126', 'gmdvr_mem_cfg', 'isp_ov2722_cfg'
                )
            ),
            content BLOB NOT NULL,
            byte_length INTEGER NOT NULL CHECK (
                byte_length >= 0 AND byte_length = length(content)
            ),
            sha256 TEXT NOT NULL,
            source_operation_id TEXT
                REFERENCES camera_operations(id) ON DELETE SET NULL,
            reason TEXT NOT NULL CHECK (
                reason IN (
                    'baseline', 'pre_change', 'pre_restore', 'applied'
                )
                AND (reason = 'baseline' OR file_id = 'config_xml')
            ),
            captured_at TEXT NOT NULL,
            immutable_baseline INTEGER NOT NULL
                CHECK (immutable_baseline IN (0, 1)),
            operation_outcome TEXT CHECK (
                operation_outcome IS NULL OR operation_outcome IN (
                    'succeeded', 'failed', 'unknown_outcome'
                )
            )
        );

        INSERT INTO camera_file_snapshots
        SELECT * FROM camera_file_snapshots_v5;

        DROP TABLE camera_file_snapshots_v5;

        CREATE UNIQUE INDEX camera_file_snapshots_one_baseline
        ON camera_file_snapshots(camera_id, file_id)
        WHERE immutable_baseline = 1;

        CREATE INDEX camera_file_snapshots_history
        ON camera_file_snapshots(
            camera_id, file_id, captured_at DESC, id DESC
        );
        """,
    ),
    (
        7,
        """
        ALTER TABLE camera_file_snapshots
        RENAME TO camera_file_snapshots_v6;

        CREATE TABLE camera_file_snapshots (
            id TEXT PRIMARY KEY,
            camera_id TEXT NOT NULL
                REFERENCES cameras(id) ON DELETE CASCADE,
            file_id TEXT NOT NULL CHECK (
                file_id IN (
                    'config_xml', 'did_cfg', 'p2pcam_xml', 'wifi_xml',
                    'wpa_conf', 'hostapd_conf', 'udhcpd_conf', 'time_tag',
                    'config_8126', 'gmdvr_mem_cfg', 'isp_ov2722_cfg'
                )
            ),
            content BLOB NOT NULL,
            byte_length INTEGER NOT NULL CHECK (
                byte_length >= 0 AND byte_length = length(content)
            ),
            sha256 TEXT NOT NULL,
            source_operation_id TEXT
                REFERENCES camera_operations(id) ON DELETE SET NULL,
            reason TEXT NOT NULL CHECK (
                reason IN (
                    'baseline', 'observed', 'pre_change', 'pre_restore',
                    'applied'
                )
                AND (
                    reason IN ('baseline', 'observed')
                    OR file_id = 'config_xml'
                )
            ),
            captured_at TEXT NOT NULL,
            immutable_baseline INTEGER NOT NULL
                CHECK (immutable_baseline IN (0, 1)),
            operation_outcome TEXT CHECK (
                operation_outcome IS NULL OR operation_outcome IN (
                    'succeeded', 'failed', 'unknown_outcome'
                )
            )
        );

        INSERT INTO camera_file_snapshots
        SELECT * FROM camera_file_snapshots_v6;

        DROP TABLE camera_file_snapshots_v6;

        CREATE UNIQUE INDEX camera_file_snapshots_one_baseline
        ON camera_file_snapshots(camera_id, file_id)
        WHERE immutable_baseline = 1;

        CREATE INDEX camera_file_snapshots_history
        ON camera_file_snapshots(
            camera_id, file_id, captured_at DESC, id DESC
        );
        """,
    ),
    (
        8,
        """
        DROP INDEX camera_operations_one_active_per_camera;

        CREATE UNIQUE INDEX camera_operations_one_executing_per_camera
        ON camera_operations(camera_id)
        WHERE state IN (
            'preparing', 'reading', 'snapshotting', 'writing', 'rebooting',
            'waiting_for_camera', 'waiting_for_stream'
        );

        CREATE INDEX camera_operations_camera_queue
        ON camera_operations(camera_id, created_at, id)
        WHERE state = 'queued';
        """,
    ),
    (
        9,
        """
        ALTER TABLE cameras
        ADD COLUMN experimental_features_enabled INTEGER NOT NULL DEFAULT 0
        CHECK (experimental_features_enabled IN (0, 1));
        """,
    ),
)

STREAM_KEY_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


class RegistryError(ValueError):
    pass


class RegistryConflict(RegistryError):
    pass


class PortRangeExhausted(RegistryError):
    pass


@dataclass(frozen=True, slots=True)
class CameraCreate:
    did: str
    display_name: str
    stream_key: str
    lan_ip: str
    security_code: str
    enabled: bool
    video_profile: str
    enable_audio: bool
    publish_audio: bool
    experimental_features_enabled: bool = False


@dataclass(frozen=True, slots=True)
class CameraRecord:
    id: str
    did: str
    display_name: str
    stream_key: str
    lan_ip: str
    security_code: str
    enabled: bool
    video_profile: str
    enable_audio: bool
    publish_audio: bool
    worker_port: int
    created_at: str
    updated_at: str
    experimental_features_enabled: bool = False


class CameraRegistry:
    def __init__(self, database_path: str | Path, *, worker_ports: range) -> None:
        ports = tuple(worker_ports)
        if not ports or any(not 1 <= port <= 65535 for port in ports):
            raise ValueError("worker port range must contain valid UDP ports")
        if len(set(ports)) != len(ports):
            raise ValueError("worker port range contains duplicates")
        self.database_path = Path(database_path)
        self.worker_ports = ports
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.database_path, timeout=5)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA busy_timeout = 5000")
        self.connection.execute("PRAGMA foreign_keys = ON")
        self.connection.execute("PRAGMA journal_mode = WAL")
        self._migrate()
        integrity = self.connection.execute("PRAGMA quick_check").fetchone()
        if integrity is None or integrity[0] != "ok":
            raise RegistryError("SQLite integrity check failed")
        if self.connection.execute("PRAGMA foreign_key_check").fetchone():
            raise RegistryError("SQLite foreign-key check failed")
        self._validate_persisted_ports()
        with self.connection:
            self.connection.execute("DELETE FROM temporary_port_leases")

    def _migrate(self) -> None:
        with self.connection:
            self.connection.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INTEGER PRIMARY KEY,
                    applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            applied = {
                row[0]
                for row in self.connection.execute(
                    "SELECT version FROM schema_migrations"
                )
            }
            for version, sql in MIGRATIONS:
                if version in applied:
                    continue
                self.connection.executescript(sql)
                self.connection.execute(
                    "INSERT INTO schema_migrations(version) VALUES (?)",
                    (version,),
                )

    def _validate_persisted_ports(self) -> None:
        configured = set(self.worker_ports)
        persisted = {
            int(row[0])
            for row in self.connection.execute(
                "SELECT worker_port FROM cameras WHERE worker_port IS NOT NULL"
            )
        }
        outside_range = sorted(persisted - configured)
        if outside_range:
            raise RegistryError(
                f"persisted worker ports are outside the configured range: {outside_range}"
            )

    @property
    def schema_version(self) -> int:
        row = self.connection.execute(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"
        ).fetchone()
        return int(row[0])

    def _validate_camera(self, camera: CameraCreate) -> None:
        if not camera.did.strip():
            raise RegistryError("DID is required")
        if not camera.display_name.strip():
            raise RegistryError("display name is required")
        if not STREAM_KEY_PATTERN.fullmatch(camera.stream_key):
            raise RegistryError("stream key must be a lowercase URL-safe slug")
        try:
            address = ipaddress.ip_address(camera.lan_ip)
        except ValueError as exc:
            raise RegistryError("camera LAN IP must be a valid IPv4 address") from exc
        if address.version != 4:
            raise RegistryError("camera LAN IP must be a valid IPv4 address")
        if not camera.security_code:
            raise RegistryError("security code is required")
        if camera.video_profile not in {"default", "high"}:
            raise RegistryError("invalid video profile")
        if camera.publish_audio and not camera.enable_audio:
            raise RegistryError("published audio requires audio to be enabled")

    def _allocate_port(self) -> int:
        used = {
            int(row[0])
            for row in self.connection.execute(
                """
                SELECT worker_port FROM cameras WHERE worker_port IS NOT NULL
                UNION
                SELECT port FROM temporary_port_leases
                """
            )
        }
        for port in self.worker_ports:
            if port not in used:
                return port
        raise PortRangeExhausted("worker port range is exhausted")

    def validate_camera_create(self, camera: CameraCreate) -> None:
        """Validate a prospective insert without changing registry state."""
        self._validate_camera(camera)
        if self.connection.execute(
            "SELECT 1 FROM cameras WHERE did = ? LIMIT 1",
            (camera.did,),
        ).fetchone():
            raise RegistryConflict("DID is already configured")
        if self.connection.execute(
            "SELECT 1 FROM cameras WHERE stream_key = ? LIMIT 1",
            (camera.stream_key,),
        ).fetchone():
            raise RegistryConflict("stream key is already configured")
        if camera.enabled and self.connection.execute(
            "SELECT 1 FROM cameras WHERE enabled = 1 AND lan_ip = ? LIMIT 1",
            (camera.lan_ip,),
        ).fetchone():
            raise RegistryConflict(
                "camera LAN IP is already used by an enabled camera"
            )
        self._allocate_port()

    @staticmethod
    def _camera_from_row(row: sqlite3.Row) -> CameraRecord:
        return CameraRecord(
            id=row["id"],
            did=row["did"],
            display_name=row["display_name"],
            stream_key=row["stream_key"],
            lan_ip=row["lan_ip"],
            security_code=row["security_code"],
            enabled=bool(row["enabled"]),
            video_profile=row["video_profile"],
            enable_audio=bool(row["enable_audio"]),
            publish_audio=bool(row["publish_audio"]),
            worker_port=int(row["worker_port"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            experimental_features_enabled=bool(row["experimental_features_enabled"]),
        )

    def create_camera(
        self,
        camera: CameraCreate,
        *,
        validation_ok: bool | None,
        validation_error: str | None = None,
    ) -> CameraRecord:
        self.validate_camera_create(camera)
        camera_id = str(uuid.uuid4())
        now = datetime.now(UTC).isoformat()
        enabled = camera.enabled
        try:
            with self.connection:
                worker_port = self._allocate_port()
                self.connection.execute(
                    """
                    INSERT INTO cameras (
                        id, did, display_name, stream_key, lan_ip, security_code,
                        enabled, video_profile, enable_audio, publish_audio,
                        experimental_features_enabled, worker_port, created_at,
                        updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        camera_id,
                        camera.did,
                        camera.display_name,
                        camera.stream_key,
                        camera.lan_ip,
                        camera.security_code,
                        int(enabled),
                        camera.video_profile,
                        int(camera.enable_audio),
                        int(camera.publish_audio),
                        int(camera.experimental_features_enabled),
                        worker_port,
                        now,
                        now,
                    ),
                )
                self.connection.execute(
                    """
                    INSERT INTO camera_diagnostics (
                        camera_id, last_validation_at, last_validation_ok,
                        last_validation_error, updated_at
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        camera_id,
                        now if validation_ok is not None else None,
                        None if validation_ok is None else int(validation_ok),
                        (
                            None
                            if validation_ok in {None, True}
                            else validation_error or "validation failed"
                        ),
                        now,
                    ),
                )
        except sqlite3.IntegrityError as exc:
            raise RegistryConflict(str(exc)) from exc
        return self.get_camera(camera_id)

    def get_camera(self, camera_id: str) -> CameraRecord:
        row = self.connection.execute(
            "SELECT * FROM cameras WHERE id = ?",
            (camera_id,),
        ).fetchone()
        if row is None:
            raise KeyError(camera_id)
        return self._camera_from_row(row)

    def get_camera_by_stream_key(self, stream_key: str) -> CameraRecord:
        row = self.connection.execute(
            "SELECT * FROM cameras WHERE stream_key = ?",
            (stream_key,),
        ).fetchone()
        if row is None:
            raise KeyError(stream_key)
        return self._camera_from_row(row)

    def list_cameras(self) -> list[CameraRecord]:
        return [
            self._camera_from_row(row)
            for row in self.connection.execute(
                "SELECT * FROM cameras ORDER BY created_at, id"
            )
        ]

    def update_camera(
        self,
        camera_id: str,
        camera: CameraCreate,
        *,
        expected_updated_at: str,
    ) -> CameraRecord:
        self._validate_camera(camera)
        now = datetime.now(UTC).isoformat()
        try:
            with self.connection:
                cursor = self.connection.execute(
                    """
                    UPDATE cameras SET
                        did = ?,
                        display_name = ?,
                        stream_key = ?,
                        lan_ip = ?,
                        security_code = ?,
                        enabled = ?,
                        video_profile = ?,
                        enable_audio = ?,
                        publish_audio = ?,
                        experimental_features_enabled = ?,
                        updated_at = ?
                    WHERE id = ? AND updated_at = ?
                    """,
                    (
                        camera.did,
                        camera.display_name,
                        camera.stream_key,
                        camera.lan_ip,
                        camera.security_code,
                        int(camera.enabled),
                        camera.video_profile,
                        int(camera.enable_audio),
                        int(camera.publish_audio),
                        int(camera.experimental_features_enabled),
                        now,
                        camera_id,
                        expected_updated_at,
                    ),
                )
                if cursor.rowcount != 1:
                    raise RegistryConflict("camera was changed by another request")
        except sqlite3.IntegrityError as exc:
            raise RegistryConflict(str(exc)) from exc
        return self.get_camera(camera_id)

    def update_video_profile_for_operation(
        self,
        camera_id: str,
        profile: str,
        *,
        expected_updated_at: str,
    ) -> str:
        if profile not in {"default", "high"}:
            raise RegistryError("invalid video profile")
        now = datetime.now(UTC).isoformat()
        connection = sqlite3.connect(self.database_path, timeout=5)
        try:
            with connection:
                cursor = connection.execute(
                    """
                    UPDATE cameras
                    SET video_profile = ?, updated_at = ?
                    WHERE id = ? AND updated_at = ?
                    """,
                    (profile, now, camera_id, expected_updated_at),
                )
                if cursor.rowcount != 1:
                    raise RegistryConflict(
                        "camera was changed by another request"
                    )
        finally:
            connection.close()
        return now

    def delete_camera(
        self,
        camera_id: str,
        *,
        expected_updated_at: str | None = None,
    ) -> CameraRecord:
        camera = self.get_camera(camera_id)
        with self.connection:
            if expected_updated_at is None:
                cursor = self.connection.execute(
                    "DELETE FROM cameras WHERE id = ?",
                    (camera_id,),
                )
            else:
                cursor = self.connection.execute(
                    """
                    DELETE FROM cameras
                    WHERE id = ? AND updated_at = ?
                    """,
                    (camera_id, expected_updated_at),
                )
            if cursor.rowcount != 1:
                raise RegistryConflict("camera was changed by another request")
        return camera

    def get_diagnostics(self, camera_id: str) -> dict[str, object]:
        row = self.connection.execute(
            "SELECT * FROM camera_diagnostics WHERE camera_id = ?",
            (camera_id,),
        ).fetchone()
        if row is None:
            raise KeyError(camera_id)
        return dict(row)

    def record_validation(
        self,
        camera_id: str,
        *,
        ok: bool,
        error: str | None = None,
    ) -> dict[str, object]:
        now = datetime.now(UTC).isoformat()
        with self.connection:
            cursor = self.connection.execute(
                """
                UPDATE camera_diagnostics SET
                    last_validation_at = ?,
                    last_validation_ok = ?,
                    last_validation_error = ?,
                    updated_at = ?
                WHERE camera_id = ?
                """,
                (now, int(ok), None if ok else error, now, camera_id),
            )
        if cursor.rowcount != 1:
            raise KeyError(camera_id)
        return self.get_diagnostics(camera_id)

    def record_connection(
        self,
        camera_id: str,
        *,
        connected: bool,
        error: str | None = None,
    ) -> dict[str, object]:
        now = datetime.now(UTC).isoformat()
        timestamp_column = "last_connected_at" if connected else "last_disconnected_at"
        with self.connection:
            cursor = self.connection.execute(
                f"""
                UPDATE camera_diagnostics SET
                    {timestamp_column} = ?,
                    last_error = ?,
                    updated_at = ?
                WHERE camera_id = ?
                """,
                (now, None if connected else error, now, camera_id),
            )
        if cursor.rowcount != 1:
            raise KeyError(camera_id)
        return self.get_diagnostics(camera_id)

    @contextmanager
    def temporary_port_lease(self, owner: str) -> Iterator[int]:
        if not owner:
            raise RegistryError("temporary port owner is required")
        now = datetime.now(UTC).isoformat()
        try:
            with self.connection:
                port = self._allocate_port()
                self.connection.execute(
                    """
                    INSERT INTO temporary_port_leases(port, owner, created_at)
                    VALUES (?, ?, ?)
                    """,
                    (port, owner, now),
                )
        except sqlite3.IntegrityError as exc:
            raise RegistryConflict(str(exc)) from exc
        try:
            yield port
        finally:
            with self.connection:
                self.connection.execute(
                    "DELETE FROM temporary_port_leases WHERE owner = ?",
                    (owner,),
                )

    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()
