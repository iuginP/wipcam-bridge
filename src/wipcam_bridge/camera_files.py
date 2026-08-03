from __future__ import annotations

from typing import Protocol

from .camera_operations import OperationContext, OperationState
from .camera_shell import CAMERA_FILE_ALLOWLIST, CameraFile
from .camera_snapshots import CameraSnapshots


class FileReader(Protocol):
    def read_file(self, host: str, file_id: str) -> CameraFile: ...


class CameraFiles:
    def __init__(
        self,
        reader: FileReader,
        *,
        snapshots: CameraSnapshots | None = None,
    ) -> None:
        self.reader = reader
        self.snapshots = snapshots

    def inspect(self, context: OperationContext) -> None:
        operation = context.operation
        file_id = operation.parameters.get("file_id")
        if not isinstance(file_id, str) or file_id not in CAMERA_FILE_ALLOWLIST:
            raise ValueError("camera file is not allowlisted")
        baseline_initialized = False
        if (
            self.snapshots is not None
            and self.snapshots.baseline_file_ids(operation.camera_id)
            != set(CAMERA_FILE_ALLOWLIST)
        ):
            context.phase(
                OperationState.READING,
                "reading factory baseline for all camera files",
            )
            factory_files = {
                baseline_file_id: self.reader.read_file(
                    operation.camera_lan_ip,
                    baseline_file_id,
                )
                for baseline_file_id in CAMERA_FILE_ALLOWLIST
            }
            self.snapshots.capture_baselines(
                operation.camera_id,
                {
                    baseline_file_id: camera_file.content
                    for baseline_file_id, camera_file
                    in factory_files.items()
                },
                source_operation_id=operation.id,
            )
            camera_file = factory_files[file_id]
            baseline_initialized = True
        else:
            context.phase(OperationState.READING, f"reading {file_id}")
            camera_file = self.reader.read_file(
                operation.camera_lan_ip,
                file_id,
            )
        version = (
            self.snapshots.capture_observed(
                operation.camera_id,
                file_id,
                camera_file.content,
                source_operation_id=operation.id,
            )
            if self.snapshots is not None
            else None
        )
        context.succeed(
            f"retrieved {camera_file.path}",
            result={
                "file_id": camera_file.file_id,
                "path": camera_file.path,
                "size": camera_file.size,
                "sha256": camera_file.sha256,
                "retrieved_at": camera_file.retrieved_at,
                "factory_baseline_initialized": baseline_initialized,
                "version_id": version.id if version is not None else None,
            },
        )
