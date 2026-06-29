import shutil
from pathlib import Path
import time


class ConflictResolver:
    @staticmethod
    def resolve(local_path: Path, local_mtime: float,
                remote_mtime: float, remote_data: bytes) -> str:
        if remote_mtime > local_mtime:
            conflict_path = local_path.with_suffix(
                f".conflict.{int(local_mtime)}{local_path.suffix}"
            )
            shutil.copy2(local_path, conflict_path)
            local_path.write_bytes(remote_data)
            return "remote_wins"
        else:
            conflict_path = local_path.with_suffix(
                f".conflict.{int(remote_mtime)}{local_path.suffix}"
            )
            conflict_path.write_bytes(remote_data)
            return "local_wins"