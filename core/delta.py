from pathlib import Path
from utils.hasher import chunk_file, hash_file
from store.database import FileStore
import time


class DeltaEngine:
    def __init__(self, file_store: FileStore):
        self.file_store = file_store

    async def compute_delta(self, path: Path) -> dict:
        if not path.exists():
            return {"status": "deleted", "path": str(path)}

        current_hash = hash_file(path)
        stat = path.stat()

        stored = await self.file_store.get_file(str(path))
        if stored and stored["hash"] == current_hash:
            return {"status": "unchanged", "path": str(path)}

        current_chunks = chunk_file(path)
        stored_chunks = await self.file_store.get_chunks(str(path))
        stored_map = {c["chunk_index"]: c["chunk_hash"] for c in stored_chunks}

        changed_chunks = [
            c for c in current_chunks
            if stored_map.get(c["index"]) != c["hash"]
        ]

        await self.file_store.upsert_file(
            path=str(path),
            hash=current_hash,
            size=stat.st_size,
            modified_at=stat.st_mtime
        )
        await self.file_store.upsert_chunks(str(path), current_chunks)

        return {
            "status": "changed",
            "path": str(path),
            "full_hash": current_hash,
            "total_chunks": len(current_chunks),
            "changed_chunks": changed_chunks
        }