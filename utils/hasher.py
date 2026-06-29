import hashlib
from pathlib import Path


CHUNK_SIZE = 4 * 1024 * 1024  # 4MB chunks


def hash_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()


def chunk_file(path: Path) -> list[dict]:
    chunks = []
    offset = 0
    with open(path, "rb") as f:
        index = 0
        while True:
            data = f.read(CHUNK_SIZE)
            if not data:
                break
            chunks.append({
                "index": index,
                "offset": offset,
                "size": len(data),
                "hash": hash_bytes(data),
                "data": data
            })
            offset += len(data)
            index += 1
    return chunks