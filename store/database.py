import aiosqlite
from pathlib import Path

DB_PATH = Path.home() / ".syncall" / "state.db"


async def init_db() -> aiosqlite.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = await aiosqlite.connect(DB_PATH)
    conn.row_factory = aiosqlite.Row
    await conn.execute("PRAGMA journal_mode=WAL")
    await conn.execute("PRAGMA foreign_keys=ON")
    await conn.executescript("""
        CREATE TABLE IF NOT EXISTS files (
            path        TEXT PRIMARY KEY,
            hash        TEXT NOT NULL,
            size        INTEGER NOT NULL,
            modified_at REAL NOT NULL,
            synced_at   REAL
        );

        CREATE TABLE IF NOT EXISTS chunks (
            file_path   TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
            chunk_index INTEGER NOT NULL,
            chunk_hash  TEXT NOT NULL,
            offset      INTEGER NOT NULL,
            size        INTEGER NOT NULL,
            PRIMARY KEY (file_path, chunk_index)
        );

        CREATE TABLE IF NOT EXISTS peers (
            peer_id   TEXT PRIMARY KEY,
            name      TEXT NOT NULL,
            ip        TEXT NOT NULL,
            port      INTEGER NOT NULL,
            last_seen REAL,
            trusted   INTEGER DEFAULT 0
        );
    """)
    await conn.commit()
    return conn


class FileStore:
    def __init__(self, conn: aiosqlite.Connection):
        self.conn = conn

    async def upsert_file(self, path: str, hash: str,
                           size: int, modified_at: float):
        await self.conn.execute("""
            INSERT INTO files (path, hash, size, modified_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(path) DO UPDATE SET
                hash=excluded.hash,
                size=excluded.size,
                modified_at=excluded.modified_at
        """, (path, hash, size, modified_at))
        await self.conn.commit()

    async def upsert_chunks(self, file_path: str, chunks: list[dict]):
        await self.conn.execute(
            "DELETE FROM chunks WHERE file_path=?", (file_path,)
        )
        await self.conn.executemany("""
            INSERT INTO chunks (file_path, chunk_index, chunk_hash, offset, size)
            VALUES (?, ?, ?, ?, ?)
        """, [
            (file_path, c["index"], c["hash"], c["offset"], c["size"])
            for c in chunks
        ])
        await self.conn.commit()

    async def get_file(self, path: str) -> dict | None:
        async with self.conn.execute(
            "SELECT * FROM files WHERE path=?", (path,)
        ) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None

    async def get_chunks(self, file_path: str) -> list[dict]:
        async with self.conn.execute(
            "SELECT * FROM chunks WHERE file_path=? ORDER BY chunk_index",
            (file_path,)
        ) as cur:
            return [dict(r) for r in await cur.fetchall()]

    async def get_all_files(self) -> list[dict]:
        async with self.conn.execute("SELECT * FROM files") as cur:
            return [dict(r) for r in await cur.fetchall()]

    async def delete_file(self, path: str):
        await self.conn.execute("DELETE FROM files WHERE path=?", (path,))
        await self.conn.commit()


class PeerStore:
    def __init__(self, conn: aiosqlite.Connection):
        self.conn = conn

    async def upsert_peer(self, peer_id: str, name: str,
                           ip: str, port: int, last_seen: float):
        await self.conn.execute("""
            INSERT INTO peers (peer_id, name, ip, port, last_seen)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(peer_id) DO UPDATE SET
                ip=excluded.ip,
                port=excluded.port,
                last_seen=excluded.last_seen
        """, (peer_id, name, ip, port, last_seen))
        await self.conn.commit()

    async def get_trusted_peers(self) -> list[dict]:
        async with self.conn.execute(
            "SELECT * FROM peers WHERE trusted=1"
        ) as cur:
            return [dict(r) for r in await cur.fetchall()]

    async def trust_peer(self, peer_id: str):
        await self.conn.execute(
            "UPDATE peers SET trusted=1 WHERE peer_id=?", (peer_id,)
        )
        await self.conn.commit()

    async def get_all_peers(self) -> list[dict]:
        async with self.conn.execute("SELECT * FROM peers") as cur:
            return [dict(r) for r in await cur.fetchall()]