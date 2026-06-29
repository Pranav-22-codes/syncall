import asyncio
from pathlib import Path
from core.watcher import FolderWatcher
from core.delta import DeltaEngine
from core.conflict import ConflictResolver
from store.database import init_db, FileStore, PeerStore
from transport.encryption import PeerSession
from transport.protocol import (
    send_message, recv_message, Message,
    MSG_HANDSHAKE, MSG_FILE_CHANGED, MSG_CHUNK_REQUEST,
    MSG_CHUNK_DATA, MSG_FILE_DELETED, MSG_PING, MSG_PONG
)
import tomllib
import time


DEFAULT_PORT = 54321


class SyncDaemon:
    def __init__(self, config_path: Path):
        self.config_path = config_path
        self.config = {}
        self.conn = None
        self.file_store = None
        self.peer_store = None
        self.delta_engine = None
        self.change_queue = asyncio.Queue()
        self.watchers = []
        self.peers = {}

    async def start(self):
        with open(self.config_path, "rb") as f:
            self.config = tomllib.load(f)

        self.conn = await init_db()
        self.file_store = FileStore(self.conn)
        self.peer_store = PeerStore(self.conn)
        self.delta_engine = DeltaEngine(self.file_store)

        loop = asyncio.get_event_loop()
        for folder in self.config.get("syncall", {}).get("folders", []):
            path = Path(folder)
            path.mkdir(parents=True, exist_ok=True)
            watcher = FolderWatcher(path, self.change_queue, loop)
            watcher.start()
            self.watchers.append(watcher)
            print(f"Watching: {path}")

        port = self.config.get("port", DEFAULT_PORT)
        server = await asyncio.start_server(
            self._handle_peer, "0.0.0.0", port
        )
        print(f"Listening on port {port}")

        await asyncio.gather(
            server.serve_forever(),
            self._process_changes()
        )

    async def _process_changes(self):
        while True:
            event = await self.change_queue.get()
            print(f"Change detected: {event}")
            try:
                if event.event_type == "deleted":
                    await self.file_store.delete_file(event.path)
                    await self._broadcast(Message(
                        MSG_FILE_DELETED,
                        {"path": event.path}
                    ))
                else:
                    delta = await self.delta_engine.compute_delta(
                        Path(event.path)
                    )
                    if delta["status"] == "changed":
                        await self._broadcast(Message(
                            MSG_FILE_CHANGED,
                            {
                                "path": delta["path"],
                                "full_hash": delta["full_hash"],
                                "total_chunks": delta["total_chunks"],
                                "changed_chunk_indices": [
                                    c["index"] for c in delta["changed_chunks"]
                                ]
                            }
                        ))
            except Exception as e:
                print(f"Error processing change: {e}")

    async def _handle_peer(self, reader: asyncio.StreamReader,
                            writer: asyncio.StreamWriter):
        addr = writer.get_extra_info("peername")
        print(f"Peer connected: {addr}")
        session = PeerSession()

        writer.write(session.public_key_bytes)
        await writer.drain()
        peer_pub = await reader.readexactly(32)
        session.derive_shared_secret(peer_pub)

        try:
            while True:
                msg = await recv_message(reader, session)
                if msg is None:
                    break
                await self._handle_message(msg, reader, writer, session)
        except Exception as e:
            print(f"Peer error {addr}: {e}")
        finally:
            writer.close()
            print(f"Peer disconnected: {addr}")

    async def _handle_message(self, msg: Message,
                               reader: asyncio.StreamReader,
                               writer: asyncio.StreamWriter,
                               session: PeerSession):
        if msg.msg_type == MSG_PING:
            await send_message(writer, session, Message(MSG_PONG, {}))

        elif msg.msg_type == MSG_CHUNK_REQUEST:
            path = Path(msg.payload["path"])
            index = msg.payload["chunk_index"]
            from utils.hasher import chunk_file
            chunks = chunk_file(path)
            chunk = next((c for c in chunks if c["index"] == index), None)
            if chunk:
                await send_message(writer, session, Message(
                    MSG_CHUNK_DATA,
                    {
                        "path": str(path),
                        "chunk_index": index,
                        "data": chunk["data"].hex()
                    }
                ))

        elif msg.msg_type == MSG_FILE_DELETED:
            path = Path(msg.payload["path"])
            if path.exists():
                resolver = ConflictResolver()
                path.unlink()
            await self.file_store.delete_file(str(path))

    async def _broadcast(self, msg: Message):
        peers = await self.peer_store.get_trusted_peers()
        for peer in peers:
            try:
                reader, writer = await asyncio.open_connection(
                    peer["ip"], peer["port"]
                )
                session = PeerSession()
                writer.write(session.public_key_bytes)
                await writer.drain()
                peer_pub = await reader.readexactly(32)
                session.derive_shared_secret(peer_pub)
                await send_message(writer, session, msg)
                writer.close()
            except Exception as e:
                print(f"Could not reach peer {peer['name']}: {e}")

    def stop(self):
        for watcher in self.watchers:
            watcher.stop()
        if self.conn:
            asyncio.create_task(self.conn.close())