import asyncio
import json
import struct
from dataclasses import dataclass


MSG_HANDSHAKE = "handshake"
MSG_FILE_CHANGED = "file_changed"
MSG_CHUNK_REQUEST = "chunk_request"
MSG_CHUNK_DATA = "chunk_data"
MSG_FILE_DELETED = "file_deleted"
MSG_PING = "ping"
MSG_PONG = "pong"


@dataclass
class Message:
    msg_type: str
    payload: dict


async def send_message(writer: asyncio.StreamWriter,
                       session, msg: Message):
    raw = json.dumps({
        "type": msg.msg_type,
        "payload": msg.payload
    }).encode()
    encrypted = session.encrypt(raw)
    length = struct.pack(">I", len(encrypted))
    writer.write(length + encrypted)
    await writer.drain()


async def recv_message(reader: asyncio.StreamReader,
                       session) -> Message | None:
    try:
        length_bytes = await asyncio.wait_for(
            reader.readexactly(4), timeout=30
        )
        length = struct.unpack(">I", length_bytes)[0]
        if length > 100 * 1024 * 1024:
            raise ValueError(f"Message too large: {length} bytes")
        encrypted = await reader.readexactly(length)
        raw = session.decrypt(encrypted)
        data = json.loads(raw)
        return Message(msg_type=data["type"], payload=data["payload"])
    except (asyncio.IncompleteReadError, asyncio.TimeoutError,
            ConnectionResetError):
        return None