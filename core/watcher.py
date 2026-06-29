import asyncio
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler, FileSystemEvent


IGNORED_EXTENSIONS = {".tmp", ".part", ".swp", ".DS_Store"}


class ChangeEvent:
    def __init__(self, event_type: str, path: str):
        self.event_type = event_type  # created, modified, deleted
        self.path = path

    def __repr__(self):
        return f"ChangeEvent({self.event_type}, {self.path})"


class _Handler(FileSystemEventHandler):
    def __init__(self, queue: asyncio.Queue, loop: asyncio.AbstractEventLoop):
        self.queue = queue
        self.loop = loop

    def _push(self, event_type: str, path: str):
        p = Path(path)
        if p.suffix in IGNORED_EXTENSIONS:
            return
        if p.name.startswith("."):
            return
        self.loop.call_soon_threadsafe(
            self.queue.put_nowait,
            ChangeEvent(event_type, path)
        )

    def on_created(self, event: FileSystemEvent):
        if not event.is_directory:
            self._push("created", event.src_path)

    def on_modified(self, event: FileSystemEvent):
        if not event.is_directory:
            self._push("modified", event.src_path)

    def on_deleted(self, event: FileSystemEvent):
        if not event.is_directory:
            self._push("deleted", event.src_path)

    def on_moved(self, event: FileSystemEvent):
        if not event.is_directory:
            self._push("deleted", event.src_path)
            self._push("created", event.dest_path)


class FolderWatcher:
    def __init__(self, folder: Path, queue: asyncio.Queue,
                 loop: asyncio.AbstractEventLoop):
        self.folder = folder
        self.queue = queue
        self.loop = loop
        self._observer = Observer()

    def start(self):
        handler = _Handler(self.queue, self.loop)
        self._observer.schedule(handler, str(self.folder), recursive=True)
        self._observer.start()

    def stop(self):
        self._observer.stop()
        self._observer.join()