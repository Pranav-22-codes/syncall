import asyncio
from pathlib import Path
from core.daemon import SyncDaemon


async def main():
    config_path = Path("config.toml")
    if not config_path.exists():
        print("config.toml not found")
        return
    daemon = SyncDaemon(config_path)
    try:
        await daemon.start()
    except KeyboardInterrupt:
        daemon.stop()
        print("\nSyncAll stopped.")


if __name__ == "__main__":
    asyncio.run(main())