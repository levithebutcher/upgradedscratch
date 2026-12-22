import re
import time
import shutil
import asyncio
import logging
from pathlib import Path
from urllib.parse import urlparse

from media_engine.config_bridge import ARIA2_CONNECTIONS, ARIA2_RPC_PORT, ARIA2_RPC_SECRET, DEFAULT_USER_AGENT

try:
    from aioaria2 import Aria2WebsocketClient
except ImportError:
    Aria2WebsocketClient = None

logger = logging.getLogger(__name__)


class _RpcTaskFailed(RuntimeError):
    """Internal signal that aria2c RPC executed and failed the transfer task."""


class Aria2Manager:
    """
    Persistent background aria2c RPC daemon manager using aioaria2.
    Eliminates per-download subprocess spawning overhead and provides live RPC speed telemetry.
    """

    def __init__(self):
        self.client = None
        self.proc = None
        self._init_lock = asyncio.Lock()
        self._disabled = False

    @property
    def is_available(self) -> bool:
        return bool(self.client is not None and not self._disabled)

    async def ensure_started(self) -> bool:
        """Starts the persistent aria2c RPC daemon and connects aioaria2 client if available."""
        if self._disabled or Aria2WebsocketClient is None:
            return False

        if self.client is not None:
            if self.proc is not None and self.proc.returncode is not None:
                self.client = None
                self.proc = None
            else:
                return True

        async with self._init_lock:
            if self.client is not None:
                return True

            aria2_bin = shutil.which("aria2c")
            if not aria2_bin:
                self._disabled = True
                return False

            rpc_url = f"http://127.0.0.1:{ARIA2_RPC_PORT}/jsonrpc"

            # First check if an aria2c RPC daemon is already listening on this port
            try:
                kwargs = {"token": ARIA2_RPC_SECRET} if ARIA2_RPC_SECRET else {}
                client = await asyncio.wait_for(Aria2WebsocketClient.new(rpc_url, **kwargs), timeout=2.5)
                await client.getVersion()
                self.client = client
                logger.info(f"Connected to existing aria2c RPC daemon on port {ARIA2_RPC_PORT}.")
                return True
            except Exception:
                pass

            # Launch background aria2c RPC daemon
            server_conn = min(16, max(8, ARIA2_CONNECTIONS))
            cmd = [
                aria2_bin,
                "--enable-rpc=true",
                "--rpc-listen-all=false",
                f"--rpc-listen-port={ARIA2_RPC_PORT}",
                "--rpc-max-request-size=256M",
                "--allow-overwrite=true",
                "--auto-file-renaming=false",
                "--file-allocation=none",
                "--continue=true",
                f"--max-connection-per-server={server_conn}",
                f"--split={server_conn}",
                "--min-split-size=1M",
                "--max-concurrent-downloads=64",
                "--disk-cache=128M",
                "--optimize-concurrent-downloads=true",
                "--http-accept-gzip=true",
                "--check-certificate=false",
                "--stream-piece-selector=geom",
                "--timeout=30",
                "--connect-timeout=15",
                "--max-tries=3",
                "--retry-wait=2",
                "--summary-interval=0",
                "--quiet=true",
            ]
            if ARIA2_RPC_SECRET:
                cmd.append(f"--rpc-secret={ARIA2_RPC_SECRET}")

            try:
                self.proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
            except Exception as e:
                logger.warning(f"Failed to start aria2c RPC daemon: {e}")
                return False

            # Wait up to ~5s for RPC socket to accept connections
            for _ in range(15):
                await asyncio.sleep(0.35)
                if self.proc.returncode is not None:
                    logger.warning(f"aria2c RPC daemon exited early with code {self.proc.returncode}")
                    return False
                try:
                    kwargs = {"token": ARIA2_RPC_SECRET} if ARIA2_RPC_SECRET else {}
                    client = await asyncio.wait_for(Aria2WebsocketClient.new(rpc_url, **kwargs), timeout=2.0)
                    ver = await client.getVersion()
                    self.client = client
                    logger.info(f"Persistent aria2c RPC daemon active (v{ver.get('version', '?')}) on port {ARIA2_RPC_PORT}.")
                    return True
                except Exception:
                    continue

            logger.warning("Timed out waiting for aria2c RPC daemon; falling back to per-task mode.")
            return False

    async def get_global_speed(self) -> int:
        """Returns current global aria2 download speed in bytes/sec."""
        if not self.client:
            return 0
        try:
            stat = await asyncio.wait_for(self.client.getGlobalStat(), timeout=2.0)
            return int(stat.get("downloadSpeed", 0) or 0)
        except Exception:
            return 0

    async def download_via_rpc(
        self,
        url: str,
        target_path: Path,
        headers: dict = None,
        progress_callback=None,
        cancel_event: asyncio.Event = None,
        connections: int = ARIA2_CONNECTIONS,
    ) -> bool:
        """Submits a download URI to the persistent aria2c RPC daemon and tracks it cleanly."""
        if not await self.ensure_started():
            return False

        target_path.parent.mkdir(parents=True, exist_ok=True)
        url = re.sub(r"[\x00-\x1f\x7f-\x9f\s]", "", str(url).strip())
        parsed = urlparse(url)

        header_list = []
        ua = DEFAULT_USER_AGENT
        referer = f"{parsed.scheme}://{parsed.netloc}/"
        if headers:
            for k, v in headers.items():
                if k.lower() == "user-agent":
                    ua = v
                elif k.lower() == "referer":
                    referer = v
                else:
                    header_list.append(f"{k}: {v}")
        if referer:
            header_list.append(f"Referer: {referer}")

        server_conn = min(16, max(1, connections))
        options = {
            "dir": str(target_path.parent.resolve()),
            "out": target_path.name,
            "user-agent": ua,
            "max-connection-per-server": str(server_conn),
            "split": str(server_conn),
            "min-split-size": "1M",
            "allow-overwrite": "true",
            "auto-file-renaming": "false",
        }
        if header_list:
            options["header"] = header_list

        aria2_control_file = target_path.with_name(target_path.name + ".aria2")
        gid = None

        try:
            gid = await self.client.addUri([url], options=options)
            logger.info(f"Submitted download to aria2c RPC daemon (GID: {gid}, {server_conn} streams) for {target_path.name}")
            last_cb = 0.0

            while True:
                if cancel_event and cancel_event.is_set():
                    raise asyncio.CancelledError("Download cancelled by user.")

                st = await self.client.tellStatus(
                    gid,
                    ["status", "totalLength", "completedLength", "downloadSpeed", "errorCode", "errorMessage"],
                )
                status = st.get("status", "")
                completed = int(st.get("completedLength", 0) or 0)
                total = int(st.get("totalLength", 0) or 0)

                now = time.monotonic()
                if progress_callback and (now - last_cb >= 1.0 or status == "complete"):
                    last_cb = now
                    try:
                        await progress_callback(completed, total)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        pass

                if status == "complete":
                    try:
                        await self.client.removeDownloadResult(gid)
                    except Exception:
                        pass
                    return target_path.exists() and target_path.stat().st_size > 0

                if status in ("error", "removed"):
                    err_code = st.get("errorCode", "")
                    err_msg = st.get("errorMessage", "unknown error")
                    logger.warning(f"aria2c RPC task {gid} failed ({status}, code {err_code}): {err_msg}")
                    try:
                        await self.client.removeDownloadResult(gid)
                    except Exception:
                        pass
                    target_path.unlink(missing_ok=True)
                    aria2_control_file.unlink(missing_ok=True)
                    raise _RpcTaskFailed(f"aria2c RPC failed ({status}, code {err_code}): {err_msg}")

                await asyncio.sleep(0.25)

        except asyncio.CancelledError:
            if gid and self.client:
                try:
                    await self.client.forceRemove(gid)
                    await self.client.removeDownloadResult(gid)
                except Exception:
                    pass
            target_path.unlink(missing_ok=True)
            aria2_control_file.unlink(missing_ok=True)
            raise
        except _RpcTaskFailed:
            raise
        except Exception as e:
            logger.warning(f"aria2c RPC error for {target_path.name}: {e}")
            if gid and self.client:
                try:
                    await self.client.forceRemove(gid)
                    await self.client.removeDownloadResult(gid)
                except Exception:
                    pass
            target_path.unlink(missing_ok=True)
            aria2_control_file.unlink(missing_ok=True)
            if gid is not None:
                raise RuntimeError(f"aria2c RPC transfer error: {e}") from e
            # Daemon/websocket died before task submission; allow CLI fallback
            self.client = None
            return False

    async def close(self):
        """Cleanly closes the aioaria2 client and terminates background daemon if started by us."""
        if self.client is not None:
            try:
                await self.client.close()
            except Exception:
                pass
            self.client = None
        if self.proc is not None and self.proc.returncode is None:
            try:
                self.proc.terminate()
                await asyncio.wait_for(self.proc.wait(), timeout=3.0)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
            self.proc = None


aria2_manager = Aria2Manager()
