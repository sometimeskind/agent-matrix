"""The session host: how the daemon starts, stops, reads and lists rooms' sessions.

`RoomSessionHost` runs homelab's `room-session` (ucore/rooms/room-session.py), whose session
calls use only podman, so from the daemon's container they go through the libpod socket
(CONTAINER_HOST). The tests use a fake with the same interface.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

START_TIMEOUT = 300.0
CALL_TIMEOUT = 30.0


class HostError(Exception):
    """A call failed; the message is the host's own, fit to show in the room."""


@dataclass(frozen=True)
class HostRoom:
    room: str
    # The pod runs. A room whose pod is gone but whose volume stays is listed as not running.
    running: bool


class SessionHost(Protocol):
    async def start(self, room: str, repo: str, harness: str, issue: int | None) -> None: ...

    async def stop(self, room: str) -> None: ...

    async def keys(self, room: str, *keys: str) -> None: ...

    async def screen(self, room: str) -> str: ...

    async def alive(self, room: str) -> bool: ...

    async def list(self) -> dict[str, HostRoom]: ...

    def available_mb(self) -> int: ...


def meminfo_available_mb(path: Path = Path("/proc/meminfo")) -> int:
    """MemAvailable, which a container reads from the host's own /proc/meminfo."""
    for line in path.read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) // 1024
    raise HostError(f"no MemAvailable in {path}")


@dataclass
class RoomSessionHost:
    command: str = "room-session"

    async def _run(self, *args: str, timeout: float = CALL_TIMEOUT) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            self.command,
            *args,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise HostError(f"room-session {args[0]}: no answer after {timeout:g}s") from None
        assert proc.returncode is not None
        return proc.returncode, out.decode(errors="replace"), err.decode(errors="replace")

    async def _call(self, *args: str, timeout: float = CALL_TIMEOUT) -> str:
        code, out, err = await self._run(*args, timeout=timeout)
        if code != 0:
            raise HostError(err.strip() or out.strip() or f"room-session {args[0]}: exit {code}")
        return out

    async def start(self, room: str, repo: str, harness: str, issue: int | None) -> None:
        # The issue reaches the session's prompt (homelab's room-entry), so a room made for one
        # knows what it is for.
        extra = ("--issue", str(issue)) if issue is not None else ()
        await self._call(
            "start", room, "--repo", repo, "--harness", harness, *extra, timeout=START_TIMEOUT
        )

    async def stop(self, room: str) -> None:
        await self._call("stop", room, timeout=60)

    async def keys(self, room: str, *keys: str) -> None:
        await self._call("key", room, *keys)

    async def screen(self, room: str) -> str:
        return await self._call("screen", room)

    async def alive(self, room: str) -> bool:
        code, _, _ = await self._run("alive", room)
        return code == 0

    async def list(self) -> dict[str, HostRoom]:
        rows: list[dict[str, Any]] = json.loads(await self._call("list", "--json") or "[]")
        return {
            str(r["room"]): HostRoom(str(r["room"]), r.get("state") == "running")
            for r in rows
            if r.get("room")
        }

    def available_mb(self) -> int:
        return meminfo_available_mb()
