from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
import tempfile
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest

from agent_matrix.protocol import ENV_ROOM, ENV_SOCKET, ENV_TOKEN_FILE
from agent_matrix.stub import Stub, make_token

ROOM = "room-1"


@pytest.fixture
def short_dir() -> Iterator[Path]:
    """A directory short enough for a unix socket path (108 bytes)."""
    d = tempfile.mkdtemp(prefix="am-")
    if len(d) > 60:
        shutil.rmtree(d)
        d = tempfile.mkdtemp(prefix="am-", dir="/tmp")
    yield Path(d)
    shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def token_file(short_dir: Path) -> Path:
    path = short_dir / "token"
    make_token(path)
    return path


@pytest.fixture
def env(short_dir: Path, token_file: Path) -> dict[str, str]:
    return {
        **os.environ,
        ENV_SOCKET: str(short_dir / "d.sock"),
        ENV_ROOM: ROOM,
        ENV_TOKEN_FILE: str(token_file),
    }


@pytest.fixture
async def stub(env: dict[str, str], token_file: Path) -> AsyncIterator[Stub]:
    s = Stub(env[ENV_SOCKET], rooms={ROOM: token_file.read_text().strip()})
    await s.start()
    yield s
    await s.stop()


class McpClient:
    """Just enough of an MCP client, on stdio, to drive the channel as Claude Code does."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self.notifications: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._responses: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._next = 0
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        assert self.proc.stdout is not None
        while line := await self.proc.stdout.readline():
            msg = json.loads(line)
            if "id" in msg and ("result" in msg or "error" in msg):
                self._responses.pop(msg["id"]).set_result(msg)
            elif "id" not in msg:
                await self.notifications.put(msg)

    async def _write(self, msg: dict[str, Any]) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(msg).encode() + b"\n")
        await self.proc.stdin.drain()

    async def request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self._next += 1
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._responses[self._next] = fut
        msg: dict[str, Any] = {"jsonrpc": "2.0", "id": self._next, "method": method}
        if params is not None:
            msg["params"] = params
        await self._write(msg)
        return await asyncio.wait_for(fut, 10)

    async def notify(self, method: str, params: dict[str, Any] | None = None) -> None:
        msg: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        await self._write(msg)

    async def notification(self, method: str, timeout: float = 10.0) -> dict[str, Any]:
        async with asyncio.timeout(timeout):
            while True:
                n = await self.notifications.get()
                if n["method"] == method:
                    return n

    async def initialize(self) -> dict[str, Any]:
        result = await self.request(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {"experimental": {"claude/channel": {}}},
                "clientInfo": {"name": "test", "version": "0"},
            },
        )
        await self.notify("notifications/initialized")
        return result

    async def close(self) -> None:
        if self.proc.returncode is None:
            self.proc.terminate()
            await self.proc.wait()
        self._reader.cancel()


@pytest.fixture
async def start_channel(env: dict[str, str]) -> AsyncIterator[Any]:
    clients: list[McpClient] = []

    async def start(**overrides: str) -> McpClient:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "agent_matrix.channel",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            env={**env, **overrides},
        )
        client = McpClient(proc)
        clients.append(client)
        return client

    yield start
    for c in clients:
        await c.close()


class Clock:
    """A wall clock the tests move by hand."""

    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()
