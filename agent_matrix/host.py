"""The session host: how the daemon starts, stops, reads and lists rooms' sessions.

`RoomSessionHost` runs homelab's `room-session` (ucore/rooms/room-session.py), whose session
calls use only podman, so from the daemon's container they go through the libpod socket
(CONTAINER_HOST). The tests use a fake with the same interface.
"""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Protocol, cast

START_TIMEOUT = 300.0
CALL_TIMEOUT = 30.0
# room-brief ends its two reads after 35 s together at the latest.
BRIEF_TIMEOUT = 45.0
# room-session ends its own check after 40 s at the latest.
CHECK_TIMEOUT = 60.0
# A question to the lobby's agent, which waits for a model.
ASK_TIMEOUT = 180.0
# A pull request's state, read from GitHub inside the room.
PR_TIMEOUT = 60.0
# The queue's two reads; room-session ends each after 50 s at the latest.
QUEUE_TIMEOUT = 60.0
# room-session's exit code for a repo GitHub says isn't there; 1 is a check that failed.
NOT_FOUND_EXIT = 4
# Its exit code for a session that may not start now; 1 is a state that could not be read.
HELD_EXIT = 4


class HostError(Exception):
    """A call failed; the message is the host's own, fit to show in the room."""


class RepoNotFound(HostError):
    """The repo doesn't exist, or the rooms' GitHub login can't see it."""


@dataclass(frozen=True)
class HostRoom:
    room: str
    # The pod runs. A room whose pod is gone but whose volume stays is listed as not running.
    running: bool


@dataclass(frozen=True)
class LobbyAnswer:
    """What the lobby's agent said; it has a text, a command or both."""

    text: str
    # The lobby command it proposes, not checked against the grammar; None when there is none.
    command: str | None = None


@dataclass(frozen=True)
class PullState:
    """What the daemon knows of a pull request: these fields, and no text someone wrote."""

    state: Literal["open", "merged", "closed"]
    # The head commit's full SHA.
    head: str
    # Of all checks on the head commit: pending until every one has finished.
    checks: Literal["pending", "passed", "failed"]


@dataclass(frozen=True)
class QueueItem:
    """An open `session` item of the board that a room can be made for now."""

    id: str
    created: float
    # The issue it is on, if it is on one.
    repo: str | None
    issue: int | None
    summary: str
    prompt: str


class SessionHost(Protocol):
    async def check_repo(self, repo: str) -> None:
        """Return if a room could clone the repo. RepoNotFound if it is definitely not there,
        any other HostError if that could not be found out."""
        ...

    async def start(self, room: str, repo: str, harness: str, issue: int | None) -> None: ...

    async def brief(self, room: str) -> str:
        """The running room's introduction as Markdown; empty when there is nothing to say."""
        ...

    async def pr_state(self, room: str, repo: str, number: int) -> PullState:
        """A pull request's state, read inside the running room with the room's GitHub login."""
        ...

    async def stop(self, room: str) -> None: ...

    async def keys(self, room: str, *keys: str) -> None: ...

    async def screen(self, room: str) -> str: ...

    async def alive(self, room: str) -> bool: ...

    async def list(self) -> dict[str, HostRoom]: ...

    async def ask_lobby(self, message: str, rooms: str) -> LobbyAnswer:
        """The lobby agent's answer to a message, given the room list. The HostError of a call
        that failed is logged, so it holds nothing of what was asked or answered."""
        ...

    async def session_items(self) -> list[QueueItem]:
        """The board's open `session` items that are not deferred and wait on no other."""
        ...

    async def may_start(self) -> str | None:
        """Why no item may be started now, None when one may. A HostError when that can't be
        found out."""
        ...

    def available_mb(self) -> int: ...


def meminfo_available_mb(path: Path = Path("/proc/meminfo")) -> int:
    """MemAvailable, which a container reads from the host's own /proc/meminfo."""
    for line in path.read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) // 1024
    raise HostError(f"no MemAvailable in {path}")


def _lobby_answer(out: str) -> LobbyAnswer:
    """Read what `ask-lobby` printed. A blank command is none."""
    bad = HostError("room-session ask-lobby: the output isn't an answer")
    try:
        data: Any = json.loads(out)
    except (ValueError, RecursionError):
        raise bad from None
    if not isinstance(data, dict):
        raise bad
    fields = cast(dict[str, Any], data)
    text, command = fields.get("answer"), fields.get("command")
    if not isinstance(text, str) or not (command is None or isinstance(command, str)):
        raise bad
    text, command = text.strip(), (command or "").strip() or None
    if not text and command is None:
        raise HostError("room-session ask-lobby: the answer is empty")
    return LobbyAnswer(text, command)


def _pull_state(out: str) -> PullState:
    """Read what `pr-state` printed: the three fields, checked. Any other field is dropped."""
    bad = HostError("room-session pr-state: the output isn't a pull request's state")
    try:
        fields = cast(dict[str, Any], json.loads(out))
        state, head, checks = fields["state"], fields["head"], fields["checks"]
    except (ValueError, RecursionError, TypeError, KeyError):
        raise bad from None
    if state not in ("open", "merged", "closed") or checks not in ("pending", "passed", "failed"):
        raise bad
    if not isinstance(head, str) or not re.fullmatch(r"[0-9a-f]{40}", head):
        raise bad
    return PullState(state, head, checks)


def _queue_items(out: str) -> list[QueueItem]:
    """Read what `session-items` printed."""
    try:
        items: list[QueueItem] = []
        for row in cast(list[dict[str, Any]], json.loads(out)):
            ticket: dict[str, Any] = row["ticket"] or {}
            repo, issue = ticket.get("repo"), ticket.get("number")
            on_issue = isinstance(repo, str) and type(issue) is int
            item_id, prompt = row["id"], row["prompt"]
            if not isinstance(prompt, str) or not re.fullmatch(r"[a-z0-9]{8}", item_id):
                raise ValueError
            created = datetime.fromisoformat(row["created"]).timestamp()
            where = (repo, issue) if on_issue else (None, None)
            items.append(QueueItem(item_id, created, *where, str(row["summary"]), prompt))
    except (ValueError, RecursionError, TypeError, KeyError, AttributeError):
        raise HostError("room-session session-items: the output isn't a list of items") from None
    return items


@dataclass
class RoomSessionHost:
    command: str = "room-session"

    async def _run(
        self, *args: str, timeout: float = CALL_TIMEOUT, stdin: bytes | None = None
    ) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            self.command,
            *args,
            stdin=asyncio.subprocess.DEVNULL if stdin is None else asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(stdin), timeout)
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

    async def check_repo(self, repo: str) -> None:
        code, out, err = await self._run("check-repo", repo, timeout=CHECK_TIMEOUT)
        if code == 0:
            return
        what = err.strip() or out.strip() or f"room-session check-repo: exit {code}"
        raise RepoNotFound(what) if code == NOT_FOUND_EXIT else HostError(what)

    async def start(self, room: str, repo: str, harness: str, issue: int | None) -> None:
        # The issue reaches the session's prompt (homelab's room-entry), so a room made for one
        # knows what it is for.
        extra = ("--issue", str(issue)) if issue is not None else ()
        await self._call(
            "start", room, "--repo", repo, "--harness", harness, *extra, timeout=START_TIMEOUT
        )

    async def brief(self, room: str) -> str:
        return (await self._call("brief", room, timeout=BRIEF_TIMEOUT)).strip()

    async def pr_state(self, room: str, repo: str, number: int) -> PullState:
        out = await self._call("pr-state", room, repo, str(number), timeout=PR_TIMEOUT)
        return _pull_state(out)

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

    async def ask_lobby(self, message: str, rooms: str) -> LobbyAnswer:
        # On stdin: an argument can be read in the process list. Its stderr stays out of the
        # error, since it may repeat the message.
        asked = json.dumps({"message": message, "rooms": rooms}).encode()
        code, out, _ = await self._run("ask-lobby", timeout=ASK_TIMEOUT, stdin=asked)
        if code != 0:
            raise HostError(f"room-session ask-lobby: exit {code}")
        return _lobby_answer(out)

    async def session_items(self) -> list[QueueItem]:
        return _queue_items(await self._call("session-items", timeout=QUEUE_TIMEOUT))

    async def may_start(self) -> str | None:
        code, _, err = await self._run("may-start", timeout=QUEUE_TIMEOUT)
        if code == 0:
            return None
        what = err.strip().removeprefix("room-session: ") or f"room-session may-start: exit {code}"
        if code == HELD_EXIT:
            return what
        raise HostError(what)

    def available_mb(self) -> int:
        return meminfo_available_mb()
