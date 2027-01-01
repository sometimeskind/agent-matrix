"""The daemon's volume: a directory per room, and the room map.

    <root>/state.json           the rooms the daemon made, their watches and board items, and the
                                chat side's keys
    <root>/rooms/<room>/token   the room's token, made once with the room
    <root>/rooms/<room>/daemon.sock

A room's pod mounts its own `rooms/<room>` directory, read-only, at `/rooms/<room>/agent-matrix`
(a subPath of this volume): the session reads its token and connects to the socket there, and
can neither change the token nor plant a symlink in the daemon's directory. The daemon's mounts
never change, so a room made while it runs needs no restart. Nothing here is a secret the room
doesn't already hold, except other rooms' tokens, which no room can see.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

# A unix socket's path, terminator included, fits in 108 bytes.
MAX_SOCKET_PATH = 107
STATE_VERSION = 1


class StoreError(Exception):
    pass


@dataclass
class RoomRecord:
    name: str
    repo: str
    issue: int | None
    harness: str
    created: float = field(default_factory=time.time)
    # The last message in either direction, or the last event of a watched pull request: the
    # 24-hour idle limit counts from it.
    last_message: float = field(default_factory=time.time)


@dataclass
class Watch:
    """A pull request a room's session asked to be told about."""

    repo: str
    number: int
    # The head commit whose finished checks the session was told of; empty before the first.
    told: str = ""
    # The room was told that it can't be read. A read that works clears it.
    unreadable: bool = False


@dataclass
class Auto:
    """The board item that the daemon made a room for."""

    item: str
    # The item's prompt reached the session.
    prompted: bool = False


@dataclass
class Store:
    root: Path
    rooms: dict[str, RoomRecord] = field(default_factory=dict[str, RoomRecord])
    # Each room's watches, by its name. In state.json they are beside the rooms, not in them: a
    # daemon from before them reads the file too, and fails on a room's key it doesn't know.
    watches: dict[str, list[Watch]] = field(default_factory=dict[str, list[Watch]])
    # The rooms made for a board item, by name; beside the rooms for the same reason.
    autos: dict[str, Auto] = field(default_factory=dict[str, Auto])
    # Every item that was started or given up, kept when its room is gone: each is started once.
    started: list[str] = field(default_factory=list[str])
    # The operator switched the queue off.
    auto_off: bool = False
    # The chat side's own keys (the lobby's and the Space's Matrix IDs, a room's Matrix ID).
    meta: dict[str, str] = field(default_factory=dict[str, str])

    @property
    def state_file(self) -> Path:
        return self.root / "state.json"

    def room_dir(self, room: str) -> Path:
        return self.root / "rooms" / room

    def socket_path(self, room: str) -> Path:
        path = self.room_dir(room) / "daemon.sock"
        if len(str(path).encode()) > MAX_SOCKET_PATH:
            raise StoreError(f"socket path {path} is longer than {MAX_SOCKET_PATH} bytes")
        return path

    @classmethod
    def load(cls, root: Path) -> Store:
        store = cls(root)
        (root / "rooms").mkdir(parents=True, exist_ok=True)
        if store.state_file.exists():
            data: dict[str, Any] = json.loads(store.state_file.read_text())
            if data.get("version") != STATE_VERSION:
                raise StoreError(f"{store.state_file}: version {data.get('version')!r}")
            store.rooms = {n: RoomRecord(**r) for n, r in data.get("rooms", {}).items()}
            store.watches = {
                n: [Watch(**w) for w in ws] for n, ws in data.get("watches", {}).items()
            }
            store.autos = {n: Auto(**a) for n, a in data.get("autos", {}).items()}
            store.started = list(data.get("started", []))
            store.auto_off = data.get("auto_off", False)
            store.meta = dict(data.get("meta", {}))
        return store

    def save(self) -> None:
        data = {
            "version": STATE_VERSION,
            "rooms": {n: asdict(r) for n, r in sorted(self.rooms.items())},
            "watches": {n: [asdict(w) for w in ws] for n, ws in sorted(self.watches.items()) if ws},
            "autos": {n: asdict(a) for n, a in sorted(self.autos.items())},
            "started": self.started,
            "auto_off": self.auto_off,
            "meta": dict(sorted(self.meta.items())),
        }
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n")
        tmp.replace(self.state_file)

    def add(self, record: RoomRecord) -> str:
        """Record a new room and make its directory and token; returns the token."""
        if record.name in self.rooms:
            raise StoreError(f"room {record.name} exists")
        self.socket_path(record.name)  # fails early on a name too long for the socket
        d = self.room_dir(record.name)
        d.mkdir(mode=0o700, parents=True, exist_ok=True)
        token = self._make_token(d / "token")
        self.rooms[record.name] = record
        self.save()
        return token

    def token(self, room: str) -> str | None:
        try:
            return (self.room_dir(room) / "token").read_text().strip() or None
        except OSError:
            return None

    def forget(self, room: str) -> None:
        self.rooms.pop(room, None)
        self.watches.pop(room, None)
        self.autos.pop(room, None)
        for key in [k for k in self.meta if k.startswith(f"room:{room}:")]:
            del self.meta[key]
        shutil.rmtree(self.room_dir(room), ignore_errors=True)
        self.save()

    def touch(self, room: str, at: float | None = None) -> None:
        record = self.rooms.get(room)
        if record is not None:
            record.last_message = time.time() if at is None else at
            self.save()

    @staticmethod
    def _make_token(path: Path) -> str:
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            # A room made again by name after a crash between the token and the state: keep it,
            # since a session started then may already hold it.
            token = path.read_text().strip()
            if token:
                return token
            path.unlink()
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        token = secrets.token_urlsafe(32)
        with os.fdopen(fd, "w") as f:
            f.write(token + "\n")
        return token
