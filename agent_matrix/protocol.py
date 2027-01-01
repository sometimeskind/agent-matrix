"""The wire between a room's session and the lobby daemon.

One JSON object per line over a unix socket. A process opens with a `hello` that names its
room and carries the room's token; the daemon answers `welcome` or `refused`. After that:

- the channel holds one long-lived connection: the daemon sends `message`, `notice`, `board`,
  `queue`, `permission` and `watch_answer`, the channel sends `reply`, `permission_request` and
  `watch_pr`;
- each hook call opens its own connection, sends one frame and, for a question or a plan,
  waits for one answer.

Session identity: the daemon makes a random token for each room when it makes the room, and
the room's pod gets it as a file. The token, not the socket or the peer's uid (every rootless
container runs as the same user), is what proves the room. The daemon keeps the tokens on its
own volume, so a restart keeps every live room's token valid: the channel reconnects and the
next hook call gets through.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

VERSION = 1

ENV_SOCKET = "AGENT_MATRIX_SOCKET"
ENV_ROOM = "AGENT_MATRIX_ROOM"
ENV_TOKEN_FILE = "AGENT_MATRIX_TOKEN_FILE"

# A frame longer than this is refused: the largest honest one is a reply of a few pages.
MAX_FRAME = 1024 * 1024

Frame = dict[str, Any]


class ProtocolError(Exception):
    """A frame that isn't one JSON object on one line, or is too long."""


class IdentityError(Exception):
    """The process wasn't started as part of a room: its environment lacks the room."""


@dataclass(frozen=True)
class Identity:
    room: str
    token: str
    socket: str

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Identity:
        env = dict(os.environ) if env is None else env
        missing = [k for k in (ENV_SOCKET, ENV_ROOM, ENV_TOKEN_FILE) if not env.get(k)]
        if missing:
            raise IdentityError(f"not set: {', '.join(missing)}")
        try:
            token = Path(env[ENV_TOKEN_FILE]).read_text().strip()
        except OSError as e:
            raise IdentityError(f"{ENV_TOKEN_FILE}: {e.strerror}") from e
        if not token:
            raise IdentityError(f"{ENV_TOKEN_FILE} is empty")
        return cls(room=env[ENV_ROOM], token=token, socket=env[ENV_SOCKET])

    def hello(self, role: str) -> Frame:
        return {
            "type": "hello",
            "v": VERSION,
            "role": role,
            "room": self.room,
            "token": self.token,
            "pid": os.getpid(),
        }


def encode(frame: Frame) -> bytes:
    data = json.dumps(frame, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"
    if len(data) > MAX_FRAME:
        raise ProtocolError(f"frame of {len(data)} bytes")
    return data


def decode(line: bytes) -> Frame:
    if len(line) > MAX_FRAME:
        raise ProtocolError(f"frame of {len(line)} bytes")
    try:
        frame = json.loads(line)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ProtocolError(f"not JSON: {e}") from e
    if not isinstance(frame, dict) or not isinstance(frame.get("type"), str):  # pyright: ignore[reportUnknownMemberType]
        raise ProtocolError("not an object with a type")
    return frame  # pyright: ignore[reportUnknownVariableType]
