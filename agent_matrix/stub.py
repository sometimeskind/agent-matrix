"""A stub daemon: the daemon's side of the protocol, with no Matrix behind it.

The tests run it in-process; the live checks on pilot run it as `agent-matrix-stub serve`
and drive it through its control socket with `agent-matrix-stub ctl`. Chunk 8's lobby
daemon implements the same side for real.

Every frame a room's processes send is recorded as an event. A question or a plan waits
until it is answered through the control API, or until its hook goes away.
"""

from __future__ import annotations

import argparse
import asyncio
import hmac
import json
import os
import secrets
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agent_matrix.protocol import MAX_FRAME, VERSION, Frame, ProtocolError, decode, encode


def make_token(path: Path) -> str:
    """The room's token, made on first use as the daemon does when it makes a room."""
    if not path.exists():
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(secrets.token_urlsafe(32) + "\n")
    return path.read_text().strip()


@dataclass
class Pending:
    room: str
    frame: Frame
    writer: asyncio.StreamWriter


@dataclass
class Stub:
    socket: str
    rooms: dict[str, str] = field(default_factory=dict[str, str])
    events: list[Frame] = field(default_factory=list[Frame])
    log: Callable[[Frame], None] | None = None
    # What every watch_pr is answered with. The stub reads no pull request.
    watch_answer: Frame = field(default_factory=lambda: {"ok": True, "text": "Watching it."})

    def __post_init__(self) -> None:
        self._channels: dict[str, asyncio.StreamWriter] = {}
        self._pending: list[Pending] = []
        self._changed = asyncio.Condition()
        self._server: asyncio.Server | None = None

    async def start(self) -> None:
        if os.path.exists(self.socket):
            os.unlink(self.socket)
        self._server = await asyncio.start_unix_server(
            self._serve, self.socket, limit=MAX_FRAME + 1
        )
        os.chmod(self.socket, 0o600)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            for w in [*self._channels.values(), *(p.writer for p in self._pending)]:
                w.close()
            await self._server.wait_closed()
            self._server = None
        self._channels.clear()
        self._pending.clear()

    async def _record(self, room: str, frame: Frame) -> None:
        event = {"at": round(time.time(), 3), "room": room, **frame}
        event.pop("token", None)
        self.events.append(event)
        if self.log is not None:
            self.log(event)
        async with self._changed:
            self._changed.notify_all()

    async def wait_for(self, pred: Callable[[Frame], bool], timeout: float = 10.0) -> Frame:
        """The first event, past or future, that pred accepts."""
        async with asyncio.timeout(timeout):
            async with self._changed:
                seen = 0
                while True:
                    for e in self.events[seen:]:
                        if pred(e):
                            return e
                    seen = len(self.events)
                    await self._changed.wait()

    def channel_connected(self, room: str) -> bool:
        return room in self._channels

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        room = None
        try:
            hello = decode(await reader.readline())
            room = hello.get("room")
            expected = self.rooms.get(room) if isinstance(room, str) else None
            token = hello.get("token")
            if (
                hello["type"] != "hello"
                or hello.get("v") != VERSION
                or expected is None
                or not isinstance(token, str)
                or not hmac.compare_digest(token.encode(), expected.encode())
            ):
                writer.write(encode({"type": "refused", "reason": "unknown room or token"}))
                await writer.drain()
                await self._record(str(room), {"type": "refused", "role": hello.get("role")})
                return
            assert isinstance(room, str)
            writer.write(encode({"type": "welcome"}))
            await writer.drain()
            role = hello.get("role")
            await self._record(room, {"type": "connected", "role": role, "pid": hello.get("pid")})
            if role == "channel":
                await self._serve_channel(room, reader, writer)
            else:
                await self._serve_hook(room, reader, writer)
        except (ProtocolError, ConnectionError, asyncio.IncompleteReadError, ValueError):
            pass
        finally:
            writer.close()

    async def _serve_channel(
        self, room: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        old = self._channels.get(room)
        if old is not None:
            old.close()
        self._channels[room] = writer
        try:
            while line := await reader.readline():
                frame = decode(line)
                await self._record(room, frame)
                if frame["type"] == "watch_pr":
                    answer = {"type": "watch_answer", "id": frame.get("id"), **self.watch_answer}
                    await self._to_channel(room, answer)
        finally:
            if self._channels.get(room) is writer:
                del self._channels[room]
            await self._record(room, {"type": "disconnected", "role": "channel"})

    async def _serve_hook(
        self, room: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        line = await reader.readline()
        if not line:
            return
        frame = decode(line)
        await self._record(room, frame)
        if frame["type"] not in ("question", "plan"):
            return
        pending = Pending(room, frame, writer)
        self._pending.append(pending)
        try:
            await reader.read()  # until the hook goes away, answered or not
        finally:
            if pending in self._pending:
                self._pending.remove(pending)
                await self._record(room, {"type": "abandoned", "of": frame["type"]})

    # The control API: what the daemon does on the room's behalf.

    async def send_message(self, room: str, text: str, chat_id: str = "room") -> bool:
        return await self._to_channel(room, {"type": "message", "text": text, "chat_id": chat_id})

    async def send_notice(self, room: str, text: str, chat_id: str = "room") -> bool:
        return await self._to_channel(room, {"type": "notice", "text": text, "chat_id": chat_id})

    async def send_board(self, room: str, text: str, chat_id: str = "room") -> bool:
        return await self._to_channel(room, {"type": "board", "text": text, "chat_id": chat_id})

    async def send_queue(self, room: str, text: str, chat_id: str = "room") -> bool:
        return await self._to_channel(room, {"type": "queue", "text": text, "chat_id": chat_id})

    async def permission(self, room: str, request_id: str, behavior: str) -> bool:
        frame = {"type": "permission", "request_id": request_id, "behavior": behavior}
        return await self._to_channel(room, frame)

    async def answer(self, room: str, answers: dict[str, str]) -> bool:
        return await self._settle(room, "question", {"type": "answer", "answers": answers})

    async def verdict(self, room: str, behavior: str, message: str = "") -> bool:
        frame: Frame = {"type": "verdict", "behavior": behavior}
        if message:
            frame["message"] = message
        return await self._settle(room, "plan", frame)

    async def _to_channel(self, room: str, frame: Frame) -> bool:
        writer = self._channels.get(room)
        if writer is None:
            return False
        writer.write(encode(frame))
        await writer.drain()
        await self._record(room, {"type": "sent", "frame": frame})
        return True

    async def _settle(self, room: str, kind: str, frame: Frame) -> bool:
        for p in self._pending:
            if p.room == room and p.frame["type"] == kind:
                self._pending.remove(p)
                p.writer.write(encode(frame))
                await p.writer.drain()
                p.writer.close()
                await self._record(room, {"type": "sent", "frame": frame})
                return True
        return False

    async def control(self, cmd: dict[str, Any]) -> Any:
        match cmd.get("cmd"):
            case "send":
                return await self.send_message(cmd["room"], cmd["text"])
            case "notice":
                return await self.send_notice(cmd["room"], cmd["text"])
            case "allow" | "deny":
                return await self.permission(cmd["room"], cmd["request_id"], cmd["cmd"])
            case "answer":
                return await self.answer(cmd["room"], cmd["answers"])
            case "verdict":
                return await self.verdict(cmd["room"], cmd["behavior"], cmd.get("message", ""))
            case "events":
                return self.events[int(cmd.get("since", 0)) :]
            case other:
                raise ValueError(f"unknown command {other!r}")


async def _control_server(stub: Stub, path: str) -> asyncio.Server:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            try:
                result = {"ok": True, "result": await stub.control(json.loads(line))}
            except (KeyError, ValueError, TypeError) as e:
                result = {"ok": False, "error": str(e)}
            writer.write(json.dumps(result).encode() + b"\n")
            await writer.drain()
        finally:
            writer.close()

    if os.path.exists(path):
        os.unlink(path)
    server = await asyncio.start_unix_server(handle, path, limit=MAX_FRAME + 1)
    os.chmod(path, 0o600)
    return server


async def _serve(args: argparse.Namespace) -> None:
    rooms: dict[str, str] = {}
    for spec in args.room:
        name, _, token_file = spec.partition(":")
        rooms[name] = make_token(Path(token_file))
    log_file = open(args.log, "a", buffering=1) if args.log else sys.stdout  # noqa: SIM115

    def log(event: Frame) -> None:
        log_file.write(json.dumps(event, ensure_ascii=False) + "\n")

    stub = Stub(args.socket, rooms=rooms, log=log)
    await stub.start()
    control = await _control_server(stub, args.control)
    print(f"stub: serving {', '.join(rooms)} on {args.socket}", file=sys.stderr, flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        control.close()
        await stub.stop()


def _ctl(args: argparse.Namespace) -> int:
    import socket

    cmd: dict[str, Any] = {"cmd": args.cmd, "room": args.room}
    match args.cmd:
        case "send" | "notice":
            cmd["text"] = " ".join(args.rest)
        case "allow" | "deny":
            cmd["request_id"] = args.rest[0]
        case "answer":
            cmd["answers"] = json.loads(args.rest[0])
        case "verdict":
            cmd["behavior"] = args.rest[0]
            cmd["message"] = " ".join(args.rest[1:])
        case "events":
            cmd["since"] = int(args.rest[0]) if args.rest else 0
        case _:
            pass
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.connect(args.control)
        s.sendall(json.dumps(cmd).encode() + b"\n")
        reply = json.loads(s.makefile("rb").readline())
    print(json.dumps(reply, indent=2, ensure_ascii=False))
    return 0 if reply.get("ok") and reply.get("result") is not False else 1


def main() -> None:
    parser = argparse.ArgumentParser(prog="agent-matrix-stub")
    sub = parser.add_subparsers(dest="mode", required=True)
    serve = sub.add_parser("serve", help="run the stub daemon")
    serve.add_argument("--socket", required=True)
    serve.add_argument("--control", required=True)
    serve.add_argument(
        "--room", action="append", default=[], help="NAME:TOKEN_FILE, made if missing"
    )
    serve.add_argument("--log", help="append events here as JSON lines (default: stdout)")
    ctl = sub.add_parser("ctl", help="drive a running stub")
    ctl.add_argument("--control", required=True)
    commands = ["send", "notice", "allow", "deny", "answer", "verdict", "events"]
    ctl.add_argument("cmd", choices=commands)
    ctl.add_argument("room")
    ctl.add_argument("rest", nargs="*")
    args = parser.parse_args()
    if args.mode == "serve":
        asyncio.run(_serve(args))
    else:
        sys.exit(_ctl(args))


if __name__ == "__main__":
    main()
