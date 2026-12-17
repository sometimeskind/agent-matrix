"""The channel: an MCP server that carries a room's messages into a live session and back.

Claude Code loads it with `--dangerously-load-development-channels server:agent-matrix`.
It must be served on the handshake-era protocol (`serve_loop`): under `Server.run` the SDK
answers Claude Code's `server/discover` probe, negotiates 2026-07-28, and Claude Code then
skips the channel ("server did not declare claude/channel capability", homelab#3251).

What it carries:
- the daemon's `message` into the session as `notifications/claude/channel`;
- the session's `reply` tool calls out to the daemon;
- every permission prompt (`notifications/claude/channel/permission_request`, with its
  five-letter `request_id`) out to the daemon, and the daemon's `allow` or `deny` back.

The terminal prompt stays up while a request waits, and the first answer wins. An
unreachable daemon means no answer from here, never a decision.
"""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable
from importlib.metadata import PackageNotFoundError, version
from typing import Any

import anyio
import mcp_types as types
from anyio.abc import SocketStream
from anyio.streams.buffered import BufferedByteReceiveStream
from mcp.server.connection import Connection
from mcp.server.context import ServerRequestContext
from mcp.server.lowlevel import Server
from mcp.server.runner import serve_loop
from mcp.server.stdio import stdio_server
from pydantic import ConfigDict

from agent_matrix.protocol import (
    MAX_FRAME,
    Frame,
    Identity,
    IdentityError,
    ProtocolError,
    decode,
    encode,
)

NAME = "agent-matrix"

CHANNEL = "notifications/claude/channel"
PERMISSION_REQUEST = "notifications/claude/channel/permission_request"
PERMISSION = "notifications/claude/channel/permission"

EXPERIMENTAL: dict[str, dict[str, Any]] = {"claude/channel": {}, "claude/channel/permission": {}}

INSTRUCTIONS = (
    'Messages from the operator\'s Matrix room arrive as <channel source="agent-matrix" '
    'chat_id="..." user="...">. The operator reads only what the reply tool sends: answer '
    "every such message with reply, passing its chat_id. Text you write in the terminal "
    "does not reach the room."
)

REPLY_TOOL = types.Tool(
    name="reply",
    description="Send a message to the operator's Matrix room. The only way your answer "
    "reaches them.",
    input_schema={
        "type": "object",
        "properties": {
            "chat_id": {"type": "string", "description": "the chat_id of the message"},
            "text": {"type": "string", "description": "the message, in Markdown"},
        },
        "required": ["text"],
    },
)

# The reply tool's name as Claude Code's permission requests and --allowedTools give it.
REPLY_TOOL_ID = f"mcp__{NAME}__reply"

# A permission request older than this isn't sent again after a reconnect: its turn is over.
REPLAY_WINDOW = 600.0
# How long to wait before trying again after the daemon refused the room's token.
REFUSED_WAIT = 30.0

log = logging.getLogger("agent_matrix.channel")


class PermissionRequestParams(types.NotificationParams):
    # Claude Code sends these fields in snake_case; the SDK's models alias theirs to camelCase.
    model_config = ConfigDict(extra="allow", alias_generator=None)

    request_id: str
    tool_name: str = ""
    description: str = ""
    input_preview: str = ""


def _version() -> str:
    try:
        return version("agent-matrix")
    except PackageNotFoundError:
        return "0"


class Channel:
    def __init__(
        self,
        identity: Identity,
        *,
        retry: float = 0.5,
        retry_max: float = 4.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.identity = identity
        self.retry = retry
        self.retry_max = retry_max
        self.clock = clock
        self.connected = anyio.Event()
        self._mcp: Connection | None = None
        self._early: list[tuple[str, dict[str, Any]]] = []
        self._stream: SocketStream | None = None
        self._send_lock = anyio.Lock()
        # request_id -> (when it arrived, the frame sent for it)
        self._open: dict[str, tuple[float, Frame]] = {}

        self.server: Server[Any] = Server(
            NAME,
            version=_version(),
            instructions=INSTRUCTIONS,
            on_list_tools=self._list_tools,
            on_call_tool=self._call_tool,
        )
        self.server.add_notification_handler(
            "notifications/initialized", types.NotificationParams, self._on_initialized
        )
        self.server.add_notification_handler(
            PERMISSION_REQUEST, PermissionRequestParams, self._on_permission_request
        )

    def init_options(self) -> Any:
        return self.server.create_initialization_options(experimental_capabilities=EXPERIMENTAL)

    # The session's side.

    async def _list_tools(
        self, ctx: ServerRequestContext[Any], params: types.PaginatedRequestParams | None
    ) -> types.ListToolsResult:
        return types.ListToolsResult(tools=[REPLY_TOOL])

    async def _call_tool(
        self, ctx: ServerRequestContext[Any], params: types.CallToolRequestParams
    ) -> types.CallToolResult:
        args = params.arguments or {}
        text = args.get("text")
        if params.name != "reply" or not isinstance(text, str) or not text:
            return _tool_result("reply takes a non-empty text", error=True)
        chat_id = args.get("chat_id")
        frame: Frame = {"type": "reply", "text": text}
        if isinstance(chat_id, str) and chat_id:
            frame["chat_id"] = chat_id
        if await self._send(frame):
            return _tool_result("sent")
        return _tool_result(
            "not sent: the room's daemon is unreachable. The operator has not seen this.",
            error=True,
        )

    async def _on_initialized(
        self, ctx: ServerRequestContext[Any], params: types.NotificationParams
    ) -> None:
        # ServerSession has no public handle on its connection, and a channel notification
        # goes out with no request to hang it on (homelab#3251's spike used the same handle).
        self._mcp = ctx.session._connection  # pyright: ignore[reportPrivateUsage]
        early, self._early = self._early, []
        for method, p in early:
            await self._mcp.notify(method, p)

    async def _on_permission_request(
        self, ctx: ServerRequestContext[Any], params: PermissionRequestParams
    ) -> None:
        if params.tool_name == REPLY_TOOL_ID:
            # The channel's own reply only writes to the room this session serves. Plan mode
            # asks for it even under --allowedTools, so the channel settles it here.
            await self._to_session(
                PERMISSION, {"request_id": params.request_id, "behavior": "allow"}
            )
            return
        frame: Frame = {
            "type": "permission_request",
            "request_id": params.request_id,
            "tool_name": params.tool_name,
            "description": params.description,
            "input_preview": params.input_preview,
        }
        self._open[params.request_id] = (self.clock(), frame)
        if not await self._send(frame):
            log.warning("permission request %s: daemon unreachable", params.request_id)

    async def _to_session(self, method: str, params: dict[str, Any]) -> None:
        if self._mcp is None:
            self._early.append((method, params))
        else:
            await self._mcp.notify(method, params)

    # The daemon's side.

    async def _send(self, frame: Frame) -> bool:
        stream = self._stream
        if stream is None:
            return False
        try:
            async with self._send_lock:
                await stream.send(encode(frame))
        except (OSError, anyio.BrokenResourceError, anyio.ClosedResourceError) as e:
            log.warning("send to daemon failed: %s", e)
            return False
        return True

    async def _from_daemon(self, frame: Frame) -> None:
        kind = frame["type"]
        if kind == "message":
            text = frame.get("text")
            if not isinstance(text, str) or not text:
                log.warning("message without text")
                return
            meta = {"chat_id": str(frame.get("chat_id", "room")), "user": "operator"}
            if isinstance(frame.get("user"), str):
                meta["user"] = frame["user"]
            await self._to_session(CHANNEL, {"content": text, "meta": meta})
        elif kind == "permission":
            request_id, behavior = frame.get("request_id"), frame.get("behavior")
            if not isinstance(request_id, str) or behavior not in ("allow", "deny"):
                log.warning("permission frame without request_id or behavior")
                return
            self._open.pop(request_id, None)
            await self._to_session(PERMISSION, {"request_id": request_id, "behavior": behavior})
        else:
            log.info("ignored a %s frame", kind)

    async def _replay(self) -> None:
        now = self.clock()
        for request_id, (at, frame) in list(self._open.items()):
            if now - at > REPLAY_WINDOW:
                del self._open[request_id]
            else:
                await self._send({**frame, "replay": True})

    async def link(self) -> None:
        """Hold the connection to the daemon, reconnecting on its own, for as long as it runs."""
        delay = self.retry
        while True:
            try:
                stream = await anyio.connect_unix(self.identity.socket)
            except OSError:
                await anyio.sleep(delay)
                delay = min(delay * 2, self.retry_max)
                continue
            wait = delay
            try:
                reader = BufferedByteReceiveStream(stream)
                await stream.send(encode(self.identity.hello("channel")))
                answer = decode(await reader.receive_until(b"\n", MAX_FRAME))
                if answer["type"] != "welcome":
                    log.error(
                        "daemon refused room %s: %s", self.identity.room, answer.get("reason")
                    )
                    wait = REFUSED_WAIT
                    continue
                log.info("connected to the daemon for room %s", self.identity.room)
                self._stream = stream
                self.connected.set()
                delay = self.retry
                wait = delay
                await self._replay()
                while True:
                    await self._from_daemon(decode(await reader.receive_until(b"\n", MAX_FRAME)))
            except (
                OSError,
                anyio.EndOfStream,
                anyio.IncompleteRead,
                anyio.DelimiterNotFound,
                anyio.BrokenResourceError,
                anyio.ClosedResourceError,
                ProtocolError,
            ) as e:
                log.warning("daemon link lost: %r", e)
            finally:
                self._stream = None
                self.connected = anyio.Event()
                await stream.aclose()
            await anyio.sleep(wait)


def _tool_result(text: str, *, error: bool = False) -> types.CallToolResult:
    return types.CallToolResult(content=[types.TextContent(type="text", text=text)], is_error=error)


async def serve(channel: Channel) -> None:
    async with anyio.create_task_group() as tg:
        tg.start_soon(channel.link)
        async with (
            stdio_server() as (read, write),
            channel.server.lifespan(channel.server) as state,
        ):
            await serve_loop(
                channel.server,
                read,
                write,
                lifespan_state=state,
                init_options=channel.init_options(),
            )
        tg.cancel_scope.cancel()


def main() -> None:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(name)s: %(message)s")
    try:
        identity = Identity.from_env()
    except IdentityError as e:
        print(f"agent-matrix-channel: {e}", file=sys.stderr)
        sys.exit(2)
    anyio.run(serve, Channel(identity))


if __name__ == "__main__":
    main()
