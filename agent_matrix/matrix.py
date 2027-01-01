"""The daemon's Matrix side: `@pilot`'s one connection, as the core's `Chat`.

The bot is an application service with no URL (homelab docs/matrix/README.md, The bots): every
request carries the registration's `as_token` and `?user_id=<the bot>`, and the bot polls
`/sync` like any client. It makes its own rooms and invites the operator; nobody else is
invited, except the board's bot to the standing room, and only the operator's messages and
reactions are passed on as such. The board's bot is heard in the standing room only, and its
posts are events (`agent_matrix.board`), never messages.

- **Rooms**: a Space ("Working rooms"), the lobby in it, and a room per session in it. Their IDs
  are kept in the store's `meta`, so a restart finds them again. The standing room, Operations,
  also has an alias, by which the board's bot finds it.
- **Sends** are retried with backoff while Matrix is unreachable or answers 5xx or 429, under
  the same transaction ID, so a retry never posts twice. One room's sends keep their order.
- **Push**: replies, approvals and questions, and the lobby agent's answers and cards, are
  `m.text`; everything else is `m.notice`, which Synapse's default rule
  `.m.rule.suppress_notices` never pushes.
- **Threads**: a room message's `m.thread` root is passed to the core with it, and the core
  names it back for the session's replies, which go in that thread. The lobby has none.
- **Sync**: the operator's events are handled in order within a room, rooms side by side. A
  message older than `max_age` (sent while the daemon was away) is not acted on: the room is
  told to send it again. A post of the board that old wakes no session.
- **The board's posts** are read back from Matrix when the session is to be told of them. Kept in
  `meta`: the sync token up to which it was told, and the IDs of later posts it was told of by
  themselves. No text of theirs is stored.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import quote

import httpx2
from markdown_it import MarkdownIt

from agent_matrix.board import MAX_POSTS, BoardPost, Missed, read_post
from agent_matrix.daemon import LOBBY, OPERATIONS
from agent_matrix.store import RoomRecord, Store

log = logging.getLogger("agent_matrix.matrix")

SPACE_NAME = "Working rooms"
SYNC_TIMEOUT_MS = 30_000
TYPING_TIMEOUT_MS = 30_000
TYPING_REFRESH = 20.0
TYPING_LIMIT = 3 * 3600.0  # a turn's typing never runs longer than this
MAX_AGE = 30 * 60.0
ALLOW_KEYS = ("👍",)
DENY_KEYS = ("👎",)
# The standing room's keys in the store's `meta`.
ROOM_KEY = f"room:{OPERATIONS}:matrix"
MARK_KEY = f"room:{OPERATIONS}:mark"
HANDED_KEY = f"room:{OPERATIONS}:handed"

_md = MarkdownIt("commonmark", {"html": False, "breaks": True}).enable(["table", "strikethrough"])

SYNC_FILTER: dict[str, Any] = {
    "presence": {"types": []},
    "account_data": {"types": []},
    "room": {
        "timeline": {"limit": 50, "types": ["m.room.message", "m.reaction"]},
        "state": {"types": [], "lazy_load_members": True},
        "ephemeral": {"types": []},
        "account_data": {"types": []},
    },
}


class MatrixError(Exception):
    pass


class Handler(Protocol):
    """The daemon's entry points, as the core has them."""

    async def lobby(self, text: str) -> None: ...

    async def room_message(
        self, name: str, text: str, thread: str | None = None, reply_to: str | None = None
    ) -> None: ...

    def board_post(self, name: str, post: BoardPost) -> None: ...

    async def reaction(self, name: str, message_id: str, allow: bool) -> None: ...


@dataclass(frozen=True)
class MatrixConfig:
    homeserver: str
    user_id: str
    operator: str
    as_token: str
    # The board's bot, invited to the standing room and heard there; None where there is no such
    # room.
    board_bot: str | None = None

    @property
    def server_name(self) -> str:
        return self.user_id.split(":", 1)[1]


def render(text: str) -> str:
    """Markdown to the HTML Matrix clients show; raw HTML in the text is escaped."""
    return _md.render(text).strip()


def reaction_verdict(key: str) -> bool | None:
    """True for 👍, False for 👎 (with any skin tone or variation selector), else None."""
    if key.startswith(ALLOW_KEYS):
        return True
    if key.startswith(DENY_KEYS):
        return False
    return None


class MatrixChat:
    def __init__(
        self,
        config: MatrixConfig,
        store: Store,
        *,
        transport: httpx2.AsyncBaseTransport | None = None,
        retry_base: float = 1.0,
        retry_max: float = 60.0,
        give_up_after: float = 3600.0,
        max_age: float = MAX_AGE,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config = config
        self.store = store
        self.retry_base = retry_base
        self.retry_max = retry_max
        self.give_up_after = give_up_after
        self.max_age = max_age
        self.clock = clock
        self._http = httpx2.AsyncClient(
            base_url=config.homeserver.rstrip("/") + "/_matrix/client/v3",
            headers={"Authorization": f"Bearer {config.as_token}"},
            params={"user_id": config.user_id},
            timeout=httpx2.Timeout(30.0, read=SYNC_TIMEOUT_MS / 1000 + 30),
            transport=transport,
        )
        self._send_locks: dict[str, asyncio.Lock] = {}
        self._room_locks: dict[str, asyncio.Lock] = {}
        self._typing: dict[str, asyncio.Task[None]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

    async def close(self) -> None:
        for task in [*self._typing.values(), *self._tasks]:
            task.cancel()
        await self._http.aclose()

    # --- requests ---------------------------------------------------------------------------

    async def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        params: dict[str, str] | None = None,
        retry: bool = True,
    ) -> dict[str, Any]:
        """One client-server API call. Retried with backoff on a network error, 5xx or 429,
        for up to give_up_after; any other error is raised at once."""
        deadline = time.monotonic() + self.give_up_after
        delay = self.retry_base
        while True:
            wait: float | None = None
            try:
                resp = await self._http.request(method, path, json=body, params=params)
            except httpx2.TransportError as e:
                problem = f"{type(e).__name__}: {e}"
            else:
                if resp.status_code < 400:
                    return resp.json() if resp.content else {}
                problem = f"{resp.status_code} {resp.text[:200]}"
                if resp.status_code == 429:
                    with contextlib.suppress(ValueError, AttributeError):
                        wait = float(resp.json().get("retry_after_ms", 0)) / 1000 or None
                elif resp.status_code < 500:
                    raise MatrixError(f"{method} {path}: {problem}")
            if not retry or time.monotonic() + delay > deadline:
                raise MatrixError(f"{method} {path}: {problem}")
            log.warning("%s %s: %s; again in %.0f s", method, path, problem, wait or delay)
            await asyncio.sleep(wait or delay)
            delay = min(delay * 2, self.retry_max)

    # --- rooms ------------------------------------------------------------------------------

    def _power(self) -> dict[str, Any]:
        # The operator only. The bot is the rooms' creator, which outranks everyone: in room
        # version 12, Synapse's default, a creator is refused in `users` ("Creator user ... must
        # not appear in content.users"), and in older versions the preset gives it 100 already.
        return {"users": {self.config.operator: 100}}

    async def setup(self) -> None:
        """Make the Space and the lobby the first time; after that, find them in the store."""
        if "space" not in self.store.meta:
            made = await self.request("POST", "/createRoom", {
                "name": SPACE_NAME,
                "preset": "private_chat",
                "creation_content": {"type": "m.space"},
                "invite": [self.config.operator],
                "power_level_content_override": self._power(),
            })  # fmt: skip
            self.store.meta["space"] = made["room_id"]
            self.store.save()
        if "lobby" not in self.store.meta:
            room_id = await self._make_in_space(
                "Lobby", "Rooms are made here: `new [repo] [issue]`"
            )
            self.store.meta["lobby"] = room_id
            self.store.save()
            await self.say(
                LOBBY,
                "The lobby takes `new [repo] [issue]`, `list`, `stop <room>` and `join <room>`.",
            )

    async def _make_in_space(
        self, name: str, topic: str, *, alias: str | None = None, invite: tuple[str, ...] = ()
    ) -> str:
        """Make a room in the Space, inviting the operator and `invite`, and give its ID. With an
        alias (its local part), a room the bot made under it before is taken instead: its ID was
        never kept, since the answer was lost or the daemon ended first."""
        space = self.store.meta["space"]
        body: dict[str, Any] = {
            "name": name,
            "topic": topic,
            "preset": "private_chat",
            "invite": [self.config.operator, *invite],
            "power_level_content_override": self._power(),
            "initial_state": [{
                "type": "m.space.parent",
                "state_key": space,
                "content": {"via": [self.config.server_name], "canonical": True},
            }],
        }  # fmt: skip
        if alias is not None:
            body["room_alias_name"] = alias
        try:
            room_id: str = (await self.request("POST", "/createRoom", body))["room_id"]
        except MatrixError:
            found = await self._own_room(alias) if alias is not None else None
            if found is None:
                raise
            room_id = found
        await self.request(
            "PUT",
            f"/rooms/{quote(space)}/state/m.space.child/{quote(room_id)}",
            {"via": [self.config.server_name]},
        )
        return room_id

    async def _own_room(self, alias: str) -> str | None:
        """The room under an alias, if the bot itself made it."""
        full = f"#{alias}:{self.config.server_name}"
        try:
            found = await self.request("GET", f"/directory/room/{quote(full)}")
            room_id = str(found.get("room_id"))
            create = f"/rooms/{quote(room_id)}/state/m.room.create"
            created = await self.request("GET", create, params={"format": "event"})
        except MatrixError:
            return None
        return room_id if created.get("sender") == self.config.user_id else None

    async def make_room(self, record: RoomRecord) -> None:
        key = f"room:{record.name}:matrix"
        if record.name == OPERATIONS:
            if key in self.store.meta:
                return
            board = self.config.board_bot
            room_id = await self._make_in_space(
                "Operations",
                f"The board's posts, and a session on {record.repo} to talk about them",
                alias=OPERATIONS,
                invite=(board,) if board else (),
            )
        else:
            what = f"{record.repo}#{record.issue}" if record.issue is not None else record.repo
            topic = f"Working room for {what} ({record.harness})"
            room_id = await self._make_in_space(record.name, topic)
        self.store.meta[key] = room_id
        self.store.save()

    async def invite(self, room: str) -> bool:
        path = f"/rooms/{quote(self._room_id(room))}"
        operator = self.config.operator
        member = await self.request("GET", f"{path}/state/m.room.member/{quote(operator)}")
        if member.get("membership") == "join":
            return False
        await self.request("POST", f"{path}/invite", {"user_id": operator})
        return True

    def _room_id(self, room: str) -> str:
        key = "lobby" if room == LOBBY else f"room:{room}:matrix"
        room_id = self.store.meta.get(key)
        if room_id is None:
            raise MatrixError(f"no Matrix room for {room}")
        return room_id

    def _names(self) -> dict[str, str]:
        """Matrix room ID -> the core's name (LOBBY for the lobby)."""
        names: dict[str, str] = {}
        for key, value in self.store.meta.items():
            if key == "lobby":
                names[value] = LOBBY
            elif key.startswith("room:") and key.endswith(":matrix"):
                names[value] = key[len("room:") : -len(":matrix")]
        return names

    # --- Chat -------------------------------------------------------------------------------

    async def say(
        self, room: str, text: str, *, notice: bool = False, thread: str | None = None
    ) -> str | None:
        room_id = self._room_id(room)
        content: dict[str, Any] = {
            "msgtype": "m.notice" if notice else "m.text",
            "body": text,
            "format": "org.matrix.custom.html",
            "formatted_body": render(text),
        }
        if thread is not None:
            # `thread` is the thread's root. A client without threads shows a reply to it.
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": thread,
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": thread},
            }
        txn = uuid.uuid4().hex
        lock = self._send_locks.setdefault(room_id, asyncio.Lock())
        async with lock:
            sent = await self.request(
                "PUT", f"/rooms/{quote(room_id)}/send/m.room.message/{txn}", content
            )
        event_id = sent.get("event_id")
        return event_id if isinstance(event_id, str) else None

    async def typing(self, room: str, on: bool) -> None:
        room_id = self._room_id(room)
        task = self._typing.pop(room_id, None)
        if task is not None:
            task.cancel()
        if on:
            self._typing[room_id] = asyncio.get_running_loop().create_task(
                self._keep_typing(room_id)
            )
        else:
            await self._set_typing(room_id, False)

    async def _keep_typing(self, room_id: str) -> None:
        until = time.monotonic() + TYPING_LIMIT
        while time.monotonic() < until:
            await self._set_typing(room_id, True)
            await asyncio.sleep(TYPING_REFRESH)
        await self._set_typing(room_id, False)

    async def _set_typing(self, room_id: str, on: bool) -> None:
        body: dict[str, Any] = {"typing": on}
        if on:
            body["timeout"] = TYPING_TIMEOUT_MS
        path = f"/rooms/{quote(room_id)}/typing/{quote(self.config.user_id)}"
        try:
            await self.request("PUT", path, body, retry=False)
        except MatrixError as e:
            log.info("typing: %s", e)

    # --- the board's posts ------------------------------------------------------------------

    async def missed(self, skip: frozenset[str]) -> Missed:
        """Read the board's posts from the mark up to the last sync, oldest first. Nothing is
        awaited before that point is taken, so every waking post up to it is known to the core."""
        at, to = self.store.meta.get(MARK_KEY), self.store.meta.get("since")
        bot = self.config.board_bot
        if at is None or to is None or at == to or bot is None:
            return Missed(mark=to)
        handed = self._handed()
        newest: deque[BoardPost] = deque(maxlen=MAX_POSTS)
        ids: list[str] = []
        new, skipped = 0, False
        wanted = {"types": ["m.room.message"], "senders": [bot]}
        params = {"dir": "f", "from": at, "to": to, "limit": "100", "filter": json.dumps(wanted)}
        path = f"/rooms/{quote(self._room_id(OPERATIONS))}/messages"
        while True:
            page = await self.request("GET", path, params=params)
            for event in page.get("chunk", []):
                post = read_post(event, bot)
                if post is None:
                    continue
                if post.id in skip:
                    skipped = True
                    continue
                ids.append(post.id)
                if post.id not in handed:
                    new += 1
                    newest.append(post)
            end = page.get("end")  # left out when there is no more; a page may also be empty
            if not isinstance(end, str) or end == params["from"]:
                break
            params["from"] = end
        mark = None if skipped else to
        return Missed(tuple(newest), new - len(newest), tuple(ids), mark)

    def _handed(self) -> list[str]:
        return self.store.meta.get(HANDED_KEY, "").split()

    def handed_over(self, ids: Sequence[str], mark: str | None = None) -> None:
        # What lies before the mark isn't read again, so its IDs needn't be kept.
        kept = [i for i in self._handed() if i not in ids]
        if mark is None:
            kept += ids
        else:
            self.store.meta[MARK_KEY] = mark
        self.store.meta[HANDED_KEY] = " ".join(kept)
        self.store.save()

    async def board_post(self, message_id: str) -> BoardPost | None:
        path = f"/rooms/{quote(self._room_id(OPERATIONS))}/event/{quote(message_id, safe='')}"
        return read_post(await self.request("GET", path), self.config.board_bot)

    def _set_mark(self, at: str) -> None:
        """Begin the board's posts at a sync token, once, when the standing room is there."""
        if ROOM_KEY in self.store.meta:
            self.store.meta.setdefault(MARK_KEY, at)

    # --- sync -------------------------------------------------------------------------------

    async def sync_once(self, handler: Handler, timeout_ms: int = SYNC_TIMEOUT_MS) -> None:
        params = {"filter": json.dumps(SYNC_FILTER, separators=(",", ":"))}
        since = self.store.meta.get("since")
        if since is None:
            # The first sync: no backlog is acted on.
            params["timeout"] = "0"
            data = await self.request("GET", "/sync", params=params)
            self.store.meta["since"] = data["next_batch"]
            self._set_mark(data["next_batch"])
            self.store.save()
            return
        self._set_mark(since)
        params |= {"since": since, "timeout": str(timeout_ms)}
        data = await self.request("GET", "/sync", params=params)
        names = self._names()
        joined: dict[str, Any] = data.get("rooms", {}).get("join", {})
        for room_id, room in joined.items():
            name = names.get(room_id)
            if name is None:
                continue
            for event in room.get("timeline", {}).get("events", []):
                if event.get("sender") == self.config.operator:
                    self._dispatch(handler, room_id, name, event)
                elif name == OPERATIONS:
                    post = read_post(event, self.config.board_bot)
                    if post is not None and self.clock() - post.at <= self.max_age:
                        handler.board_post(name, post)
        self.store.meta["since"] = data["next_batch"]
        self.store.save()

    async def sync_forever(self, handler: Handler) -> None:
        while True:
            try:
                await self.sync_once(handler)
            except MatrixError as e:
                log.error("sync: %s", e)
                await asyncio.sleep(self.retry_max)

    def _dispatch(self, handler: Handler, room_id: str, name: str, event: dict[str, Any]) -> None:
        """Handle one event in a task of its own, after the room's earlier events."""
        lock = self._room_locks.setdefault(room_id, asyncio.Lock())

        async def run() -> None:
            async with lock:
                try:
                    await self._handle(handler, name, event)
                except Exception:
                    log.exception("room %s: event %s not handled", name, event.get("event_id"))

        task = asyncio.get_running_loop().create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def drain(self) -> None:
        """Wait for every dispatched event to be handled (for the tests)."""
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def _handle(self, handler: Handler, name: str, event: dict[str, Any]) -> None:
        content: dict[str, Any] = event.get("content") or {}
        relates: dict[str, Any] = content.get("m.relates_to") or {}
        if event.get("type") == "m.reaction":
            if relates.get("rel_type") != "m.annotation":
                return
            verdict = reaction_verdict(str(relates.get("key", "")))
            target = relates.get("event_id")
            if verdict is not None and isinstance(target, str):
                await handler.reaction(name, target, verdict)
            return
        age = self.clock() - float(event.get("origin_server_ts", 0)) / 1000
        if age > self.max_age:
            await self.say(
                name,
                f"A message from {age / 60:.0f} min ago, sent while the daemon was away, was "
                "not acted on. Send it again.",
                notice=True,
            )
            return
        if relates.get("rel_type") == "m.replace" or "m.new_content" in content:
            await self.say(name, "Edits aren't passed on: send the message again.", notice=True)
            return
        msgtype = content.get("msgtype")
        if msgtype != "m.text":
            if msgtype in ("m.image", "m.file", "m.audio", "m.video"):
                await self.say(name, "Only text is passed to the session for now.", notice=True)
            return
        text = _strip_reply_fallback(str(content.get("body", "")), relates)
        if not text.strip():
            return
        if name == LOBBY:
            await handler.lobby(text)
        else:
            await handler.room_message(
                name, text, thread=_thread(relates), reply_to=_reply_to(relates)
            )


def _thread(relates: dict[str, Any]) -> str | None:
    """The root of the thread a message was written in, or None for the main timeline."""
    root = relates.get("event_id")
    if relates.get("rel_type") == "m.thread" and isinstance(root, str):
        return root
    return None


def _reply_to(relates: dict[str, Any]) -> str | None:
    """The message a reply is to. A thread's message names one for clients without threads, which
    is no reply."""
    if relates.get("is_falling_back") is True:
        return None
    reply: dict[str, Any] = relates.get("m.in_reply_to") or {}
    target = reply.get("event_id")
    return target if isinstance(target, str) else None


def _strip_reply_fallback(body: str, relates: dict[str, Any]) -> str:
    """Drop the quoted lines older clients put before a reply's own text."""
    if "m.in_reply_to" not in relates:
        return body
    lines = body.split("\n")
    while lines and lines[0].startswith(">"):
        lines.pop(0)
    while lines and not lines[0].strip():
        lines.pop(0)
    return "\n".join(lines)
