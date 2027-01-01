"""The Matrix side against a fake homeserver (httpx2.MockTransport), and the daemon end to end
through it."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx2
import pytest

from agent_matrix.board import BoardPost, Missed
from agent_matrix.daemon import LOBBY, OPERATIONS, Daemon
from agent_matrix.host import LobbyAnswer
from agent_matrix.matrix import MatrixChat, MatrixConfig, MatrixError, reaction_verdict, render
from agent_matrix.store import RoomRecord, Store
from tests.conftest import Clock
from tests.test_daemon import FakeChat, FakeHost, Rig

BOT = "@pilot:example.org"
OPERATOR = "@tom:example.org"
BOARD = "@factory:example.org"
TOKEN = "as-secret"


@dataclass
class Request:
    method: str
    path: str
    params: dict[str, str]
    body: dict[str, Any]


@dataclass
class FakeMatrix:
    requests: list[Request] = field(default_factory=list[Request])
    syncs: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    fail: list[int | str] = field(default_factory=list[int | str])
    rooms: int = 0
    events: dict[str, str] = field(default_factory=dict[str, str])  # txn -> event id
    membership: str = "join"  # the operator's, in every room
    aliases: dict[str, str] = field(default_factory=dict[str, str])  # alias -> room ID
    creator: str = "@pilot:example.org"  # every room's
    # Each room's events as the syncs served them, and how many there were at each sync token.
    history: list[tuple[str, dict[str, Any]]] = field(
        default_factory=list[tuple[str, dict[str, Any]]]
    )
    tokens: dict[str, int] = field(default_factory=lambda: {"b0": 0})
    page: int = 100  # what /messages gives at once

    def serve(self, data: dict[str, Any]) -> dict[str, Any]:
        for room_id, room in data["rooms"]["join"].items():
            self.history += [(room_id, e) for e in room["timeline"]["events"]]
        self.tokens[data["next_batch"]] = len(self.history)
        return data

    def read_back(self, room_id: str, params: dict[str, str]) -> dict[str, Any]:
        assert params["dir"] == "f"
        start, stop = (self.tokens[params[k]] for k in ("from", "to"))
        senders = json.loads(params["filter"])["senders"]
        found = [
            (i, e)
            for i, (room, e) in enumerate(self.history[:stop])
            if i >= start and room == room_id and e["sender"] in senders
        ][: self.page]
        if not found:
            return {"chunk": [], "start": params["from"]}
        end = f"p{found[-1][0] + 1}"
        self.tokens[end] = found[-1][0] + 1
        return {"chunk": [e for _, e in found], "start": params["from"], "end": end}

    def sent(self, kind: str = "send") -> list[Request]:
        return [r for r in self.requests if f"/{kind}/" in r.path]

    def messages(self) -> list[dict[str, Any]]:
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        for r in self.sent():
            if r.path not in seen:
                seen.add(r.path)
                out.append({"room": r.path.split("/")[2], **r.body})
        return out

    async def handle(self, request: httpx2.Request) -> httpx2.Response:
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        params = dict(request.url.params)
        assert params.get("user_id") == BOT
        path = request.url.path.removeprefix("/_matrix/client/v3")
        body: dict[str, Any] = json.loads(request.content) if request.content else {}
        self.requests.append(Request(request.method, path, params, body))
        if self.fail:
            problem = self.fail.pop(0)
            if problem == "network":
                raise httpx2.ConnectError("down", request=request)
            if problem == 429:
                return httpx2.Response(
                    429, json={"errcode": "M_LIMIT_EXCEEDED", "retry_after_ms": 10}
                )
            assert isinstance(problem, int)
            return httpx2.Response(problem, json={"errcode": "M_UNKNOWN", "error": "no"})
        if path == "/createRoom":
            # Room version 12 (Synapse's default): the creator outranks everyone and may not be
            # named in the power levels' users.
            users = body.get("power_level_content_override", {}).get("users", {})
            if BOT in users:
                error = f"Creator user {BOT} must not appear in content.users"
                return httpx2.Response(400, json={"errcode": "M_UNKNOWN", "error": error})
            local = body.get("room_alias_name")
            alias = f"#{local}:example.org"
            if alias in self.aliases:
                return httpx2.Response(400, json={"errcode": "M_ROOM_IN_USE", "error": "taken"})
            self.rooms += 1
            room_id = f"!r{self.rooms}:example.org"
            if local is not None:
                self.aliases[alias] = room_id
            return httpx2.Response(200, json={"room_id": room_id})
        if path.startswith("/directory/room/"):
            found = self.aliases.get(path.removeprefix("/directory/room/"))
            if found is None:
                return httpx2.Response(404, json={"errcode": "M_NOT_FOUND", "error": "none"})
            return httpx2.Response(200, json={"room_id": found, "servers": ["example.org"]})
        if path.endswith("/state/m.room.create"):
            assert params["format"] == "event"
            return httpx2.Response(200, json={"type": "m.room.create", "sender": self.creator})
        if "/state/m.room.member/" in path:
            return httpx2.Response(200, json={"membership": self.membership})
        if "/send/" in path:
            txn = path.rsplit("/", 1)[1]
            event = self.events.setdefault(txn, f"$e{len(self.events)}")
            return httpx2.Response(200, json={"event_id": event})
        if path.endswith("/messages"):
            return httpx2.Response(200, json=self.read_back(path.split("/")[2], params))
        if "/event/" in path:
            _, _, room_id, _, event_id = path.split("/")
            for room, e in self.history:
                if room == room_id and e.get("event_id") == event_id:
                    return httpx2.Response(200, json=e)
            return httpx2.Response(404, json={"errcode": "M_NOT_FOUND", "error": "none"})
        if path == "/sync":
            if "since" not in params:
                return httpx2.Response(200, json={"next_batch": "b0"})
            if self.syncs:
                return httpx2.Response(200, json=self.serve(self.syncs.pop(0)))
            await asyncio.sleep(0.05)
            return httpx2.Response(200, json={"next_batch": params["since"]})
        return httpx2.Response(200, json={})


@dataclass
class Recorder:
    calls: list[tuple[Any, ...]] = field(default_factory=list[tuple[Any, ...]])
    slow_first: bool = False
    replies: list[str | None] = field(default_factory=list[str | None])
    posts: list[tuple[str, BoardPost]] = field(default_factory=list[tuple[str, BoardPost]])

    async def lobby(self, text: str) -> None:
        self.calls.append(("lobby", text))

    async def room_message(
        self, name: str, text: str, thread: str | None = None, reply_to: str | None = None
    ) -> None:
        if self.slow_first and not self.calls:
            await asyncio.sleep(0.1)
        self.calls.append(("room", name, text, thread))
        self.replies.append(reply_to)

    def board_post(self, name: str, post: BoardPost) -> None:
        self.posts.append((name, post))

    async def reaction(self, name: str, message_id: str, allow: bool) -> None:
        self.calls.append(("reaction", name, message_id, allow))


@pytest.fixture
def server() -> FakeMatrix:
    return FakeMatrix()


@pytest.fixture
async def chat(short_dir: Path, server: FakeMatrix, clock: Clock) -> AsyncIterator[MatrixChat]:
    c = make_chat(Store.load(short_dir), server, clock)
    yield c
    await c.close()


def make_chat(store: Store, server: FakeMatrix, clock: Clock) -> MatrixChat:
    return MatrixChat(
        MatrixConfig("https://matrix.example.org", BOT, OPERATOR, TOKEN, BOARD),
        store,
        transport=httpx2.MockTransport(server.handle),
        retry_base=0.01,
        retry_max=0.02,
        give_up_after=1.0,
        clock=clock,
    )


def event(
    body: str = "hi",
    sender: str = OPERATOR,
    ts: float = 1_000_000.0,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "type": "m.room.message",
        "sender": sender,
        "event_id": f"$x{body}",
        "origin_server_ts": int(ts * 1000),
        "content": {"msgtype": "m.text", "body": body, **(extra or {})},
    }


def posted(
    body: str, kind: str, sender: str = BOARD, ts: float = 1_000_000.0, **fields: Any
) -> dict[str, Any]:
    """A post of the board, with the field its contract names."""
    return event(body, sender=sender, ts=ts, extra={"id.prins.event": {"kind": kind, **fields}})


def reaction(target: str, key: str, sender: str = OPERATOR) -> dict[str, Any]:
    return {
        "type": "m.reaction",
        "sender": sender,
        "origin_server_ts": 1_000_000_000,
        "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}},
    }


def batch(n: int, rooms: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    joined = {rid: {"timeline": {"events": evs}} for rid, evs in rooms.items()}
    return {"next_batch": f"b{n}", "rooms": {"join": joined}}


# --- rooms ------------------------------------------------------------------------------------


async def test_setup_makes_space_and_lobby_once(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    space, lobby = [r for r in server.requests if r.path == "/createRoom"]
    assert space.body["creation_content"] == {"type": "m.space"}
    assert space.body["invite"] == [OPERATOR]
    assert lobby.body["initial_state"][0]["type"] == "m.space.parent"
    child = server.sent("state")[0]
    assert child.path == "/rooms/!r1:example.org/state/m.space.child/!r2:example.org"
    assert chat.store.meta == {"space": "!r1:example.org", "lobby": "!r2:example.org"}
    assert server.messages()[0]["room"] == "!r2:example.org"

    again = make_chat(Store.load(chat.store.root), server, Clock())
    n = len(server.requests)
    await again.setup()
    await again.close()
    assert len(server.requests) == n


async def test_make_room_is_in_the_space(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    await chat.make_room(RoomRecord("homelab-12", "sometimeskind/homelab", 12, "claude"))
    made = [r for r in server.requests if r.path == "/createRoom"][-1]
    assert made.body["name"] == "homelab-12"
    assert made.body["topic"] == "Working room for sometimeskind/homelab#12 (claude)"
    assert made.body["power_level_content_override"]["users"] == {OPERATOR: 100}
    assert chat.store.meta["room:homelab-12:matrix"] == "!r3:example.org"


async def test_invite_brings_only_the_operator_back(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    await chat.make_room(RoomRecord("homelab-12", "sometimeskind/homelab", 12, "claude"))
    n = len(server.requests)
    assert await chat.invite("homelab-12") is False  # still in it
    server.membership = "leave"
    assert await chat.invite("homelab-12") is True
    member = f"/rooms/!r3:example.org/state/m.room.member/{OPERATOR}"
    assert [(r.method, r.path, r.body) for r in server.requests[n:]] == [
        ("GET", member, {}),
        ("GET", member, {}),
        ("POST", "/rooms/!r3:example.org/invite", {"user_id": OPERATOR}),
    ]
    with pytest.raises(MatrixError, match="no Matrix room"):
        await chat.invite("homelab-99")


STANDING = RoomRecord(OPERATIONS, "sometimeskind/homelab", None, "claude")


def created(server: FakeMatrix) -> list[dict[str, Any]]:
    return [r.body for r in server.requests if r.path == "/createRoom"]


async def test_the_standing_room_has_an_alias_and_the_boards_bot(
    chat: MatrixChat, server: FakeMatrix
) -> None:
    await chat.setup()
    await chat.make_room(STANDING)
    made = created(server)[-1]
    assert (made["name"], made["room_alias_name"]) == ("Operations", "operations")
    assert made["invite"] == [OPERATOR, BOARD]
    assert made["power_level_content_override"]["users"] == {OPERATOR: 100}
    assert made["initial_state"][0]["state_key"] == "!r1:example.org"
    assert chat.store.meta["room:operations:matrix"] == "!r3:example.org"

    again = make_chat(Store.load(chat.store.root), server, Clock())
    n = len(server.requests)
    await again.make_room(STANDING)
    await again.close()
    assert len(server.requests) == n
    # No other room invites the board's bot or has an alias.
    await chat.make_room(RoomRecord("homelab-12", "sometimeskind/homelab", 12, "claude"))
    assert created(server)[-1]["invite"] == [OPERATOR]
    assert "room_alias_name" not in created(server)[-1]


async def test_a_standing_room_whose_id_was_lost_is_found_by_its_alias(
    chat: MatrixChat, server: FakeMatrix
) -> None:
    await chat.setup()
    await chat.make_room(STANDING)
    del chat.store.meta["room:operations:matrix"]
    await chat.make_room(STANDING)
    assert server.rooms == 3
    assert chat.store.meta["room:operations:matrix"] == "!r3:example.org"


async def test_another_accounts_room_under_the_alias_is_not_taken(
    chat: MatrixChat, server: FakeMatrix
) -> None:
    await chat.setup()
    server.aliases["#operations:example.org"] = "!theirs:example.org"
    server.creator = "@eve:example.org"
    with pytest.raises(MatrixError, match="M_ROOM_IN_USE"):
        await chat.make_room(STANDING)
    assert "room:operations:matrix" not in chat.store.meta


# --- sends ------------------------------------------------------------------------------------


async def test_say_text_and_notice(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    event_id = await chat.say(LOBBY, "Use `list`.\n\n<b>no</b>", notice=False)
    sent = server.messages()[-1]
    assert event_id is not None and sent["msgtype"] == "m.text"
    assert sent["formatted_body"] == "<p>Use <code>list</code>.</p>\n<p>&lt;b&gt;no&lt;/b&gt;</p>"
    await chat.say(LOBBY, "quiet", notice=True)
    assert server.messages()[-1]["msgtype"] == "m.notice"
    with pytest.raises(MatrixError):
        await chat.say("homelab-99", "nowhere")


async def test_send_retries_under_one_transaction(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    n = len(server.sent())
    server.fail = [502, "network", 429]
    event_id = await chat.say(LOBBY, "hello")
    attempts = server.sent()[n:]
    assert len(attempts) == 4 and len({a.path for a in attempts}) == 1
    assert event_id == server.events[attempts[0].path.rsplit("/", 1)[1]]


async def test_client_errors_are_not_retried(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    n = len(server.requests)
    server.fail = [403]
    with pytest.raises(MatrixError, match="403"):
        await chat.say(LOBBY, "hello")
    assert len(server.requests) == n + 1


async def test_typing_on_and_off(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    await chat.typing(LOBBY, True)
    await asyncio.sleep(0.05)
    await chat.typing(LOBBY, False)
    bodies = [r.body for r in server.sent("typing")]
    assert bodies == [{"typing": True, "timeout": 30000}, {"typing": False}]
    assert server.sent("typing")[0].path.endswith(f"/typing/{BOT}")


def test_render_and_reaction_keys() -> None:
    assert "<pre><code>x = 1\n</code></pre>" in render("```\nx = 1\n```")
    assert reaction_verdict("👍") is True
    assert reaction_verdict("👍🏽") is True
    assert reaction_verdict("👎\ufe0f") is False
    assert reaction_verdict("🎉") is None


# --- sync -------------------------------------------------------------------------------------


async def synced(chat: MatrixChat, server: FakeMatrix, *batches: dict[str, Any]) -> Recorder:
    rec = Recorder()
    await chat.setup()
    await chat.make_room(RoomRecord("homelab-12", "sometimeskind/homelab", 12, "claude"))
    await chat.sync_once(rec)  # the first sync acts on nothing
    server.syncs = list(batches)
    for _ in batches:
        await chat.sync_once(rec, timeout_ms=0)
    await chat.drain()
    return rec


async def test_operator_messages_reach_the_core(chat: MatrixChat, server: FakeMatrix) -> None:
    lobby, room = "!r2:example.org", "!r3:example.org"
    rec = await synced(chat, server, batch(1, {
        lobby: [event("new homelab 12"), event("new homelab 13", sender="@eve:example.org")],
        room: [event("hello"), reaction("$e5", "👍🏻"), reaction("$e5", "🎉")],
        "!other:example.org": [event("not ours")],
    }))  # fmt: skip
    assert rec.calls == [
        ("lobby", "new homelab 12"),
        ("room", "homelab-12", "hello", None),
        ("reaction", "homelab-12", "$e5", True),
    ]
    assert chat.store.meta["since"] == "b1"
    assert Store.load(chat.store.root).meta["since"] == "b1"


async def test_only_the_operators_lobby_reactions_reach_the_core(
    chat: MatrixChat, server: FakeMatrix
) -> None:
    eve = "@eve:example.org"
    rec = await synced(chat, server, batch(1, {"!r2:example.org": [
        reaction("$e5", "👍", sender=eve), reaction("$e5", "👎"), reaction("$e6", "👍"),
        reaction("$e6", "👎", sender=eve), reaction("$e6", "👍", sender=BOT),
    ]}))  # fmt: skip
    assert rec.calls == [("reaction", LOBBY, "$e5", False), ("reaction", LOBBY, "$e6", True)]


async def test_what_is_not_passed_on(chat: MatrixChat, server: FakeMatrix, clock: Clock) -> None:
    room = "!r3:example.org"
    edit = event("* fixed", extra={"m.relates_to": {"rel_type": "m.replace", "event_id": "$a"}})
    image = event("cat.png", extra={"msgtype": "m.image"})
    old = event("from before", ts=clock.now - 3600)
    reply = event("> <@pilot:example.org> Approval?\n\nyes please",
                  extra={"m.relates_to": {"m.in_reply_to": {"event_id": "$e1"}}})  # fmt: skip
    rec = await synced(chat, server, batch(1, {room: [edit, image, old, reply]}))
    assert rec.calls == [("room", "homelab-12", "yes please", None)]
    notices = [m["body"] for m in server.messages() if m["room"] == room]
    assert notices[0].startswith("Edits aren't passed on")
    assert notices[1].startswith("Only text")
    assert notices[2].startswith("A message from 60 min ago")


def in_thread(root: str) -> dict[str, Any]:
    """A thread message's relation, as Element sends it."""
    relates = {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
               "m.in_reply_to": {"event_id": root}}  # fmt: skip
    return {"m.relates_to": relates}


async def test_a_thread_message_names_its_thread(chat: MatrixChat, server: FakeMatrix) -> None:
    lobby, room = "!r2:example.org", "!r3:example.org"
    rec = await synced(chat, server, batch(1, {
        lobby: [event("list", extra=in_thread("$lobbyroot"))],
        room: [event("in the thread", extra=in_thread("$root")), event("in the timeline")],
    }))  # fmt: skip
    assert rec.calls == [
        ("lobby", "list"),
        ("room", "homelab-12", "in the thread", "$root"),
        ("room", "homelab-12", "in the timeline", None),
    ]


async def test_say_in_a_thread(chat: MatrixChat, server: FakeMatrix) -> None:
    await chat.setup()
    await chat.say(LOBBY, "in the thread", thread="$root")
    sent = server.messages()[-1]
    assert sent["msgtype"] == "m.text" and sent["body"] == "in the thread"
    assert sent["m.relates_to"] == {
        "rel_type": "m.thread",
        "event_id": "$root",
        "is_falling_back": True,
        "m.in_reply_to": {"event_id": "$root"},
    }
    await chat.say(LOBBY, "in the timeline")
    assert "m.relates_to" not in server.messages()[-1]


async def test_a_rooms_events_keep_their_order(chat: MatrixChat, server: FakeMatrix) -> None:
    room = "!r3:example.org"
    rec = Recorder(slow_first=True)
    await chat.setup()
    await chat.make_room(RoomRecord("homelab-12", "sometimeskind/homelab", 12, "claude"))
    await chat.sync_once(rec)
    server.syncs = [batch(1, {room: [event("one")]}), batch(2, {room: [event("two")]})]
    await chat.sync_once(rec, timeout_ms=0)
    await chat.sync_once(rec, timeout_ms=0)
    await chat.drain()
    assert [c[2] for c in rec.calls] == ["one", "two"]


# --- the board's posts ------------------------------------------------------------------------

EVE = "@eve:example.org"
OPS_ROOM, OTHER_ROOM = "!r3:example.org", "!r4:example.org"


async def standing(chat: MatrixChat, server: FakeMatrix, *batches: dict[str, Any]) -> Recorder:
    """As `synced`, with the standing room and one other."""
    rec = Recorder()
    await chat.setup()
    await chat.make_room(STANDING)
    await chat.make_room(RoomRecord("homelab-12", "sometimeskind/homelab", 12, "claude"))
    await chat.sync_once(rec)
    server.syncs = list(batches)
    for _ in batches:
        await chat.sync_once(rec, timeout_ms=0)
    await chat.drain()
    return rec


async def test_only_the_boards_posts_in_the_standing_room_are_heard(
    chat: MatrixChat, server: FakeMatrix
) -> None:
    edit = posted("edited", "incident-start")
    edit["content"]["m.relates_to"] = {"rel_type": "m.replace", "event_id": "$xpage"}
    elsewhere = [posted("elsewhere", "incident-start"), reaction("$e5", "👍", sender=BOARD)]
    rec = await standing(chat, server, batch(1, {
        OPS_ROOM: [
            posted("eve", "incident-start", sender=EVE),
            event("fieldless", sender=BOARD),
            posted("page", "incident-start", item="n2xkg53m"),
            reaction("$e5", "👍", sender=BOARD),
            edit,
        ],
        OTHER_ROOM: elsewhere,
        "!r2:example.org": elsewhere,
    }))  # fmt: skip
    page = BoardPost("$xpage", "incident-start", "page", item="n2xkg53m", at=1_000_000.0)
    assert rec.posts == [(OPERATIONS, page)]
    assert rec.calls == []
    assert (await chat.missed(frozenset())).posts == (page,)


async def test_missed_posts_are_read_back_once(
    chat: MatrixChat, server: FakeMatrix, clock: Clock
) -> None:
    server.page = 2
    await standing(
        chat,
        server,
        batch(1, {OPS_ROOM: [posted(f"text-{n}", "gate") for n in range(3)]}),
        batch(2, {OPS_ROOM: [event("hi"), posted("text-3", "brief"), posted("text-4", "gate")]}),
    )
    assert "text-" not in chat.store.state_file.read_text()
    # The mark outlives a restart.
    again = make_chat(Store.load(chat.store.root), server, clock)
    missed = await again.missed(frozenset())
    assert [p.text for p in missed.posts] == [f"text-{n}" for n in range(5)]
    assert missed.left_out == 0
    assert await again.missed(frozenset()) == missed  # until they are handed over
    again.handed_over(missed.ids, missed.mark)
    assert (await again.missed(frozenset())).posts == ()
    server.syncs = [batch(3, {OPS_ROOM: [posted("text-5", "gate")]})]
    await again.sync_once(Recorder(), timeout_ms=0)
    assert [p.text for p in (await again.missed(frozenset())).posts] == ["text-5"]
    assert "text-" not in again.store.state_file.read_text()
    await again.close()


async def test_the_newest_fifty_missed_posts_are_kept(chat: MatrixChat, server: FakeMatrix) -> None:
    posts = [posted(f"text-{n}", "gate") for n in range(53)]
    await standing(chat, server, batch(1, {OPS_ROOM: posts}))
    missed = await chat.missed(frozenset())
    assert (len(missed.posts), missed.left_out) == (50, 3)
    assert (missed.posts[0].text, missed.posts[-1].text) == ("text-3", "text-52")
    # Those left out don't come later.
    chat.handed_over(missed.ids, missed.mark)
    assert await chat.missed(frozenset()) == Missed(mark="b1")


async def test_a_post_that_waits_by_itself_is_not_among_the_missed(
    chat: MatrixChat, server: FakeMatrix
) -> None:
    posts = [posted("one", "gate"), posted("wake", "incident-start"), posted("two", "gate")]
    await standing(chat, server, batch(1, {OPS_ROOM: posts}))
    missed = await chat.missed(frozenset({"$xwake"}))
    assert [p.text for p in missed.posts] == ["one", "two"]
    chat.handed_over(missed.ids, missed.mark)
    # It never reached the session: it is the only one still missed.
    missed = await chat.missed(frozenset())
    assert [p.text for p in missed.posts] == ["wake"]
    chat.handed_over(("$xwake",))
    missed = await chat.missed(frozenset())
    assert missed.posts == ()
    chat.handed_over(missed.ids, missed.mark)
    assert chat.store.meta["room:operations:handed"] == ""
    assert chat.store.meta["room:operations:mark"] == "b1"


async def test_an_old_post_wakes_nothing_and_is_missed(
    chat: MatrixChat, server: FakeMatrix, clock: Clock
) -> None:
    old = posted("page", "incident-start", ts=clock.now - 3600)
    rec = await standing(chat, server, batch(1, {OPS_ROOM: [old]}))
    assert rec.posts == []
    assert [p.text for p in (await chat.missed(frozenset())).posts] == ["page"]
    assert not [m for m in server.messages() if m["room"] == OPS_ROOM]


async def test_a_message_names_what_it_replies_to(chat: MatrixChat, server: FakeMatrix) -> None:
    reply = {"m.relates_to": {"m.in_reply_to": {"event_id": "$d"}}}
    rec = await standing(chat, server, batch(1, {
        OPS_ROOM: [event("2", extra=reply), event("3", extra=in_thread("$d")), event("4")],
    }))  # fmt: skip
    assert rec.calls == [
        ("room", OPERATIONS, "2", None),
        ("room", OPERATIONS, "3", "$d"),
        ("room", OPERATIONS, "4", None),
    ]
    assert rec.replies == ["$d", None, None]


async def test_a_message_is_looked_up_as_a_post(chat: MatrixChat, server: FakeMatrix) -> None:
    posts = [posted("page", "decision"), event("mine")]
    await standing(chat, server, batch(1, {OPS_ROOM: posts}))
    post = await chat.board_post("$xpage")
    assert post is not None and post.kind == "decision"
    assert await chat.board_post("$xmine") is None
    with pytest.raises(MatrixError, match="404"):
        await chat.board_post("$xgone")


# --- end to end -------------------------------------------------------------------------------


async def test_new_from_the_lobby_end_to_end(
    chat: MatrixChat, server: FakeMatrix, clock: Clock
) -> None:
    host = FakeHost()
    daemon = Daemon(chat.store, host, chat, clock=clock)
    await chat.setup()
    await daemon.start()
    try:
        await chat.sync_once(daemon)
        server.syncs = [batch(1, {"!r2:example.org": [event("new homelab 12")]})]
        await chat.sync_once(daemon, timeout_ms=0)
        await chat.drain()
        for _ in range(100):
            if any(m["body"].startswith("The session is ready.") for m in server.messages()):
                break
            await asyncio.sleep(0.01)
        assert ("start", "homelab-12", "sometimeskind/homelab", "claude", "12") in host.calls
        room_id = chat.store.meta["room:homelab-12:matrix"]
        bodies = [(m["room"], m["msgtype"], m["body"]) for m in server.messages()]
        made = "Made `homelab-12` for sometimeskind/homelab#12; its session is starting."
        assert ("!r2:example.org", "m.notice", made) in bodies
        ready = "The session is ready.\n\n**An issue**: its title"
        assert (room_id, "m.notice", ready) in bodies
    finally:
        await daemon.close()


async def test_the_standing_room_hears_the_operator_only_end_to_end(
    chat: MatrixChat, server: FakeMatrix, clock: Clock
) -> None:
    host = FakeHost(memory_mb=1000)
    daemon = Daemon(chat.store, host, chat, operations=True, clock=clock)
    await chat.setup()
    await daemon.start()
    try:
        room = chat.store.meta["room:operations:matrix"]
        await chat.sync_once(daemon)
        server.syncs = [
            batch(1, {room: [event("from the board", sender=BOARD)]}),
            batch(2, {room: [event("from the operator")]}),
        ]
        await chat.sync_once(daemon, timeout_ms=0)
        await chat.drain()
        assert daemon.rooms[OPERATIONS].delivery is None
        await chat.sync_once(daemon, timeout_ms=0)
        await chat.drain()
        delivery = daemon.rooms[OPERATIONS].delivery
        assert delivery is not None
        await delivery
        said = server.messages()[-1]
        assert (said["room"], said["msgtype"]) == (room, "m.notice")
        assert said["body"].endswith("Your message wasn't delivered.")
    finally:
        await daemon.close()


async def test_the_board_wakes_the_session_end_to_end(
    chat: MatrixChat, server: FakeMatrix, clock: Clock
) -> None:
    host = FakeHost()
    daemon = Daemon(chat.store, host, chat, operations=True, clock=clock)
    rig = Rig(daemon, host, FakeChat(), chat.store)
    await chat.setup()
    await daemon.start()
    try:
        await chat.sync_once(daemon)
        posts = [posted("closed", "gate"), posted("page", "incident-start", item="n2xkg53m")]
        server.syncs = [batch(1, {OPS_ROOM: posts})]
        await chat.sync_once(daemon, timeout_ms=0)
        channel = await rig.channel(OPERATIONS)
        woken = await channel.recv()
        assert (woken["type"], woken["chat_id"]) == ("board", "$xpage")
        assert "incident-start, item n2xkg53m" in woken["text"] and "> page" in woken["text"]
        assert "> closed" not in woken["text"]
        await channel.send({"type": "reply", "text": "the proxy is down", "chat_id": "$xpage"})
        async with asyncio.timeout(5):
            while server.messages()[-1]["body"] != "the proxy is down":
                await asyncio.sleep(0.01)
        take = server.messages()[-1]
        assert (take["room"], take["msgtype"]) == (OPS_ROOM, "m.notice")
        assert take["m.relates_to"]["event_id"] == "$xpage"

        server.syncs = [batch(2, {OPS_ROOM: [event("why?")]})]
        await chat.sync_once(daemon, timeout_ms=0)
        news, message = await channel.recv(), await channel.recv()
        assert news["type"] == "board" and "> closed" in news["text"]
        assert "> page" not in news["text"]  # it went by itself
        assert message == {"type": "message", "text": "why?", "chat_id": OPERATIONS}
        await chat.drain()
        assert chat.store.meta["room:operations:mark"] == "b2"
        assert "closed" not in chat.store.state_file.read_text()
    finally:
        await daemon.close()


async def test_a_question_holds_up_nothing_end_to_end(
    chat: MatrixChat, server: FakeMatrix, clock: Clock
) -> None:
    lobby, gate = "!r2:example.org", asyncio.Event()
    host = FakeHost(answer=LobbyAnswer("Not yet.", "new homelab 12"), answer_gate=gate)
    daemon = Daemon(chat.store, host, chat, clock=clock)
    await chat.setup()
    await daemon.start()
    try:
        await chat.sync_once(daemon)
        server.syncs = [batch(1, {lobby: [event("does it have a room?"), event("list")]})]
        await chat.sync_once(daemon, timeout_ms=0)
        await chat.drain()
        assert server.messages()[-1]["body"] == "No rooms."  # `list`, with the question open
        gate.set()
        assert daemon.question is not None
        await daemon.question
        answer, card = server.messages()[-2:]
        assert (answer["msgtype"], answer["body"]) == ("m.text", "Not yet.")
        assert card["msgtype"] == "m.text" and "`new homelab 12`" in card["body"]
        card_id = list(server.events.values())[-1]
        thumbs = [reaction(card_id, "👍"), reaction(card_id, "👍")]
        server.syncs = [batch(2, {lobby: thumbs})]
        await chat.sync_once(daemon, timeout_ms=0)
        await chat.drain()
        made = [r.body["name"] for r in server.requests if r.path == "/createRoom"]
        assert made == ["Working rooms", "Lobby", "homelab-12"]
    finally:
        await daemon.close()
