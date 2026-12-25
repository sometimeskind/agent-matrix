"""The daemon's core against a fake session host and a fake chat, with the room's processes
played by raw protocol connections (and once each by the real hook and channel)."""

from __future__ import annotations

import asyncio
import json
import logging
import stat
import sys
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from agent_matrix.daemon import LOBBY, Daemon
from agent_matrix.host import HostError, HostRoom, RepoNotFound, RoomSessionHost
from agent_matrix.protocol import (
    ENV_ROOM,
    ENV_SOCKET,
    ENV_TOKEN_FILE,
    VERSION,
    Frame,
    decode,
    encode,
)
from agent_matrix.store import RoomRecord, Store
from tests.conftest import Clock
from tests.test_hook import QUESTIONS, ask

ROOM = "homelab-12"
ALLOWED = {"type": "permission", "request_id": "abcde", "behavior": "allow"}
REASON = "split it in two"


@dataclass
class FakeHost:
    running: dict[str, bool] = field(default_factory=dict[str, bool])
    calls: list[tuple[str, ...]] = field(default_factory=list[tuple[str, ...]])
    memory_mb: int = 4000
    fail_start: str | None = None
    screens: list[str] = field(default_factory=list[str])
    repo_problem: HostError | None = None
    brief_problem: HostError | None = None
    brief_text: str = "**An issue**: its title"

    async def check_repo(self, repo: str) -> None:
        self.calls.append(("check_repo", repo))
        if self.repo_problem:
            raise self.repo_problem

    async def start(self, room: str, repo: str, harness: str, issue: int | None) -> None:
        self.calls.append(("start", room, repo, harness, "" if issue is None else str(issue)))
        if self.fail_start:
            raise HostError(self.fail_start)
        self.running[room] = True

    async def brief(self, room: str) -> str:
        self.calls.append(("brief", room))
        if self.brief_problem:
            raise self.brief_problem
        return self.brief_text

    async def stop(self, room: str) -> None:
        self.calls.append(("stop", room))
        self.running[room] = False

    async def keys(self, room: str, *keys: str) -> None:
        self.calls.append(("keys", room, *keys))
        if keys == ("Down",) and self.screens:
            self.screens.pop(0)

    async def screen(self, room: str) -> str:
        return self.screens[0] if self.screens else ""

    async def alive(self, room: str) -> bool:
        return self.running.get(room, False)

    async def list(self) -> dict[str, HostRoom]:
        return {r: HostRoom(r, up) for r, up in self.running.items()}

    def available_mb(self) -> int:
        return self.memory_mb


@dataclass
class Said:
    room: str
    text: str
    notice: bool
    id: str
    thread: str | None = None


@dataclass
class FakeChat:
    said: list[Said] = field(default_factory=list[Said])
    typing_log: list[tuple[str, bool]] = field(default_factory=list[tuple[str, bool]])
    made: list[str] = field(default_factory=list[str])
    joined: set[str] = field(default_factory=set[str])
    invites: list[str] = field(default_factory=list[str])
    fail_invite: str | None = None
    changed: asyncio.Event = field(default_factory=asyncio.Event)

    async def say(
        self, room: str, text: str, *, notice: bool = False, thread: str | None = None
    ) -> str | None:
        s = Said(room, text, notice, f"$ev{len(self.said)}", thread)
        self.said.append(s)
        self.changed.set()
        return s.id

    async def typing(self, room: str, on: bool) -> None:
        self.typing_log.append((room, on))

    async def make_room(self, record: RoomRecord) -> None:
        self.made.append(record.name)
        self.joined.add(record.name)

    async def invite(self, room: str) -> bool:
        if self.fail_invite:
            raise RuntimeError(self.fail_invite)
        if room in self.joined:
            return False
        self.invites.append(room)
        return True

    async def wait(self, pred: Callable[[Said], bool], timeout: float = 5.0) -> Said:
        async with asyncio.timeout(timeout):
            while True:
                for s in self.said:
                    if pred(s):
                        return s
                self.changed.clear()
                await self.changed.wait()

    def last(self, room: str = ROOM) -> Said:
        return [s for s in self.said if s.room == room][-1]


@dataclass
class Peer:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter

    async def send(self, frame: Frame) -> None:
        self.writer.write(encode(frame))
        await self.writer.drain()

    async def recv(self, timeout: float = 5.0) -> Frame:
        line = await asyncio.wait_for(self.reader.readline(), timeout)
        assert line, "connection closed"
        return decode(line)

    def close(self) -> None:
        self.writer.close()


@dataclass
class Rig:
    daemon: Daemon
    host: FakeHost
    chat: FakeChat
    store: Store

    async def connect(self, role: str, room: str = ROOM, token: str | None = None) -> Peer:
        path = str(self.store.socket_path(room))
        reader, writer = await asyncio.open_unix_connection(path)
        peer = Peer(reader, writer)
        hello: Frame = {"type": "hello", "v": VERSION, "role": role, "room": room}
        hello["token"] = token if token is not None else self.store.token(room)
        await peer.send(hello)
        return peer

    async def channel(self, room: str = ROOM) -> Peer:
        peer = await self.connect("channel", room)
        assert (await peer.recv())["type"] == "welcome"
        for _ in range(100):
            if self.daemon.rooms[room].channel is not None:
                break
            await asyncio.sleep(0.01)
        return peer

    async def hook(self, frame: Frame, room: str = ROOM) -> Peer:
        peer = await self.connect("hook", room)
        assert (await peer.recv())["type"] == "welcome"
        await peer.send(frame)
        return peer

    async def new(self, text: str = "new homelab 12") -> None:
        before = len(self.chat.said)
        await self.daemon.lobby(text)
        await self.chat.wait(
            lambda s: s in self.chat.said[before:] and ("ready" in s.text or "didn't" in s.text)
        )


@pytest.fixture
async def rig(short_dir: Path, clock: Clock) -> AsyncIterator[Rig]:
    store = Store.load(short_dir)
    host, chat = FakeHost(), FakeChat()
    daemon = Daemon(
        store, host, chat, death_grace=0.05, plan_dialog_wait=2.0, clock=clock
    )  # fmt: skip
    await daemon.start()
    yield Rig(daemon, host, chat, store)
    await daemon.close()


# --- the lobby --------------------------------------------------------------------------------


async def test_new_makes_room_token_and_session(rig: Rig) -> None:
    await rig.new()
    assert rig.chat.made == [ROOM]
    assert ("start", ROOM, "sometimeskind/homelab", "claude", "12") in rig.host.calls
    assert rig.daemon.rooms[ROOM].state == "running"
    token = rig.store.room_dir(ROOM) / "token"
    assert stat.S_IMODE(token.stat().st_mode) == 0o600
    assert len(token.read_text().strip()) >= 40
    assert rig.store.socket_path(ROOM).is_socket()
    assert "Made `homelab-12`" in rig.chat.last(LOBBY).text
    assert Store.load(rig.store.root).rooms[ROOM].repo == "sometimeskind/homelab"


async def test_the_first_message_introduces_the_issue(rig: Rig) -> None:
    await rig.new()
    first = rig.chat.last()
    assert first.text == "The session is ready.\n\n**An issue**: its title"
    assert first.notice
    await rig.daemon.room_message(ROOM, "!stop")
    await rig.daemon.room_message(ROOM, "resume")
    await rig.chat.wait(lambda s: s.text == "The session is ready.")
    assert rig.host.calls.count(("brief", ROOM)) == 1


async def test_a_brief_that_fails_leaves_the_session_ready(rig: Rig) -> None:
    rig.host.brief_problem = HostError("podman exec: gone")
    await rig.new()
    assert rig.daemon.rooms[ROOM].state == "running"
    said = rig.chat.last().text
    assert said.startswith("The session is ready.") and "couldn't be read" in said
    assert "podman" not in said


async def test_a_room_without_an_issue_gets_what_the_host_says(rig: Rig) -> None:
    rig.host.brief_text = "Urgent board items: none."
    await rig.new("new")
    assert rig.chat.last("homelab-1").text == "The session is ready.\n\nUrgent board items: none."


async def test_an_empty_brief_adds_nothing(rig: Rig) -> None:
    rig.host.brief_text = ""
    await rig.new("new factory")
    assert rig.chat.last("factory-1").text == "The session is ready."


async def test_a_brief_that_fails_without_an_issue_names_none(rig: Rig) -> None:
    rig.host.brief_problem = HostError("podman exec: gone")
    await rig.new("new factory")
    said = rig.chat.last("factory-1").text
    assert said == "The session is ready.\n\nThe room's introduction couldn't be read."


async def test_new_twice_for_one_issue_is_refused(rig: Rig) -> None:
    await rig.new()
    await rig.daemon.lobby("new sometimeskind/homelab #12")
    assert "already the room for sometimeskind/homelab#12" in rig.chat.last(LOBBY).text
    assert rig.chat.made == [ROOM]


async def test_new_without_issue_numbers_rooms(rig: Rig) -> None:
    await rig.new("new factory")
    await rig.new("new factory")
    assert rig.chat.made == ["factory-1", "factory-2"]
    assert ("start", "factory-1", "sometimeskind/factory", "claude", "") in rig.host.calls


@pytest.mark.parametrize(
    ("issue", "tail"),
    [(12, ["--issue", "12"]), (None, [])],
)
async def test_room_session_host_passes_the_issue(
    tmp_path: Path, issue: int | None, tail: list[str]
) -> None:
    argv = tmp_path / "argv"
    fake = tmp_path / "room-session"
    fake.write_text(f"#!/bin/sh\nprintf '%s\\n' \"$@\" > {argv}\n")
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    await RoomSessionHost(command=str(fake)).start(
        "homelab-12", "sometimeskind/homelab", "claude", issue
    )
    assert argv.read_text().splitlines() == [
        "start",
        "homelab-12",
        "--repo",
        "sometimeskind/homelab",
        "--harness",
        "claude",
        *tail,
    ]


@pytest.mark.parametrize(
    ("problem", "said"),
    [
        (RepoNotFound("gone"), "No room made: repo sometimeskind/homelab-12 not found."),
        (HostError("could not check it"), "No room made: could not check it"),
    ],
)
async def test_new_for_a_repo_that_cant_be_cloned_makes_nothing(
    rig: Rig, problem: HostError, said: str
) -> None:
    rig.host.repo_problem = problem
    await rig.daemon.lobby("new homelab-12")
    assert [(s.room, s.text, s.notice) for s in rig.chat.said] == [(LOBBY, said, True)]
    assert rig.host.calls == [("check_repo", "sometimeskind/homelab-12")]
    assert rig.chat.made == [] and rig.daemon.rooms == {}
    assert Store.load(rig.store.root).rooms == {}
    assert list(rig.store.root.glob("rooms/*")) == []


async def test_new_past_a_limit_checks_no_repo(rig: Rig) -> None:
    rig.host.memory_mb = 1000
    await rig.daemon.lobby("new homelab 5")
    assert rig.host.calls == []


@pytest.mark.parametrize(
    ("code", "error"), [(0, None), (4, RepoNotFound), (1, HostError), (2, HostError)]
)
async def test_room_session_host_checks_the_repo(
    tmp_path: Path, code: int, error: type[HostError] | None
) -> None:
    argv = tmp_path / "argv"
    fake = tmp_path / "room-session"
    fake.write_text(
        f"#!/bin/sh\nprintf '%s\\n' \"$@\" > {argv}\necho 'room-session: why' >&2\nexit {code}\n"
    )
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    host = RoomSessionHost(command=str(fake))
    if error is None:
        await host.check_repo("o/r")
    else:
        with pytest.raises(HostError, match="room-session: why") as raised:
            await host.check_repo("o/r")
        # Only exit 4 is a definite "not found".
        assert type(raised.value) is error
    assert argv.read_text().splitlines() == ["check-repo", "o/r"]


async def test_live_limit_and_memory_floor(rig: Rig) -> None:
    for n in range(4):
        await rig.new(f"new homelab {n + 1}")
    await rig.daemon.lobby("new homelab 5")
    assert "4 sessions are live" in rig.chat.last(LOBBY).text
    await rig.daemon.lobby("stop homelab-1")
    rig.host.memory_mb = 1000
    await rig.daemon.lobby("new homelab 5")
    assert "Only 1000 MB" in rig.chat.last(LOBBY).text
    assert len(rig.chat.made) == 4


async def test_agy_is_refused_and_bad_grammar_gets_help(rig: Rig) -> None:
    await rig.daemon.lobby("new homelab 3 agy")
    assert "`agy` harness isn't available" in rig.chat.last(LOBBY).text
    await rig.daemon.lobby("please make me a room")
    said = rig.chat.last(LOBBY)
    assert said.notice and "new [repo]" in said.text
    assert rig.chat.made == []


async def test_failed_start_leaves_room_stopped(rig: Rig) -> None:
    rig.host.fail_start = "no image localhost/room-session:latest"
    await rig.new()
    assert "didn't start: no image" in rig.chat.last().text
    assert rig.daemon.rooms[ROOM].state == "stopped"
    rig.host.fail_start = None
    await rig.daemon.room_message(ROOM, "resume")
    await rig.chat.wait(lambda s: "ready" in s.text)
    assert rig.daemon.rooms[ROOM].state == "running"


async def test_list(rig: Rig) -> None:
    await rig.new()
    await rig.daemon.lobby("list")
    assert "`homelab-12`: running, sometimeskind/homelab#12" in rig.chat.last(LOBBY).text


@pytest.mark.parametrize("state", ["running", "stopped"])
async def test_join_invites_back_to_a_room_left(rig: Rig, state: str) -> None:
    await rig.new()
    if state == "stopped":
        await rig.daemon.lobby(f"stop {ROOM}")
    rig.chat.joined.clear()  # the operator left
    calls = list(rig.host.calls)
    await rig.daemon.lobby(f"join {ROOM}")
    assert rig.chat.invites == [ROOM]
    assert rig.chat.last(LOBBY).text == f"Invited you to `{ROOM}`."
    # The session is as it was.
    assert rig.host.calls == calls and rig.daemon.rooms[ROOM].state == state


async def test_join_a_room_the_operator_is_in(rig: Rig) -> None:
    await rig.new()
    await rig.daemon.lobby(f"join {ROOM}")
    assert rig.chat.last(LOBBY).text == f"You're already in `{ROOM}`."
    assert rig.chat.invites == []


@pytest.mark.parametrize("name", ["homelab-99", LOBBY])
async def test_join_takes_rooms_in_the_map_only(rig: Rig, name: str) -> None:
    await rig.new()
    rig.chat.joined.clear()
    await rig.daemon.lobby(f"join {name}")
    assert rig.chat.last(LOBBY).text == f"No room `{name}`."
    assert rig.chat.invites == []


async def test_join_that_fails_says_so(rig: Rig) -> None:
    await rig.new()
    rig.chat.fail_invite = "403 no"
    await rig.daemon.lobby(f"join {ROOM}")
    assert rig.chat.last(LOBBY).text == f"Couldn't invite you to `{ROOM}`: 403 no"


# --- identity ---------------------------------------------------------------------------------


async def test_hello_with_wrong_token_or_room_is_refused(rig: Rig) -> None:
    await rig.new()
    await rig.new("new homelab 13")
    peer = await rig.connect("channel", token="nope")
    assert (await peer.recv())["type"] == "refused"
    # The token of another room, on this room's socket.
    reader, writer = await asyncio.open_unix_connection(str(rig.store.socket_path(ROOM)))
    other = Peer(reader, writer)
    token = rig.store.token("homelab-13")
    await other.send({"type": "hello", "v": VERSION, "role": "channel", "room": "homelab-13",
                      "token": token})  # fmt: skip
    assert (await other.recv())["type"] == "refused"
    assert rig.daemon.rooms[ROOM].channel is None


# --- messages ---------------------------------------------------------------------------------


async def test_messages_in_and_replies_out(rig: Rig, clock: Clock) -> None:
    await rig.new()
    channel = await rig.channel()
    clock.now += 100
    await rig.daemon.room_message(ROOM, "hello there")
    assert await channel.recv() == {"type": "message", "text": "hello there", "chat_id": ROOM}
    assert rig.store.rooms[ROOM].last_message == clock.now
    await channel.send({"type": "reply", "text": "hi!", "chat_id": ROOM})
    said = await rig.chat.wait(lambda s: s.text == "hi!")
    assert not said.notice


async def test_turn_typing_and_unreplied_turn(rig: Rig) -> None:
    await rig.new()
    await rig.channel()
    hook = await rig.hook({"type": "event", "event": "UserPromptSubmit", "session_id": "s"})
    hook.close()
    hook = await rig.hook({"type": "event", "event": "Stop", "session_id": "s",
                           "last_assistant_message": "Done, without reply."})  # fmt: skip
    said = await rig.chat.wait(lambda s: s.text == "Done, without reply.")
    assert not said.notice
    assert rig.chat.typing_log == [(ROOM, True), (ROOM, False)]


async def test_replies_follow_the_operators_last_thread(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    await rig.daemon.room_message(ROOM, "in a thread", thread="$root")
    # The session is told nothing of the thread: the frame is as before.
    assert await channel.recv() == {"type": "message", "text": "in a thread", "chat_id": ROOM}
    await channel.send({"type": "reply", "text": "first", "chat_id": ROOM})
    said = await rig.chat.wait(lambda s: s.text == "first")
    assert said.thread == "$root" and not said.notice
    # An approval goes to the main timeline, and `yes <id>` from there moves no thread.
    said = await permission(rig, channel)
    assert said.thread is None
    await rig.daemon.room_message(ROOM, "yes abcde")
    assert await channel.recv() == ALLOWED
    await rig.daemon.room_message(ROOM, "!status")
    assert rig.chat.last().thread is None
    await channel.send({"type": "reply", "text": "second", "chat_id": ROOM})
    said = await rig.chat.wait(lambda s: s.text == "second")
    assert said.thread == "$root"
    # A turn that ends without a reply posts its last message in the thread too.
    hook = await rig.hook({"type": "event", "event": "UserPromptSubmit", "session_id": "s"})
    hook.close()
    hook = await rig.hook({"type": "event", "event": "Stop", "session_id": "s",
                           "last_assistant_message": "third"})  # fmt: skip
    said = await rig.chat.wait(lambda s: s.text == "third")
    assert said.thread == "$root"
    hook.close()
    # A message in the main timeline brings the replies back there.
    await rig.daemon.room_message(ROOM, "back in the timeline")
    assert (await channel.recv())["text"] == "back in the timeline"
    await channel.send({"type": "reply", "text": "fourth", "chat_id": ROOM})
    said = await rig.chat.wait(lambda s: s.text == "fourth")
    assert said.thread is None


async def test_text_to_a_stopped_session_gets_a_notice(rig: Rig) -> None:
    await rig.new()
    await rig.daemon.room_message(ROOM, "!stop")
    await rig.daemon.room_message(ROOM, "are you there?")
    assert "stopped. `resume`" in rig.chat.last().text


# --- approvals --------------------------------------------------------------------------------


async def permission(rig: Rig, channel: Peer, pid: str = "abcde", **extra: Any) -> Said:
    await channel.send({"type": "permission_request", "request_id": pid, "tool_name": "Bash",
                        "description": "run ls", "input_preview": "ls -la", **extra})  # fmt: skip
    return await rig.chat.wait(lambda s: f"Approval `{pid}`" in s.text)


async def test_approval_by_reaction_counts_once(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    said = await permission(rig, channel)
    assert not said.notice and "ls -la" in said.text and "yes abcde" in said.text
    await rig.daemon.reaction(ROOM, said.id, allow=True)
    assert await channel.recv() == ALLOWED
    await rig.daemon.room_message(ROOM, "no abcde")
    assert rig.chat.last().text == "`abcde` was already allowed."


async def test_approval_by_text_and_unknown_ids(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    await permission(rig, channel)
    await rig.daemon.room_message(ROOM, "no abcde")
    assert (await channel.recv())["behavior"] == "deny"
    # Five letters that name nothing open are text for the session.
    await rig.daemon.room_message(ROOM, "yes sure!")
    assert (await channel.recv())["type"] == "message"
    await rig.daemon.room_message(ROOM, "yes there")
    assert (await channel.recv()) == {"type": "message", "text": "yes there", "chat_id": ROOM}


async def test_replayed_request_is_not_posted_twice_and_settled_one_is_resent(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    await permission(rig, channel)
    n = len(rig.chat.said)
    await channel.send({"type": "permission_request", "request_id": "abcde", "tool_name": "Bash",
                        "replay": True})  # fmt: skip
    await rig.daemon.room_message(ROOM, "yes abcde")
    assert (await channel.recv())["behavior"] == "allow"
    assert len(rig.chat.said) == n
    # The channel reconnects and replays it: the answer is sent again, not asked again.
    channel.close()
    channel = await rig.channel()
    await channel.send({"type": "permission_request", "request_id": "abcde", "tool_name": "Bash",
                        "replay": True})  # fmt: skip
    assert await channel.recv() == ALLOWED
    assert len(rig.chat.said) == n


# --- questions --------------------------------------------------------------------------------


async def test_question_answered_by_number(rig: Rig) -> None:
    await rig.new()
    hook = await rig.hook({"type": "question", "questions": QUESTIONS})
    said = await rig.chat.wait(lambda s: "Question" in s.text)
    assert "1. Green: g" in said.text and "2. Blue: b" in said.text
    pid = said.text.split("`")[1]
    await rig.daemon.room_message(ROOM, "3")
    assert "options 1 to 2" in rig.chat.last().text
    await rig.daemon.room_message(ROOM, f"yes {pid}")
    assert "with its number" in rig.chat.last().text
    await rig.daemon.room_message(ROOM, "2")
    assert await hook.recv() == {"type": "answer", "answers": {"Which colour?": "Blue"}}
    await rig.daemon.room_message(ROOM, f"yes {pid}")
    assert rig.chat.last().text == f"`{pid}` was already answered."


async def test_several_questions_and_multi_select(rig: Rig) -> None:
    await rig.new()
    multi = {**QUESTIONS[0], "question": "Which sizes?", "multiSelect": True,
             "options": [{"label": "S"}, {"label": "M"}, {"label": "L"}]}  # fmt: skip
    hook = await rig.hook({"type": "question", "questions": [QUESTIONS[0], multi]})
    await rig.chat.wait(lambda s: "Question" in s.text)
    await rig.daemon.room_message(ROOM, "1")
    assert "one number per question, 2 in all" in rig.chat.last().text
    await rig.daemon.room_message(ROOM, "1,2 3")
    assert "Question 1 takes one option" in rig.chat.last().text
    await rig.daemon.room_message(ROOM, "1 1,3")
    assert (await hook.recv())["answers"] == {"Which colour?": "Green", "Which sizes?": "S, L"}


async def test_question_withdrawn_when_the_hook_goes(rig: Rig) -> None:
    await rig.new()
    hook = await rig.hook({"type": "question", "questions": QUESTIONS})
    said = await rig.chat.wait(lambda s: "Question" in s.text)
    pid = said.text.split("`")[1]
    hook.close()
    await rig.chat.wait(lambda s: f"`{pid}` was settled in the terminal" in s.text)
    await rig.daemon.room_message(ROOM, "2")  # no question open: text for the session
    assert "isn't connected" in rig.chat.last().text


# --- plans ------------------------------------------------------------------------------------

DIALOG = "Would you like to proceed?\n\n{0} 1. Yes, and auto-accept edits\n{1} 2. Yes, manually approve edits\n  3. No, keep planning\n"  # noqa: E501


async def test_plan_denied_with_reason(rig: Rig) -> None:
    await rig.new()
    hook = await rig.hook({"type": "plan", "plan": "1. do it"})
    said = await rig.chat.wait(lambda s: "Plan" in s.text)
    pid = said.text.split("`")[1]
    await rig.daemon.room_message(ROOM, f"no {pid} {REASON}")
    assert await hook.recv() == {"type": "verdict", "behavior": "deny", "message": REASON}


async def test_plan_allowed_with_the_dialogs_keys(rig: Rig) -> None:
    await rig.new()
    rig.host.screens = [DIALOG.format("\u276f", " "), DIALOG.format(" ", "\u276f")]
    hook = await rig.hook({"type": "plan", "plan": "1. do it"})
    said = await rig.chat.wait(lambda s: "Plan" in s.text)
    await rig.daemon.reaction(ROOM, said.id, allow=True)
    assert await hook.recv() == {"type": "verdict", "behavior": "allow"}
    keys = [c[2:] for c in rig.host.calls if c[0] == "keys"]
    assert keys == [("Down",), ("Enter",)]


async def test_plan_dialog_missing_is_said(rig: Rig) -> None:
    rig.daemon.plan_dialog_wait = 0.3
    await rig.new()
    hook = await rig.hook({"type": "plan", "plan": "1. do it"})
    said = await rig.chat.wait(lambda s: "Plan" in s.text)
    await rig.daemon.reaction(ROOM, said.id, allow=True)
    assert (await hook.recv())["behavior"] == "allow"
    assert "waits in the terminal" in rig.chat.last().text
    assert not [c for c in rig.host.calls if c[0] == "keys"]


async def test_plan_whose_hook_went_gets_no_keys(rig: Rig) -> None:
    await rig.new()
    rig.host.screens = [DIALOG.format(" ", "\u276f")]
    hook = await rig.hook({"type": "plan", "plan": "1. do it"})
    said = await rig.chat.wait(lambda s: "Plan" in s.text)
    pid = said.text.split("`")[1]
    hook.writer.transport.abort()
    await rig.chat.wait(lambda s: f"`{pid}` was settled in the terminal" in s.text)
    await rig.daemon.reaction(ROOM, said.id, allow=True)  # the message is no longer open
    await rig.daemon.room_message(ROOM, f"yes {pid}")
    assert "Nothing is open" in rig.chat.last().text or "already" in rig.chat.last().text
    assert not [c for c in rig.host.calls if c[0] == "keys"]


# --- the room's commands and lifecycle --------------------------------------------------------


async def test_status_stop_and_resume(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    await permission(rig, channel)
    await rig.daemon.room_message(ROOM, "!status")
    status = rig.chat.last()
    assert status.notice and "running" in status.text and "permission `abcde`" in status.text
    await rig.daemon.room_message(ROOM, "!stop")
    assert ("stop", ROOM) in rig.host.calls
    assert "Stopped the session (on `!stop`)" in rig.chat.last().text
    await rig.daemon.room_message(ROOM, "yes abcde")
    assert "Nothing is open" in rig.chat.last().text or "already" in rig.chat.last().text
    await rig.daemon.room_message(ROOM, "resume")
    await rig.chat.wait(lambda s: s.text == "The session is ready." and s is rig.chat.said[-1])
    assert [c for c in rig.host.calls if c[0] == "start"][-1][1] == ROOM


async def test_dead_session_is_noticed(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    rig.host.running[ROOM] = False
    channel.close()
    await rig.chat.wait(lambda s: "The session ended" in s.text)
    assert rig.daemon.rooms[ROOM].state == "stopped"


async def test_channel_reconnect_is_not_a_death(rig: Rig) -> None:
    await rig.new()
    channel = await rig.channel()
    channel.close()
    await asyncio.sleep(0.2)
    assert rig.daemon.rooms[ROOM].state == "running"
    assert not [s for s in rig.chat.said if "ended" in s.text]


async def test_idle_session_is_stopped(rig: Rig, clock: Clock) -> None:
    await rig.new()
    clock.now += 23 * 3600
    await rig.daemon.reconcile()
    assert rig.daemon.rooms[ROOM].state == "running"
    clock.now += 2 * 3600
    await rig.daemon.reconcile()
    assert rig.daemon.rooms[ROOM].state == "stopped"
    assert "no message for 25.0 h" in rig.chat.last().text


async def test_restart_keeps_sessions_and_forgets_removed_rooms(rig: Rig, clock: Clock) -> None:
    await rig.new()
    await rig.new("new homelab 13")
    await rig.daemon.lobby("stop homelab-13")
    token = rig.store.token(ROOM)
    await rig.daemon.close()
    del rig.host.running["homelab-13"]  # its volume was cleaned up

    daemon = Daemon(Store.load(rig.store.root), rig.host, rig.chat, clock=clock)
    await daemon.start()
    rig.daemon, rig.store = daemon, daemon.store
    try:
        assert list(daemon.rooms) == [ROOM]
        assert daemon.rooms[ROOM].state == "running"
        assert rig.store.token(ROOM) == token
        assert not rig.store.room_dir("homelab-13").exists()
        assert ("stop", ROOM) not in rig.host.calls
        channel = await rig.channel()
        await daemon.room_message(ROOM, "still there?")
        assert (await channel.recv())["text"] == "still there?"
    finally:
        await daemon.close()


# --- the journal ------------------------------------------------------------------------------
# One INFO line for each thing the daemon does to a room, naming the room and the cause, so a
# room's history can be read in the journal. Never any message text: rooms are personal data.


@dataclass
class Journal:
    caplog: pytest.LogCaptureFixture

    def lines(self) -> list[str]:
        return [
            r.getMessage()
            for r in self.caplog.records
            if r.name == "agent_matrix.daemon" and r.levelno == logging.INFO
        ]

    def one(self, line: str) -> None:
        lines = self.lines()
        assert lines.count(line) == 1, lines

    def holds_none_of(self, *texts: str) -> None:
        for r in self.caplog.records:
            for text in texts:
                assert text not in r.getMessage(), r.getMessage()


@pytest.fixture
def journal(caplog: pytest.LogCaptureFixture) -> Journal:
    caplog.set_level(logging.INFO, logger="agent_matrix.daemon")
    return Journal(caplog)


async def test_journal_new_and_its_refusals(rig: Rig, journal: Journal) -> None:
    await rig.new()
    journal.one(f"room {ROOM}: made for sometimeskind/homelab#12")
    journal.one(f"room {ROOM}: session started")
    await rig.daemon.lobby("new homelab 12")
    journal.one(f"new for sometimeskind/homelab#12 refused: duplicate of room {ROOM}")
    for n in range(3):
        await rig.new(f"new homelab {n + 1}")
    await rig.daemon.lobby("new homelab 5")
    journal.one("new for sometimeskind/homelab#5 refused: 4 sessions are live")
    await rig.daemon.lobby("stop homelab-1")
    journal.one("room homelab-1: session stopped (stop)")
    rig.host.memory_mb = 1000
    await rig.daemon.lobby("new homelab 5")
    journal.one(
        "new for sometimeskind/homelab#5 refused: 1000 MB available, under the floor of 1536 MB"
    )
    await rig.daemon.lobby("new homelab 3 agy")
    journal.one("new for sometimeskind/homelab#3 refused: harness agy isn't available")


async def test_journal_start_failure_resume_and_stop(rig: Rig, journal: Journal) -> None:
    rig.host.fail_start = "no image localhost/room-session:latest"
    await rig.new()
    journal.one(f"room {ROOM}: session start failed: no image localhost/room-session:latest")
    rig.host.fail_start = None
    await rig.daemon.room_message(ROOM, "resume")
    await rig.chat.wait(lambda s: "ready" in s.text)
    journal.one(f"room {ROOM}: resuming the session")
    journal.one(f"room {ROOM}: session started")
    await rig.daemon.room_message(ROOM, "resume")
    journal.one(f"room {ROOM}: resume refused: the session is running")
    await rig.daemon.room_message(ROOM, "!stop")
    journal.one(f"room {ROOM}: session stopped (!stop)")
    rig.host.memory_mb = 1000
    await rig.daemon.room_message(ROOM, "resume")
    journal.one(f"room {ROOM}: resume refused: 1000 MB available, under the floor of 1536 MB")


async def test_journal_death_and_idle_stop(rig: Rig, journal: Journal, clock: Clock) -> None:
    await rig.new()
    channel = await rig.channel()
    rig.host.running[ROOM] = False
    channel.close()
    await rig.chat.wait(lambda s: "The session ended" in s.text)
    journal.one(f"room {ROOM}: session died")
    await rig.new("new homelab 13")
    clock.now += 25 * 3600
    await rig.daemon.reconcile()
    journal.one("room homelab-13: session stopped (idle)")


async def test_journal_settled_prompts_hold_no_text(rig: Rig, journal: Journal) -> None:
    rig.daemon.plan_dialog_wait = 0.3
    await rig.new()
    channel = await rig.channel()
    await rig.daemon.room_message(ROOM, "hello there")
    assert (await channel.recv())["type"] == "message"

    said = await permission(rig, channel)
    await rig.daemon.reaction(ROOM, said.id, allow=True)
    assert await channel.recv() == ALLOWED
    journal.one(f"room {ROOM}: permission abcde allowed by reaction")
    await permission(rig, channel, pid="fghij")
    await rig.daemon.room_message(ROOM, "no fghij")
    assert (await channel.recv())["behavior"] == "deny"
    journal.one(f"room {ROOM}: permission fghij denied by text")

    async def opened(frame: Frame, word: str) -> tuple[Peer, Said, str]:
        before = len(rig.chat.said)
        hook = await rig.hook(frame)
        said = await rig.chat.wait(lambda s: word in s.text and s in rig.chat.said[before:])
        return hook, said, said.text.split("`")[1]

    hook, _, pid = await opened({"type": "question", "questions": QUESTIONS}, "Question")
    await rig.daemon.room_message(ROOM, "2")
    assert (await hook.recv())["type"] == "answer"
    journal.one(f"room {ROOM}: question {pid} answered by text")

    hook, _, pid = await opened({"type": "plan", "plan": "1. do it"}, "Plan")
    await rig.daemon.room_message(ROOM, f"no {pid} {REASON}")
    assert (await hook.recv())["behavior"] == "deny"
    journal.one(f"room {ROOM}: plan {pid} denied by text")

    hook, said, pid = await opened({"type": "plan", "plan": "1. do it"}, "Plan")
    await rig.daemon.reaction(ROOM, said.id, allow=True)
    assert (await hook.recv())["behavior"] == "allow"
    journal.one(f"room {ROOM}: plan {pid} allowed by reaction")
    journal.one(f"room {ROOM}: plan {pid} left to the terminal: its dialog wasn't found")

    hook, _, pid = await opened({"type": "question", "questions": QUESTIONS}, "Question")
    hook.close()
    await rig.chat.wait(lambda s: f"`{pid}` was settled in the terminal" in s.text)
    journal.one(f"room {ROOM}: question {pid} left to the terminal: its hook went")

    journal.holds_none_of(
        "hello there", REASON, "do it", "run ls", "ls -la", "Which colour?", "Green", "Blue"
    )


# --- the real clients -------------------------------------------------------------------------


def room_env(rig: Rig) -> dict[str, str]:
    import os

    return {
        **os.environ,
        ENV_ROOM: ROOM,
        ENV_SOCKET: str(rig.store.socket_path(ROOM)),
        ENV_TOKEN_FILE: str(rig.store.room_dir(ROOM) / "token"),
    }


async def test_real_hook_gets_the_rooms_answer(rig: Rig) -> None:
    await rig.new()
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "agent_matrix.hook",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=room_env(rig),
    )  # fmt: skip
    event = json.dumps(ask("AskUserQuestion", {"questions": QUESTIONS})).encode()
    run = asyncio.ensure_future(proc.communicate(event))
    await rig.chat.wait(lambda s: "Question" in s.text, timeout=15)
    await rig.daemon.room_message(ROOM, "1")
    out, _ = await asyncio.wait_for(run, 15)
    decision = json.loads(out)["hookSpecificOutput"]
    assert decision["permissionDecision"] == "allow"
    assert decision["updatedInput"]["answers"] == {"Which colour?": "Green"}


async def test_real_channel_carries_a_message(rig: Rig, start_channel: Any) -> None:
    await rig.new()
    client = await start_channel(**{k: v for k, v in room_env(rig).items() if "AGENT" in k})
    await client.initialize()
    for _ in range(200):
        if rig.daemon.rooms[ROOM].channel is not None:
            break
        await asyncio.sleep(0.05)
    await rig.daemon.room_message(ROOM, "from the phone")
    note = await client.notification("notifications/claude/channel", timeout=10)
    assert note["params"]["content"] == "from the phone"
