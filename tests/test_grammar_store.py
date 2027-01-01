"""The lobby's and a room's grammar, and the daemon's volume."""

from __future__ import annotations

import json
import stat
from pathlib import Path

import pytest

from agent_matrix import grammar as g
from agent_matrix.host import meminfo_available_mb
from agent_matrix.store import RoomRecord, Store, StoreError, Watch


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("new homelab", g.New("sometimeskind/homelab", None, "claude")),
        ("new homelab 4021", g.New("sometimeskind/homelab", 4021, "claude")),
        ("NEW other/repo #7 agy", g.New("other/repo", 7, "agy")),
        ("new homelab claude", g.New("sometimeskind/homelab", None, "claude")),
        ("New", g.New("sometimeskind/homelab", None, "claude")),
        ("New 1224", g.New("sometimeskind/homelab", 1224, "claude")),
        ("new #1224 agy", g.New("sometimeskind/homelab", 1224, "agy")),
        ("new claude", g.New("sometimeskind/homelab", None, "claude")),
        ("new o/1224", g.New("o/1224", None, "claude")),
        ("list", g.List()),
        ("auto", g.Auto()),
        ("Auto OFF", g.Auto(False)),
        ("auto on", g.Auto(True)),
        ("stop homelab-12", g.Stop("homelab-12")),
        ("Join homelab-12", g.Join("homelab-12")),
    ],
)
def test_lobby_grammar(text: str, expected: g.LobbyCommand) -> None:
    assert g.parse_lobby(text) == expected


@pytest.mark.parametrize(
    "text",
    ["", "hello", "new 1 2", "new 1224 homelab",
     "new a/b/c", "new homelab twelve", "new homelab agy 3", "stop ../x",
     "join", "join ../x", "join homelab-12 @eve:example.org",
     "list all", "auto maybe", "auto on now",
     "new homelab 1 2", "new ..", "new ../x", "new a/..", "new a/$(id)", "new a;b",
     "new -a/b", "new https://x:y@h/a"],
)  # fmt: skip
def test_lobby_grammar_refuses(text: str) -> None:
    with pytest.raises(g.GrammarError):
        g.parse_lobby(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("!status", g.Status()),
        (" !STOP ", g.StopRoom()),
        ("!queue then the tests", g.Queue("then the tests")),
        (" !Queue\nYes abcde\n\n2 ", g.Queue("Yes abcde\n\n2")),
        ("!queue ", g.Queue("")),
        ("!queued up", g.Text("!queued up")),
        ("resume", g.Resume()),
        ("yes abcde", g.Settle("abcde", True)),
        ("No ABCDE too risky, use git mv", g.Settle("abcde", False, "too risky, use git mv")),
        ("yes abcde please", g.Text("yes abcde please")),
        ("yes sure", g.Text("yes sure")),
        ("2", g.Numbers(((2,),))),
        ("1 2,3", g.Numbers(((1,), (2, 3)))),
        ("2 apples", g.Text("2 apples")),
        ("resume the work on #12", g.Text("resume the work on #12")),
    ],
)
def test_room_grammar(text: str, expected: g.RoomCommand) -> None:
    assert g.parse_room(text) == expected


@pytest.mark.parametrize(
    ("text", "answer", "number"),
    [
        ("answer n2xkg53m 2", True, False),
        (" Answer N2XKG53M not this week\nbut next ", True, False),
        ("answer n2xkg53m", False, False),
        ("answer me 2", False, False),
        ("please answer n2xkg53m 2", False, False),
        ("!queue answer n2xkg53m 2", False, False),
        (" 2\n", False, True),
        ("1 2", False, False),
        ("2.", False, False),
        ("2 of them", False, False),
        ("", False, False),
    ],
)
def test_what_can_answer_a_decision(text: str, answer: bool, number: bool) -> None:
    assert (g.is_board_answer(text), g.is_number(text)) == (answer, number)


def test_the_rooms_help_names_every_command() -> None:
    for command in ("!status", "!mode", "!queue <text>", "!interrupt", "!stop", "resume"):
        assert f"`{command}" in g.ROOM_HELP


def test_room_names_fit_room_session() -> None:
    assert g.room_name("sometimeskind/homelab", "4021") == "homelab-4021"
    assert g.room_name("o/Music_Pipeline", "3") == "music-pipeline-3"
    long = g.room_name("o/" + "x" * 60, "1234567")
    assert len(long) == 40 and long.endswith("-1234567") and g.ROOM_RE.match(long)


def test_store_round_trip_and_token(short_dir: Path) -> None:
    store = Store.load(short_dir)
    token = store.add(RoomRecord("homelab-1", "sometimeskind/homelab", 1, "claude"))
    path = store.room_dir("homelab-1") / "token"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert store.token("homelab-1") == token
    store.meta["room:homelab-1:matrix"] = "!abc:example"
    store.meta["lobby"] = "!lobby:example"
    store.save()
    again = Store.load(short_dir)
    assert again.rooms["homelab-1"].issue == 1
    with pytest.raises(StoreError):
        again.add(RoomRecord("homelab-1", "sometimeskind/homelab", 1, "claude"))
    again.forget("homelab-1")
    assert again.meta == {"lobby": "!lobby:example"}
    assert not path.exists()
    assert Store.load(short_dir).rooms == {}


def test_store_keeps_a_rooms_watches_until_it_is_forgotten(short_dir: Path) -> None:
    store = Store.load(short_dir)
    store.add(RoomRecord("homelab-1", "sometimeskind/homelab", 1, "claude"))
    # A file from before the watches has no such key.
    data = json.loads(store.state_file.read_text())
    del data["watches"]
    store.state_file.write_text(json.dumps(data))
    store = Store.load(short_dir)
    assert store.watches == {}
    store.watches["homelab-1"] = [Watch("o/r", 7, told="abc", unreadable=True), Watch("o/r", 8)]
    store.save()
    again = Store.load(short_dir)
    assert again.watches == store.watches
    again.forget("homelab-1")
    assert Store.load(short_dir).watches == {}


def test_store_keeps_a_token_made_before_a_crash(short_dir: Path) -> None:
    store = Store.load(short_dir)
    d = store.room_dir("homelab-2")
    d.mkdir(parents=True)
    (d / "token").write_text("kept\n")
    assert store.add(RoomRecord("homelab-2", "sometimeskind/homelab", 2, "claude")) == "kept"


def test_socket_path_too_long_is_refused(tmp_path: Path) -> None:
    store = Store.load(tmp_path / ("d" * 60))
    with pytest.raises(StoreError):
        store.socket_path("x" * 40)


def test_meminfo(tmp_path: Path) -> None:
    f = tmp_path / "meminfo"
    f.write_text("MemTotal:  8000000 kB\nMemAvailable:    2097152 kB\n")
    assert meminfo_available_mb(f) == 2048


def test_as_token_from_env_leaves_no_copy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import os

    from agent_matrix.run import ENV_AS_TOKEN, as_token

    monkeypatch.setenv(ENV_AS_TOKEN, " tok\n")
    assert as_token(None) == "tok"
    assert ENV_AS_TOKEN not in os.environ
    with pytest.raises(SystemExit):
        as_token(None)
    f = tmp_path / "t"
    f.write_text("filetok\n")
    assert as_token(str(f)) == "filetok"
