"""The fixed grammar the daemon takes, in the lobby and in a room. What parses is run by the
daemon itself, and no model reads it. Text that doesn't parse is, in the lobby, a question for
the lobby's agent, and in a room the operator's message to the session. It is never passed to a
shell. A command the lobby's agent proposes is checked with the same grammar, and runs only on
the operator's 👍.

Lobby:
    new [repo] [issue] [harness]    make a room and start its session (repo: homelab)
    list                            the rooms and their state
    stop <room>                     stop a room's session
    join <room>                     invite the operator back into a room they left
    auto [on|off]                   show the queue of the board's session items, or switch it

Room:
    !status                         what the daemon knows of the session
    !mode [auto|manual|edits]       show the session's permission mode, or switch it
    !queue <text>                   hold the text until the running turn ends, then send it
    !interrupt                      end the running turn; the session stays
    !stop                           stop the session; the room stays for a resume
    resume                          start a stopped session again
    yes <id> / no <id> [reason]     settle an approval, a question's skip or a plan
    <number>...                     answer the open question (one number per question)

The Operations room, where the board reads the operator's answer to a decision itself:
    answer <id> <number or text>    left to the board
    <number>                        the same, as a reply to a decision's post or in its thread
"""

from __future__ import annotations

import re
from dataclasses import dataclass

OWNER = "sometimeskind"
# Where the issues are, so `new 1224` and `new` need no repo.
DEFAULT_REPO = "homelab"
HARNESSES = ("claude", "agy")
DEFAULT_HARNESS = "claude"

LOBBY_HELP = (
    "The lobby takes:\n"
    "- `new [repo] [issue] [harness]`: a room and its session (repo `name` or `owner/name`, "
    "`homelab` if left out; harness `claude`)\n"
    "- `list`: the rooms\n"
    "- `stop <room>`: stop a room's session\n"
    "- `join <room>`: get back into a room you left\n"
    "- `auto [on|off]`: the queue that starts the board's session items, or switch it"
)

ROOM_HELP = (
    "In a room: `!status`, `!mode [auto|manual|edits]`, `!queue <text>`, `!interrupt`, `!stop`, "
    "`resume`, `yes <id>` / `no <id> [reason]`, and a question's number. Anything else goes to "
    "the session."
)

# room-session's rule for a room name (ucore/rooms/room-session.py in homelab).
ROOM_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$")
MAX_ROOM = 40
# GitHub's owner/name; no name is only dots, since it goes into a URL's path.
_REPO_RE = re.compile(r"^(?:([A-Za-z0-9][A-Za-z0-9_-]*)/)?(?!\.{1,2}$)([A-Za-z0-9_.-]+)$")
_ISSUE_RE = re.compile(r"^#?(\d{1,7})$")
# Claude Code's permission request IDs are five lowercase letters; the daemon's own are too.
ID_RE = re.compile(r"^[a-z]{5}$")


class GrammarError(Exception):
    """Text that looks like a command but isn't a valid one: the message says why."""


@dataclass(frozen=True)
class New:
    repo: str
    issue: int | None
    harness: str


@dataclass(frozen=True)
class List:
    pass


@dataclass(frozen=True)
class Stop:
    room: str


@dataclass(frozen=True)
class Join:
    room: str


@dataclass(frozen=True)
class Auto:
    """Show the queue of session items, or switch its new starts on or off."""

    on: bool | None = None


LobbyCommand = New | List | Stop | Join | Auto


def parse_lobby(text: str) -> LobbyCommand:
    words = text.split()
    if not words:
        raise GrammarError(LOBBY_HELP)
    verb, args = words[0].lower(), words[1:]
    if verb == "list" and not args:
        return List()
    if verb == "auto" and not args:
        return Auto()
    if verb == "auto" and len(args) == 1 and args[0].lower() in ("on", "off"):
        return Auto(args[0].lower() == "on")
    if verb in ("stop", "join") and len(args) == 1:
        if not ROOM_RE.match(args[0]):
            raise GrammarError(f"`{args[0]}` is not a room name.")
        return Stop(args[0]) if verb == "stop" else Join(args[0])
    if verb == "new" and len(args) <= 3:
        return _parse_new(args)
    raise GrammarError(LOBBY_HELP)


def full_repo(text: str) -> str:
    """`owner/name` from a repo given as `name` or `owner/name`."""
    m = _REPO_RE.match(text)
    if not m:
        raise GrammarError(f"`{text}` is not a repo: `name` or `owner/name`.")
    return f"{m.group(1) or OWNER}/{m.group(2)}"


def _parse_new(args: list[str]) -> New:
    # A repo named like an issue number or a harness needs its owner.
    if not args or _ISSUE_RE.match(args[0]) or args[0].lower() in HARNESSES:
        args = [DEFAULT_REPO, *args]
    repo = full_repo(args[0])
    issue: int | None = None
    harness: str | None = None
    for word in args[1:]:
        im = _ISSUE_RE.match(word)
        if im and issue is None and harness is None:
            issue = int(im.group(1))
        elif word.lower() in HARNESSES and harness is None:
            harness = word.lower()
        else:
            raise GrammarError(f"`{word}` is neither an issue number nor a harness.")
    return New(repo=repo, issue=issue, harness=harness or DEFAULT_HARNESS)


def room_base(repo: str) -> str:
    """The repo's part of a room name: its name, lowercased, other characters made dashes."""
    name = repo.rsplit("/", 1)[-1].lower()
    base = re.sub(r"[^a-z0-9]+", "-", name).strip("-")
    return base or "room"


def room_name(repo: str, suffix: str) -> str:
    """`<repo name>-<suffix>`, cut so it fits room-session's 40 characters."""
    base = room_base(repo)[: MAX_ROOM - len(suffix) - 1].rstrip("-") or "room"
    name = f"{base}-{suffix}"
    if not ROOM_RE.match(name):
        raise GrammarError(f"no room name can be made from `{repo}`.")
    return name


@dataclass(frozen=True)
class Status:
    pass


# The modes shift+tab reaches in a room's session. Plan mode isn't one of them.
MODES = ("auto", "manual", "edits")


@dataclass(frozen=True)
class Mode:
    """Show the permission mode, or switch to `want`: one of MODES, or a word that isn't."""

    want: str | None = None


@dataclass(frozen=True)
class Queue:
    """Hold `text` until the running turn ends; empty when none was given."""

    text: str


@dataclass(frozen=True)
class Interrupt:
    pass


@dataclass(frozen=True)
class StopRoom:
    pass


@dataclass(frozen=True)
class Resume:
    pass


@dataclass(frozen=True)
class Settle:
    id: str
    allow: bool
    reason: str = ""


@dataclass(frozen=True)
class Numbers:
    """One word per question; a word is one number, or several joined by commas."""

    choices: tuple[tuple[int, ...], ...]


@dataclass(frozen=True)
class Text:
    text: str


RoomCommand = Status | Mode | Queue | Interrupt | StopRoom | Resume | Settle | Numbers | Text

_NUMBERS_RE = re.compile(r"^\d{1,2}(,\d{1,2})*$")


def parse_room(text: str) -> RoomCommand:
    stripped = text.strip()
    lowered = stripped.lower()
    if lowered == "!status":
        return Status()
    if lowered.split()[:1] == ["!mode"]:
        return Mode(lowered.removeprefix("!mode").strip() or None)
    if lowered.split()[:1] == ["!queue"]:
        return Queue(stripped[len("!queue") :].strip())
    if lowered == "!interrupt":
        return Interrupt()
    if lowered == "!stop":
        return StopRoom()
    if lowered == "resume":
        return Resume()
    words = stripped.split(maxsplit=2)
    if len(words) >= 2 and words[0].lower() in ("yes", "no") and ID_RE.match(words[1].lower()):
        allow = words[0].lower() == "yes"
        reason = words[2].strip() if len(words) == 3 and not allow else ""
        if allow and len(words) == 3:
            return Text(text)
        return Settle(id=words[1].lower(), allow=allow, reason=reason)
    parts = stripped.split()
    if parts and all(_NUMBERS_RE.match(p) for p in parts):
        return Numbers(tuple(tuple(int(n) for n in p.split(",")) for p in parts))
    return Text(text)


# A board item's ID is eight lowercase letters and digits; a phone may capitalise what is typed.
_BOARD_ANSWER_RE = re.compile(r"answer\s+[a-z0-9]{8}\s+\S", re.IGNORECASE)


def is_board_answer(text: str) -> bool:
    """Whether it is `answer <id> <number or text>`, which answers a decision on the board."""
    return _BOARD_ANSWER_RE.match(text.strip()) is not None


def is_number(text: str) -> bool:
    """Whether it is one number and nothing else, which can answer a decision or a question."""
    return re.fullmatch(r"[0-9]+", text.strip()) is not None
