"""The reader as its own process, driven over MCP, against a fake GitHub and a fake board that
listen on loopback."""

from __future__ import annotations

import asyncio
import json
import socket
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import mcp_types as types
import pytest
import uvicorn
from mcp import Client
from mcp.server.context import ServerRequestContext
from mcp.server.lowlevel import Server

from agent_matrix.reader import Failure, full_repo, search_terms

GITHUB_TOKEN = "ghs_firstGithubToken"
BOARD_TOKEN = "board-session-token"

type Asgi = Callable[[Any, Any, Any], Awaitable[None]]


@asynccontextmanager
async def served(app: Asgi) -> AsyncGenerator[str]:
    """The app on a loopback port of its own; yields its address."""
    config = uvicorn.Config(
        app, host="127.0.0.1", port=0, log_config=None, timeout_graceful_shutdown=1
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    async with asyncio.timeout(10):
        while not server.started:
            await asyncio.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


async def answer(send: Any, status: int, body: Any) -> None:
    headers = [(b"content-type", b"application/json")]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": json.dumps(body).encode()})


def headers_of(scope: Any) -> dict[str, str]:
    return {k.decode().lower(): v.decode() for k, v in scope["headers"]}


def issue(number: int, title: str, **more: Any) -> dict[str, Any]:
    return {
        "number": number,
        "title": title,
        "state": "open",
        "html_url": f"https://github.com/sometimeskind/homelab/issues/{number}",
        "repository_url": "https://api.github.com/repos/sometimeskind/homelab",
        "updated_at": "2026-12-25T10:00:00Z",
        "comments": 0,
        "labels": [{"name": "rooms"}],
        "user": {"login": "tom"},
        "body": "What it is about.",
        **more,
    }


@dataclass
class FakeGitHub:
    token: str = GITHUB_TOKEN
    requests: list[tuple[str, str, dict[str, str]]] = field(
        default_factory=list[tuple[str, str, dict[str, str]]]
    )
    issues: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    comments: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    found: dict[str, Any] = field(default_factory=dict[str, Any])
    fail: int = 0
    stall: float = 0

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            return
        params = {k: v[0] for k, v in parse_qs(scope["query_string"].decode()).items()}
        path: str = scope["path"]
        self.requests.append((scope["method"], path, params))
        await asyncio.sleep(self.stall)
        auth = headers_of(scope).get("authorization", "")
        if self.fail:
            await answer(send, self.fail, {"message": f"broken for {auth}"})
        elif auth != f"Bearer {self.token}":
            await answer(send, 401, {"message": f"Bad credentials: {auth}"})
        elif path == "/search/issues":
            await answer(send, 200, self.found)
        elif path.endswith("/comments"):
            size, page = int(params["per_page"]), int(params["page"])
            await answer(send, 200, self.comments[size * (page - 1) : size * page])
        elif path in self.issues:
            await answer(send, 200, self.issues[path])
        else:
            await answer(send, 404, {"message": "Not Found"})


@dataclass
class FakeBoard:
    """An MCP server with the board's two read tools and one that writes."""

    token: str = BOARD_TOKEN
    calls: list[tuple[str, dict[str, Any]]] = field(
        default_factory=list[tuple[str, dict[str, Any]]]
    )
    sessions: set[str] = field(default_factory=set[str])
    items: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    fail: int = 0
    stall: float = 0

    def app(self) -> Asgi:
        server: Server[Any] = Server(
            "board", on_list_tools=self._list_tools, on_call_tool=self._call_tool
        )
        inner = server.streamable_http_app()

        async def outer(scope: Any, receive: Any, send: Any) -> None:
            if scope["type"] == "http":
                headers = headers_of(scope)
                self.sessions.add(headers.get("x-factory-board-session", ""))
                if self.fail:
                    await answer(send, self.fail, {})
                    return
                if headers.get("authorization") != f"Bearer {self.token}":
                    await answer(send, 401, {"error": headers.get("authorization")})
                    return
            await inner(scope, receive, send)

        return outer

    async def _list_tools(
        self, ctx: ServerRequestContext[Any], params: types.PaginatedRequestParams | None
    ) -> types.ListToolsResult:
        names = ["list_items", "get_item", "create_item"]
        return types.ListToolsResult(
            tools=[types.Tool(name=n, input_schema={"type": "object"}) for n in names]
        )

    async def _call_tool(
        self, ctx: ServerRequestContext[Any], params: types.CallToolRequestParams
    ) -> types.CallToolResult:
        args = params.arguments or {}
        self.calls.append((params.name, args))
        await asyncio.sleep(self.stall)
        if params.name == "list_items":
            data: dict[str, Any] = {"items": self.items}
        else:
            found = [i for i in self.items if i["id"] == args["item_id"]]
            if not found:
                text = types.TextContent(type="text", text="no item has that ID")
                return types.CallToolResult(content=[text], is_error=True)
            data = found[0]
        text = types.TextContent(type="text", text=json.dumps(data))
        return types.CallToolResult(content=[text], structured_content=data)


@dataclass
class Reader:
    port: int
    log_file: Path
    github_token_file: Path
    board_token_file: Path

    async def call(self, tool: str, **args: Any) -> tuple[bool, str]:
        """Whether the tool answered with an error, and its text."""
        async with Client(f"http://127.0.0.1:{self.port}/mcp") as client:
            result = await client.call_tool(tool, args)
        [content] = result.content
        assert isinstance(content, types.TextContent)
        for token in (GITHUB_TOKEN, BOARD_TOKEN):
            assert token not in content.text
        return bool(result.is_error), content.text

    async def ok(self, tool: str, **args: Any) -> str:
        error, text = await self.call(tool, **args)
        assert not error, text
        return text

    async def error(self, tool: str, **args: Any) -> str:
        error, text = await self.call(tool, **args)
        assert error, text
        return text


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@asynccontextmanager
async def running(tmp_path: Path, github_url: str, board_url: str) -> AsyncGenerator[Reader]:
    reader = Reader(
        free_port(), tmp_path / "log", tmp_path / "github-token", tmp_path / "board-token"
    )
    reader.github_token_file.write_text(GITHUB_TOKEN + "\n")
    reader.board_token_file.write_text(BOARD_TOKEN + "\n")
    options = {
        "--port": str(reader.port),
        "--github-url": github_url,
        "--github-token-file": str(reader.github_token_file),
        "--board-url": f"{board_url}/mcp",
        "--board-token-file": str(reader.board_token_file),
        "--timeout": "3",
    }
    with reader.log_file.open("wb") as log:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "agent_matrix.reader",
            *(word for option in options.items() for word in option),
            stdout=log,
            stderr=log,
        )
    try:
        async with asyncio.timeout(20):
            while True:
                assert proc.returncode is None, reader.log_file.read_text()
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", reader.port)
                except OSError:
                    await asyncio.sleep(0.05)
                else:
                    writer.close()
                    break
        yield reader
    finally:
        if proc.returncode is None:
            proc.terminate()
        await asyncio.wait_for(proc.wait(), 10)
    # Whatever the test did, no token is in the log.
    logged = reader.log_file.read_text()
    assert GITHUB_TOKEN not in logged
    assert BOARD_TOKEN not in logged


@pytest.fixture
def github() -> FakeGitHub:
    return FakeGitHub()


@pytest.fixture
def board() -> FakeBoard:
    return FakeBoard()


@pytest.fixture
async def reader(tmp_path: Path, github: FakeGitHub, board: FakeBoard) -> AsyncIterator[Reader]:
    async with (
        served(github) as github_url,
        served(board.app()) as board_url,
        running(tmp_path, github_url, board_url) as r,
    ):
        yield r
    assert {method for method, _, _ in github.requests} <= {"GET"}
    assert {name for name, _ in board.calls} <= {"list_items", "get_item"}
    assert board.sessions <= {"lobby"}


async def test_it_has_exactly_the_four_reading_tools(reader: Reader) -> None:
    async with Client(f"http://127.0.0.1:{reader.port}/mcp") as client:
        tools = (await client.list_tools()).tools
    assert sorted(t.name for t in tools) == [
        "list_items",
        "search_issues",
        "show_issue",
        "show_item",
    ]


async def test_it_listens_on_loopback_only(reader: Reader) -> None:
    listening: list[str] = []
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        for line in Path(table).read_text().splitlines()[1:]:
            local, state = line.split()[1], line.split()[3]
            address, port = local.split(":")
            if state == "0A" and int(port, 16) == reader.port:
                listening.append(address)
    assert listening == ["0100007F"]  # 127.0.0.1, and nothing on IPv6


# --- GitHub ---------------------------------------------------------------------------------


async def test_search_issues(reader: Reader, github: FakeGitHub) -> None:
    github.found = {
        "total_count": 45,
        "incomplete_results": False,
        "items": [issue(12, "The lobby answers")],
    }
    text = await reader.ok("search_issues", words="lobby repo:other/thing", state="open")
    assert "sometimeskind/homelab#12: The lobby answers (open" in text
    assert "45 issues match. Cut: the best 1 are shown." in text
    [(_, path, params)] = github.requests
    assert path == "/search/issues"
    assert params["q"] == 'lobby "repo:other/thing" is:issue user:sometimeskind state:open'

    await reader.ok("search_issues", words="lobby", repo="sometimeskind/agent-matrix")
    assert github.requests[1][2]["q"] == "lobby is:issue repo:sometimeskind/agent-matrix"


async def test_a_search_that_finds_nothing_or_not_all_says_so(
    reader: Reader, github: FakeGitHub
) -> None:
    github.found = {"total_count": 0, "incomplete_results": True, "items": []}
    text = await reader.ok("search_issues", words="lobby")
    assert "0 issues match." in text
    assert "there may be more" in text


async def test_show_issue(reader: Reader, github: FakeGitHub) -> None:
    github.issues["/repos/sometimeskind/homelab/issues/12"] = issue(12, "The lobby", comments=1)
    github.comments = [
        {"created_at": "2026-12-25T11:00:00Z", "user": {"login": "ann"}, "body": "I saw it too."}
    ]
    text = await reader.ok("show_issue", number=12)
    for part in ("sometimeskind/homelab#12: The lobby", "open", "rooms", "What it is about."):
        assert part in text
    assert "ann" in text
    assert "I saw it too." in text
    assert "Cut" not in text


async def test_a_long_issue_is_cut_and_says_so(reader: Reader, github: FakeGitHub) -> None:
    path = "/repos/sometimeskind/agent-matrix/issues/3"
    github.issues[path] = issue(3, "Long", comments=205, body="b" * 20_000)
    github.comments = [
        {"created_at": "2026-12-25T11:00:00Z", "user": None, "body": f"<{n}>" + "c" * 5_000}
        for n in range(205)
    ]
    text = await reader.ok("show_issue", number=3, repo="agent-matrix")
    assert len(text) < 41_000
    assert "[Cut: the first 15000 of 20000 characters are shown.]" in text
    assert "Comments: 205. Cut: the last" in text
    assert "<204>" in text
    assert "<0>" not in text
    assert [p.get("page") for _, _, p in github.requests] == [None, "2", "3"]


async def test_a_repo_of_another_owner_is_refused(reader: Reader, github: FakeGitHub) -> None:
    for repo in ("other/homelab", "sometimeskind/homelab/../../other/thing", "sometimeskind/.."):
        assert "refused" in await reader.error("show_issue", number=1, repo=repo)
        assert "refused" in await reader.error("search_issues", words="lobby", repo=repo)
    assert github.requests == []


@pytest.mark.parametrize("status", [301, 401, 403, 404, 500])
async def test_a_failing_github_is_an_error(
    reader: Reader, github: FakeGitHub, status: int
) -> None:
    github.fail = status
    assert f"GitHub failed: HTTP {status}" in await reader.error("search_issues", words="x")
    assert f"GitHub failed: HTTP {status}" in await reader.error("show_issue", number=1)


async def test_an_answer_that_isnt_githubs_is_an_error(reader: Reader, github: FakeGitHub) -> None:
    github.found = {"message": "hello"}
    assert "GitHub failed" in await reader.error("search_issues", words="x")


# --- the board ------------------------------------------------------------------------------


async def test_the_boards_tools(reader: Reader, board: FakeBoard) -> None:
    board.items = [{"id": "abc", "summary": "Press the button"}]
    assert json.loads(await reader.ok("list_items")) == {"items": board.items}
    await reader.ok("list_items", include_deferred=True)
    assert json.loads(await reader.ok("show_item", item_id="abc")) == board.items[0]
    assert board.calls == [
        ("list_items", {"include_deferred": False}),
        ("list_items", {"include_deferred": True}),
        ("get_item", {"item_id": "abc"}),
    ]
    assert board.sessions == {"lobby"}


async def test_the_boards_refusal_is_an_error(reader: Reader) -> None:
    text = await reader.error("show_item", item_id="nope")
    assert text == "the board refused get_item: no item has that ID"


async def test_a_long_list_is_cut_and_says_so(reader: Reader, board: FakeBoard) -> None:
    board.items = [{"id": str(n), "summary": "s" * 1_000} for n in range(100)]
    text = await reader.ok("list_items")
    assert len(text) < 41_000
    assert "[Cut: the first 40000 of " in text


@pytest.mark.parametrize("status", [401, 500, 503])
async def test_a_failing_board_is_an_error(reader: Reader, board: FakeBoard, status: int) -> None:
    board.fail = status
    assert f"the board failed: HTTP {status}" in await reader.error("list_items")
    assert f"the board failed: HTTP {status}" in await reader.error("show_item", item_id="abc")


# --- both -----------------------------------------------------------------------------------


async def test_a_timeout_is_an_error(reader: Reader, github: FakeGitHub, board: FakeBoard) -> None:
    github.stall = board.stall = 6
    texts = await asyncio.gather(
        reader.error("search_issues", words="x"), reader.error("list_items")
    )
    assert texts == ["GitHub failed: no answer in time", "the board failed: no answer in time"]


async def test_unreachable_servers_are_an_error(tmp_path: Path) -> None:
    nowhere = f"http://127.0.0.1:{free_port()}"
    async with running(tmp_path, nowhere, nowhere) as reader:
        github, board = "GitHub failed: ConnectError", "the board failed: ConnectError"
        assert await reader.error("search_issues", words="x") == github
        assert await reader.error("show_issue", number=1) == github
        assert await reader.error("list_items") == board
        assert await reader.error("show_item", item_id="abc") == board


async def test_a_changed_token_file_is_used_by_the_next_call(
    reader: Reader, github: FakeGitHub, board: FakeBoard
) -> None:
    github.found = {"total_count": 0, "incomplete_results": False, "items": []}
    await reader.ok("search_issues", words="x")
    await reader.ok("list_items")

    github.token, board.token = "ghs_second", "board-second"
    # Both answer 401 now, and put the token they were sent in the answer.
    assert "HTTP 401" in await reader.error("search_issues", words="x")
    assert "HTTP 401" in await reader.error("list_items")

    reader.github_token_file.write_text("ghs_second\n")
    reader.board_token_file.write_text("board-second\n")
    await reader.ok("search_issues", words="x")
    await reader.ok("list_items")
    logged = reader.log_file.read_text()
    assert "ghs_second" not in logged
    assert "board-second" not in logged


async def test_a_token_in_an_answer_is_taken_out(
    reader: Reader, github: FakeGitHub, board: FakeBoard
) -> None:
    """Reader.call checks every result for the tokens."""
    path = "/repos/sometimeskind/homelab/issues/12"
    github.issues[path] = issue(12, "Leak", body=f"it is {GITHUB_TOKEN}")
    board.items = [{"id": "abc", "summary": BOARD_TOKEN}]
    assert "it is [token]" in await reader.ok("show_issue", number=12)
    assert "[token]" in await reader.ok("list_items")


async def test_a_token_file_without_a_token_is_an_error(
    reader: Reader, github: FakeGitHub, board: FakeBoard
) -> None:
    # The HTTP client's own error for a header like the first would quote the token.
    reader.github_token_file.write_text(f"{GITHUB_TOKEN}\n{GITHUB_TOKEN}\n")
    reader.board_token_file.unlink()
    assert "GitHub was not asked" in await reader.error("search_issues", words="x")
    assert "the board was not asked" in await reader.error("list_items")
    assert github.requests == []
    assert board.calls == []


async def test_wrong_arguments_are_an_error(reader: Reader, github: FakeGitHub) -> None:
    assert "number" in await reader.error("show_issue", number=0)
    assert "assignee" in await reader.error("search_issues", words="x", assignee="tom")
    assert "no such tool" in await reader.error("create_item")
    assert github.requests == []


@pytest.mark.parametrize(
    ("words", "terms"),
    [
        ("room channel", "room channel"),
        ('"room channel" lost', '"room channel" lost'),
        ("agent-matrix v2.0", "agent-matrix v2.0"),
        ("a OR b", "a or b"),
        ("-label:x", '"-label:x"'),
        ("x) OR (user:other", '"x)" or "(user:other"'),
        ('x" user:other', 'x "user:other"'),
        ("x -- ?", "x"),
    ],
)
def test_search_terms_hold_no_qualifier(words: str, terms: str) -> None:
    assert search_terms(words) == terms


def test_a_search_without_words_is_refused() -> None:
    with pytest.raises(Failure):
        search_terms(' "" - ')


def test_a_repo_with_or_without_its_owner() -> None:
    assert full_repo("agent-matrix") == "sometimeskind/agent-matrix"
    assert full_repo("SometimesKind/factory") == "sometimeskind/factory"
    for repo in ("other/factory", "/factory", "", "a b", ".."):
        with pytest.raises(Failure):
            full_repo(repo)
