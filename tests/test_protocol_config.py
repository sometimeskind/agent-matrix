from __future__ import annotations

from pathlib import Path

import pytest

from agent_matrix import config
from agent_matrix.hook import DEFAULT_WAIT
from agent_matrix.protocol import (
    MAX_FRAME,
    Identity,
    IdentityError,
    ProtocolError,
    decode,
    encode,
)


def test_a_frame_round_trips() -> None:
    frame = {"type": "reply", "text": "héllo\nworld"}
    data = encode(frame)
    assert data.endswith(b"\n") and data.count(b"\n") == 1
    assert decode(data) == frame


@pytest.mark.parametrize("line", [b"[]\n", b'{"no":"type"}\n', b"nope\n", b"\xff\n"])
def test_a_bad_frame_is_refused(line: bytes) -> None:
    with pytest.raises(ProtocolError):
        decode(line)


def test_a_frame_too_long_is_refused() -> None:
    with pytest.raises(ProtocolError):
        encode({"type": "reply", "text": "x" * MAX_FRAME})


def test_identity_from_env(tmp_path: Path) -> None:
    token = tmp_path / "t"
    token.write_text("abc\n")
    env = {
        "AGENT_MATRIX_SOCKET": "/s",
        "AGENT_MATRIX_ROOM": "r",
        "AGENT_MATRIX_TOKEN_FILE": str(token),
    }
    identity = Identity.from_env(env)
    assert identity == Identity(room="r", token="abc", socket="/s")
    hello = identity.hello("hook")
    assert (hello["type"], hello["room"], hello["token"], hello["role"]) == (
        "hello",
        "r",
        "abc",
        "hook",
    )

    with pytest.raises(IdentityError, match="AGENT_MATRIX_ROOM"):
        Identity.from_env({**env, "AGENT_MATRIX_ROOM": ""})
    with pytest.raises(IdentityError):
        Identity.from_env({**env, "AGENT_MATRIX_TOKEN_FILE": str(tmp_path / "missing")})
    token.write_text("\n")
    with pytest.raises(IdentityError, match="empty"):
        Identity.from_env(env)


def test_the_waiting_hooks_outlast_their_own_wait() -> None:
    hooks = config.settings(wait=100)["hooks"]
    pre = hooks["PreToolUse"][0]
    assert pre["matcher"] == "AskUserQuestion|ExitPlanMode"
    assert pre["hooks"][0]["timeout"] > 100
    assert config.settings()["hooks"]["PreToolUse"][0]["hooks"][0]["timeout"] > DEFAULT_WAIT
    assert set(hooks) == {"SessionStart", "UserPromptSubmit", "Stop", "PreToolUse"}


def test_the_command_line_isolates_the_session(tmp_path: Path) -> None:
    line = config.command_line(tmp_path)
    for flag in ("--strict-mcp-config", "--dangerously-load-development-channels"):
        assert flag in line
    assert line[line.index("--setting-sources") + 1] == "project,local"
    allowed = line[line.index("--allowedTools") + 1]
    assert allowed == "mcp__agent-matrix__reply,mcp__agent-matrix__watch_pr"
    assert line[line.index("--dangerously-load-development-channels") + 1] == "server:agent-matrix"
    mcp = config.mcp_config("r", "/s", "/t")["mcpServers"]
    assert list(mcp) == ["agent-matrix"]
    assert mcp["agent-matrix"]["env"]["AGENT_MATRIX_ROOM"] == "r"
