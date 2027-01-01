"""The hook client as Claude Code runs it: a process with the hook input on stdin."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from agent_matrix.stub import Stub
from tests.conftest import ROOM

QUESTIONS = [
    {
        "question": "Which colour?",
        "header": "Colour",
        "multiSelect": False,
        "options": [
            {"label": "Green", "description": "g"},
            {"label": "Blue", "description": "b"},
        ],
    }
]


async def run_hook(env: dict[str, str], event: dict[str, Any], **overrides: str) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "agent_matrix.hook",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={**env, **overrides},
    )
    out, _ = await asyncio.wait_for(proc.communicate(json.dumps(event).encode()), 30)
    assert proc.returncode is not None
    return proc.returncode, out.decode()


def ask(tool: str, tool_input: dict[str, Any]) -> dict[str, Any]:
    return {
        "hook_event_name": "PreToolUse",
        "session_id": "s1",
        "tool_name": tool,
        "tool_use_id": "toolu_1",
        "tool_input": tool_input,
    }


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        (
            {"hook_event_name": "SessionStart", "session_id": "s1", "source": "startup"},
            {"event": "SessionStart", "session_id": "s1", "source": "startup"},
        ),
        (
            {"hook_event_name": "UserPromptSubmit", "session_id": "s1", "prompt": "secret"},
            {"event": "UserPromptSubmit", "session_id": "s1"},
        ),
        (
            {"hook_event_name": "UserPromptSubmit", "session_id": "s1", "permission_mode": "auto"},
            {"event": "UserPromptSubmit", "session_id": "s1", "mode": "auto"},
        ),
        (
            {"hook_event_name": "Stop", "session_id": "s1", "last_assistant_message": "Done."},
            {"event": "Stop", "session_id": "s1", "last_assistant_message": "Done."},
        ),
    ],
)
async def test_lifecycle_events_are_reported(
    env: dict[str, str], stub: Stub, event: dict[str, Any], expected: dict[str, Any]
) -> None:
    code, out = await run_hook(env, event)
    assert (code, out) == (0, "")
    got = await stub.wait_for(lambda e: e["type"] == "event")
    assert {k: got[k] for k in expected} == expected
    assert "prompt" not in got


async def test_a_question_is_answered_from_the_room(env: dict[str, str], stub: Stub) -> None:
    hook = asyncio.create_task(run_hook(env, ask("AskUserQuestion", {"questions": QUESTIONS})))
    q = await stub.wait_for(lambda e: e["type"] == "question")
    assert q["questions"] == QUESTIONS and q["tool_use_id"] == "toolu_1"
    assert await stub.answer(ROOM, {"Which colour?": "Green"})

    code, out = await hook
    assert code == 0
    assert json.loads(out) == {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "allow",
            "updatedInput": {"questions": QUESTIONS, "answers": {"Which colour?": "Green"}},
        }
    }


@pytest.mark.parametrize(
    ("behavior", "message", "expected"),
    [
        ("allow", "", {"permissionDecision": "allow"}),
        (
            "deny",
            "Keep step 2 smaller.",
            {"permissionDecision": "deny", "permissionDecisionReason": "Keep step 2 smaller."},
        ),
    ],
)
async def test_a_plan_is_settled_from_the_room(
    env: dict[str, str], stub: Stub, behavior: str, message: str, expected: dict[str, str]
) -> None:
    hook = asyncio.create_task(run_hook(env, ask("ExitPlanMode", {"plan": "1. do it"})))
    plan = await stub.wait_for(lambda e: e["type"] == "plan")
    assert plan["plan"] == "1. do it"
    assert await stub.verdict(ROOM, behavior, message)

    code, out = await hook
    assert code == 0
    assert json.loads(out) == {"hookSpecificOutput": {"hookEventName": "PreToolUse", **expected}}


async def test_other_tools_are_left_alone(env: dict[str, str], stub: Stub) -> None:
    assert await run_hook(env, ask("Bash", {"command": "ls"})) == (0, "")
    assert not [e for e in stub.events if e["type"] == "connected"]


# Each of these makes no decision: the prompt stays in the terminal.


async def test_no_daemon(env: dict[str, str]) -> None:
    start = time.monotonic()
    assert await run_hook(env, ask("AskUserQuestion", {"questions": QUESTIONS})) == (0, "")
    assert time.monotonic() - start < 10


async def test_no_room_in_the_environment(env: dict[str, str], stub: Stub) -> None:
    event = ask("AskUserQuestion", {"questions": QUESTIONS})
    assert await run_hook(env, event, AGENT_MATRIX_ROOM="") == (0, "")


async def test_a_wrong_token(env: dict[str, str], stub: Stub, short_dir: Path) -> None:
    other = short_dir / "other"
    other.write_text("wrong\n")
    event = ask("AskUserQuestion", {"questions": QUESTIONS})
    assert await run_hook(env, event, AGENT_MATRIX_TOKEN_FILE=str(other)) == (0, "")
    await stub.wait_for(lambda e: e["type"] == "refused")


async def test_a_timeout(env: dict[str, str], stub: Stub) -> None:
    event = ask("AskUserQuestion", {"questions": QUESTIONS})
    assert await run_hook(env, event, AGENT_MATRIX_WAIT="1") == (0, "")
    await stub.wait_for(lambda e: e["type"] == "abandoned")


async def test_the_daemon_going_away_while_it_waits(env: dict[str, str], stub: Stub) -> None:
    hook = asyncio.create_task(run_hook(env, ask("ExitPlanMode", {"plan": "p"})))
    await stub.wait_for(lambda e: e["type"] == "plan")
    await stub.stop()
    assert await hook == (0, "")


async def test_an_answer_of_the_wrong_kind(env: dict[str, str], stub: Stub) -> None:
    hook = asyncio.create_task(run_hook(env, ask("AskUserQuestion", {"questions": QUESTIONS})))
    await stub.wait_for(lambda e: e["type"] == "question")
    pending = stub._pending[0]  # pyright: ignore[reportPrivateUsage]
    pending.writer.write(b'{"type":"verdict","behavior":"allow"}\n')
    await pending.writer.drain()
    assert await hook == (0, "")


async def test_input_that_is_not_json(env: dict[str, str]) -> None:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "agent_matrix.hook",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        env=env,
    )
    out, _ = await proc.communicate(b"not json")
    assert (proc.returncode, out) == (0, b"")
