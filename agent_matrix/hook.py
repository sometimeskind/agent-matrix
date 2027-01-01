"""The hook client: one process per hook call, reading Claude Code's hook input on stdin.

- `SessionStart`, `UserPromptSubmit` and `Stop` report to the daemon and return at once.
  `Stop` carries `last_assistant_message`, for a turn the model ended without calling reply.
- `PreToolUse` on `AskUserQuestion` sends the questions and waits for the room's answers,
  then allows the tool with `updatedInput.answers`: no dialog is shown.
- `PreToolUse` on `ExitPlanMode` sends the plan and waits for the room's verdict.

Whatever goes wrong (no room in the environment, the daemon unreachable or refusing, a
timeout, a malformed answer), the hook prints nothing and exits 0: Claude Code then makes no
decision from the hook, and the prompt stays in the terminal. It never approves on its own.
"""

from __future__ import annotations

import json
import os
import socket
import sys
from typing import Any

from agent_matrix.protocol import (
    MAX_FRAME,
    Frame,
    Identity,
    IdentityError,
    ProtocolError,
    decode,
    encode,
)

ENV_WAIT = "AGENT_MATRIX_WAIT"
# How long a question or a plan waits for the room, in seconds. The hook's `timeout` in the
# settings must be longer, or Claude Code kills the hook first (agent-matrix-config does it).
DEFAULT_WAIT = 3000.0
CONNECT_TIMEOUT = 2.0

REPORTED = ("SessionStart", "UserPromptSubmit", "Stop")
ASKED = {"AskUserQuestion": "question", "ExitPlanMode": "plan"}


class NoAnswer(Exception):
    """The room gave no usable answer: make no decision."""


def _connect(identity: Identity) -> tuple[socket.socket, Any]:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(CONNECT_TIMEOUT)
    try:
        sock.connect(identity.socket)
        sock.sendall(encode(identity.hello("hook")))
        reader = sock.makefile("rb")
        answer = _read(reader)
    except (OSError, ProtocolError) as e:
        sock.close()
        raise NoAnswer(f"daemon: {e}") from e
    if answer["type"] != "welcome":
        sock.close()
        raise NoAnswer(f"daemon refused: {answer.get('reason')}")
    return sock, reader


def _read(reader: Any) -> Frame:
    line = reader.readline(MAX_FRAME + 1)
    if not line:
        raise ProtocolError("connection closed")
    return decode(line)


def _report(identity: Identity, event: dict[str, Any]) -> None:
    name = event["hook_event_name"]
    frame: Frame = {"type": "event", "event": name, "session_id": event.get("session_id")}
    if isinstance(event.get("permission_mode"), str):
        frame["mode"] = event["permission_mode"]
    if name == "SessionStart":
        frame["source"] = event.get("source")
    elif name == "Stop":
        frame["last_assistant_message"] = event.get("last_assistant_message")
    sock, _ = _connect(identity)
    with sock:
        try:
            sock.sendall(encode(frame))
        except OSError as e:
            raise NoAnswer(f"daemon: {e}") from e


def _ask(identity: Identity, event: dict[str, Any], wait: float) -> dict[str, Any]:
    tool = event["tool_name"]
    tool_input: dict[str, Any] = event.get("tool_input") or {}
    frame: Frame = {
        "type": ASKED[tool],
        "session_id": event.get("session_id"),
        "tool_use_id": event.get("tool_use_id"),
    }
    if tool == "AskUserQuestion":
        frame["questions"] = tool_input.get("questions") or []
    else:
        frame["plan"] = tool_input.get("plan", "")

    sock, reader = _connect(identity)
    with sock:
        try:
            sock.sendall(encode(frame))
            sock.settimeout(wait)
            answer = _read(reader)
        except (OSError, ProtocolError) as e:
            raise NoAnswer(f"no answer: {e}") from e
    return _decision(tool, tool_input, answer)


def _decision(tool: str, tool_input: dict[str, Any], answer: Frame) -> dict[str, Any]:
    out: dict[str, Any] = {"hookEventName": "PreToolUse"}
    if tool == "AskUserQuestion":
        answers = answer.get("answers")
        if answer["type"] != "answer" or not isinstance(answers, dict) or not answers:
            raise NoAnswer(f"not an answer: {answer['type']}")
        out["permissionDecision"] = "allow"
        out["updatedInput"] = {**tool_input, "answers": answers}
    else:
        behavior = answer.get("behavior")
        if answer["type"] != "verdict" or behavior not in ("allow", "deny"):
            raise NoAnswer(f"not a verdict: {answer['type']}")
        out["permissionDecision"] = behavior
        message = answer.get("message")
        if isinstance(message, str) and message:
            out["permissionDecisionReason"] = message
    return {"hookSpecificOutput": out}


def run(event: dict[str, Any], env: dict[str, str] | None = None) -> dict[str, Any] | None:
    """The hook's output for one event, or None to make no decision."""
    env = dict(os.environ) if env is None else env
    try:
        identity = Identity.from_env(env)
        wait = float(env.get(ENV_WAIT) or DEFAULT_WAIT)
        name = event.get("hook_event_name")
        if name in REPORTED:
            _report(identity, event)
        elif name == "PreToolUse" and event.get("tool_name") in ASKED:
            return _ask(identity, event, wait)
    except (IdentityError, NoAnswer, ValueError) as e:
        print(f"agent-matrix-hook: {e}", file=sys.stderr)
    return None


def main() -> None:
    try:
        event = json.load(sys.stdin)
    except ValueError:
        sys.exit(0)
    if not isinstance(event, dict):
        sys.exit(0)
    out = run(event)  # pyright: ignore[reportUnknownArgumentType]
    if out is not None:
        json.dump(out, sys.stdout)
    sys.exit(0)


if __name__ == "__main__":
    main()
