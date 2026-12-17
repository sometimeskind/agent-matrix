"""Write the two files a room's session is started with, and print its command line.

- `mcp.json`: the channel as the only MCP server (`--strict-mcp-config`), with the room's
  identity in its environment. The hooks read the same identity from the session's own
  environment, so the command line sets it there too.
- `settings.json`: the hooks, loaded with `--settings`. The question and plan hooks get a
  timeout longer than the hook's own wait, so the hook, not Claude Code, gives up first.

The session runs with `--setting-sources project,local`, which keeps the user's own hooks
(moshi-hook) out of it; the worktree's project settings still apply.
"""

from __future__ import annotations

import argparse
import json
import shlex
import shutil
import sys
from pathlib import Path
from typing import Any

from agent_matrix.channel import NAME, REPLY_TOOL_ID
from agent_matrix.hook import DEFAULT_WAIT, ENV_WAIT
from agent_matrix.protocol import ENV_ROOM, ENV_SOCKET, ENV_TOKEN_FILE

REPORT_TIMEOUT = 10


def _command(name: str) -> str:
    return shutil.which(name) or name


def mcp_config(room: str, socket: str, token_file: str) -> dict[str, Any]:
    return {
        "mcpServers": {
            NAME: {
                "type": "stdio",
                "command": _command("agent-matrix-channel"),
                "args": [],
                "env": {ENV_ROOM: room, ENV_SOCKET: socket, ENV_TOKEN_FILE: token_file},
            }
        }
    }


def settings(wait: float = DEFAULT_WAIT) -> dict[str, Any]:
    hook = _command("agent-matrix-hook")

    def entry(timeout: float, matcher: str | None = None) -> list[dict[str, Any]]:
        e: dict[str, Any] = {
            "hooks": [{"type": "command", "command": hook, "timeout": int(timeout)}]
        }
        if matcher is not None:
            e = {"matcher": matcher, **e}
        return [e]

    return {
        "hooks": {
            "SessionStart": entry(REPORT_TIMEOUT),
            "UserPromptSubmit": entry(REPORT_TIMEOUT),
            "Stop": entry(REPORT_TIMEOUT),
            "PreToolUse": entry(wait + 60, matcher="AskUserQuestion|ExitPlanMode"),
        }
    }


def command_line(out: Path, extra: list[str] | None = None) -> list[str]:
    return [
        "claude",
        "--dangerously-load-development-channels",
        f"server:{NAME}",
        "--mcp-config",
        str(out / "mcp.json"),
        "--strict-mcp-config",
        "--settings",
        str(out / "settings.json"),
        "--setting-sources",
        "project,local",
        "--allowedTools",
        REPLY_TOOL_ID,
        *(extra or []),
    ]


def main() -> None:
    p = argparse.ArgumentParser(prog="agent-matrix-config", description=__doc__)
    p.add_argument(
        "--out", required=True, type=Path, help="directory for mcp.json and settings.json"
    )
    p.add_argument("--room", required=True)
    p.add_argument("--socket", required=True, help="the daemon's socket, as the session sees it")
    p.add_argument(
        "--token-file", required=True, help="the room's token file, as the session sees it"
    )
    p.add_argument("--wait", type=float, default=DEFAULT_WAIT, help="how long a question waits (s)")
    args = p.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    mcp = mcp_config(args.room, args.socket, args.token_file)
    (args.out / "mcp.json").write_text(json.dumps(mcp, indent=2) + "\n")
    (args.out / "settings.json").write_text(json.dumps(settings(args.wait), indent=2) + "\n")
    env = f"{ENV_ROOM}={args.room} {ENV_SOCKET}={args.socket} {ENV_TOKEN_FILE}={args.token_file}"
    if args.wait != DEFAULT_WAIT:
        env += f" {ENV_WAIT}={args.wait:g}"
    print(f"{env} {shlex.join(command_line(args.out))}", file=sys.stdout)


if __name__ == "__main__":
    main()
