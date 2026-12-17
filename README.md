# agent-matrix

The homelab's working rooms ([homelab#3249](https://github.com/sometimeskind/homelab/issues/3249)): the pieces that run inside a room's Claude Code session and talk to the lobby daemon over a unix socket.

- **`agent-matrix-channel`**: an MCP server Claude Code loads as a development channel. It carries the room's messages into the session, the session's `reply` calls out, and every permission prompt out to the daemon by its five-letter `request_id`, with the daemon's `allow` or `deny` back.
- **`agent-matrix-hook`**: Claude Code's hooks. `SessionStart`, `UserPromptSubmit` and `Stop` report to the daemon. `PreToolUse` on `AskUserQuestion` waits for the room's answers, and on `ExitPlanMode` for its verdict.
- **`agent-matrix-stub`**: the daemon's side of the protocol with no Matrix behind it, for the tests and for live checks.
- **`agent-matrix-config`**: writes a session's `mcp.json` and `settings.json` and prints its command line.

- **The lobby daemon** (homelab#4021, chunk 8 of homelab#3249): the one process that holds `@pilot`'s Matrix connection and links it to the rooms' sessions. Its core is here (`daemon`, `grammar`, `store`, `host`); its Matrix side comes next.

The session's container is chunk 7 (homelab#3998).

## The daemon

The core takes the operator's lobby messages, room messages and reactions from the chat side and answers through a `Chat` interface. It starts and reads sessions through a `SessionHost`, which is homelab's `room-session` (`ucore/rooms/room-session.py`) through the libpod socket.

**Its volume** holds a directory per room and the room map:

```
<root>/state.json              the rooms it made, and the chat side's keys
<root>/rooms/<room>/token      made once, with the room
<root>/rooms/<room>/daemon.sock
```

A room's pod mounts its own `rooms/<room>`, read-only, at `/rooms/<room>/agent-matrix` (a `subPath` of the daemon's volume). The daemon's mounts never change, so a room made while it runs needs no restart. A room can't change its token or plant a symlink there, and it can't see another room's directory. A missing directory fails the pod's start, so the daemon makes it before it starts the session. Tried on pilot on 2026-12-17 (podman 6.2.1, SELinux enforcing): a room at another MCS level read its token and connected, and couldn't write.

**The lobby** takes `new <repo> [issue] [harness]`, `list` and `stop <room>` (`grammar.py`). A room is named `<repo name>-<issue>`, or `<repo name>-<n>` without an issue.

**A room** takes `!status`, `!stop`, `resume`, `yes <id>` / `no <id> [reason]` and a question's numbers. Anything else goes to the session.

**What it decides:**

- An approval, a question or a plan gets a five-letter ID and a message in the room. The first answer counts, and a later one gets a notice. Nothing is settled on a timeout.
- A permission's answer that doesn't reach the channel leaves it open. A replayed request that was settled gets its answer again, not a new message.
- A plan is allowed by the dialog's keys, read from the screen (`Yes, manually approve edits`), and denied through the hook with the operator's reason.
- A turn's typing indicator runs from `UserPromptSubmit` to `Stop`. A turn that ends without a `reply` posts its last message.
- At most four live sessions; no `new` or `resume` under 1536 MB available; a session with no message for 24 hours is stopped. A second `new` for one repo and issue is refused with the existing room's name.
- A session that dies is noticed (its channel goes, and the host says it isn't alive, after 15 s), and `resume` starts it again.
- A daemon restart stops no session. The map comes back from `state.json` and the host's list, the channels reconnect and replay their open approvals. A question or a plan open at the restart falls back to the terminal: its hook's connection ends with the old daemon.

## Starting a session

```sh
agent-matrix-config --out DIR --room ROOM --socket SOCKET --token-file TOKEN_FILE
```

It prints the command, which runs the session with:

- `--dangerously-load-development-channels server:agent-matrix --mcp-config DIR/mcp.json --strict-mcp-config`: the channel is the only MCP server;
- `--settings DIR/settings.json --setting-sources project,local`: the hooks, without the user's own (moshi-hook);
- `--allowedTools mcp__agent-matrix__reply`;
- `AGENT_MATRIX_ROOM`, `AGENT_MATRIX_SOCKET` and `AGENT_MATRIX_TOKEN_FILE` in its environment.

Every start shows two dialogs, which the host answers by reading the screen: the folder-trust dialog in a new directory, then the development-channels warning.

A room's session needs a claude.ai login. On a `claude setup-token` the channel doesn't register (homelab#3998).

## The protocol

Each frame is one JSON object on its own line, over the daemon's unix socket. A connection opens with `hello` (`room`, `token`, `role`), and the daemon answers `welcome` or `refused`.

| From | Frame | Means |
|------|-------|-------|
| daemon → channel | `message` (`text`, `chat_id`) | the operator's message, into the session |
| daemon → channel | `permission` (`request_id`, `behavior`) | settle a permission prompt |
| channel → daemon | `reply` (`text`, `chat_id`) | the session's answer |
| channel → daemon | `permission_request` (`request_id`, `tool_name`, `description`, `input_preview`, `replay`) | a prompt is waiting; `replay` when sent again after a reconnect |
| hook → daemon | `event` (`event`, `session_id`, `source` or `last_assistant_message`) | a turn starts or ends, or the session starts |
| hook → daemon | `question` (`questions`) → `answer` (`answers`) | AskUserQuestion |
| hook → daemon | `plan` (`plan`) → `verdict` (`behavior`, `message`) | ExitPlanMode |

**Session identity.** The daemon makes a random token for each room and gives the room's pod the token as a file. The token proves which room a process serves; the socket and the peer's uid can't, since every rootless container runs as the same user. The daemon keeps the tokens on its own volume. After a daemon restart, the channel reconnects on its own and the next hook call gets through. A permission request still open is sent again with `replay: true`.

**Failing safe.** If the daemon is unreachable or refuses the hello, or an answer times out or is malformed, nothing decides: the prompt stays in the terminal. The hook prints nothing and exits 0. The channel's `reply` reports that the message wasn't sent.

**What a hook can't do.** A plan approval can't be allowed from a hook (Claude Code 2.1.351): an `allow` from `PreToolUse` or `PermissionRequest` on `ExitPlanMode` leaves the dialog up. A `deny` with a message works and sends the message to the model. To approve, the daemon presses the dialog's keys through the host.

## Development

```sh
pip install -r requirements-dev.txt -e .
ruff check . && ruff format --check . && pyright && pytest
```

`mcp` is pinned exactly. The channel needs the handshake-era loop (`mcp.server.runner.serve_loop`): under `Server.run` the SDK answers Claude Code's `server/discover` probe, negotiates 2026-07-28, and Claude Code then skips the channel. It also sends notifications through a private handle (`ServerSession._connection`). `tests/test_channel.py` checks both, so a bump that breaks either fails CI.

CI can't run Claude Code. The live check, a real session on pilot whose MCP log says `Channel notifications registered`, is done by hand. homelab's `docs/pilot/notes/` records it.
