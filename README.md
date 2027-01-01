# agent-matrix

The homelab's working rooms ([homelab#3249](https://github.com/sometimeskind/homelab/issues/3249)): the pieces that run inside a room's Claude Code session and talk to the lobby daemon over a unix socket.

- **`agent-matrix-channel`**: an MCP server Claude Code loads as a development channel. It carries the room's messages into the session, the session's `reply` and `watch_pr` calls out, and every permission prompt out to the daemon by its five-letter `request_id`, with the daemon's `allow` or `deny` back.
- **`agent-matrix-hook`**: Claude Code's hooks. `SessionStart`, `UserPromptSubmit` and `Stop` report to the daemon. `PreToolUse` on `AskUserQuestion` waits for the room's answers, and on `ExitPlanMode` for its verdict.
- **`agent-matrix-stub`**: the daemon's side of the protocol with no Matrix behind it, for the tests and for live checks.
- **`agent-matrix-config`**: writes a session's `mcp.json` and `settings.json` and prints its command line.

- **`agent-matrix-daemon`**: the lobby daemon (homelab#4021, chunk 8 of homelab#3249), the one process that holds `@pilot`'s Matrix connection and links it to the rooms' sessions. Its core is `daemon`, `grammar`, `board`, `store` and `host`; its Matrix side is `matrix`.
- **`agent-matrix-reader`**: a read-only MCP server over GitHub issues and the board, for the lobby's agent (homelab#4487).

The session's container is chunk 7 (homelab#3998).

## The daemon

The core takes the operator's lobby messages, room messages and reactions from the chat side and answers through a `Chat` interface. It starts and reads sessions through a `SessionHost`, which is homelab's `room-session` (`ucore/rooms/room-session.py`) through the libpod socket.

**Its volume** holds a directory per room and the room map:

```
<root>/state.json              the rooms it made, their watches and board items, and the chat side's keys
<root>/rooms/<room>/token      made once, with the room
<root>/rooms/<room>/daemon.sock
```

A room's pod mounts its own `rooms/<room>`, read-only, at `/rooms/<room>/agent-matrix` (a `subPath` of the daemon's volume). The daemon's mounts never change, so a room made while it runs needs no restart. A room can't change its token or plant a symlink there, and it can't see another room's directory. A missing directory fails the pod's start, so the daemon makes it before it starts the session. Tried on pilot on 2026-12-17 (podman 6.2.1, SELinux enforcing): a room at another MCS level read its token and connected, and couldn't write.

**The lobby** takes `new [repo] [issue] [harness]`, `list`, `stop <room>`, `join <room>` and `auto [on|off]` ([the queue](#the-queue-of-session-items)) (`grammar.py`). The repo is `homelab` when left out: `new 1224` or `new`. A room is named `<repo name>-<issue>`, or `<repo name>-<n>` without an issue. `join` invites the operator, and only the operator, back into a room of the map they left (homelab#4050); the session isn't touched. No model reads a command. Any other message is a question for [the lobby's agent](#the-lobbys-agent).

**A room** takes `!status`, `!mode [auto|manual|edits]`, `!queue <text>`, `!interrupt`, `!stop`, `resume`, `yes <id>` / `no <id> [reason]` and a question's numbers. Anything else goes to the session.

**What it decides:**

- An approval, a question or a plan gets a five-letter ID and a message in the room. The first answer counts, and a later one gets a notice. Nothing is settled on a timeout.
- A permission's answer that doesn't reach the channel leaves it open. A replayed request that was settled gets its answer again, not a new message.
- A plan is allowed by the dialog's keys, read from the screen (`Yes, manually approve edits`), and denied through the hook with the operator's reason. A session that was in auto mode before it planned is then put back in it with shift+tab, as `!mode auto` does (homelab#4872); if that doesn't work, a notice says so. The hooks' `permission_mode` tells the daemon which mode that was, so after a daemon restart it knows from the next turn on.
- A turn's typing indicator runs from `UserPromptSubmit` to `Stop`. A turn that ends without a `reply` posts its last message.
- `!mode` says the session's permission mode, read from the screen's last line. With a mode it presses shift+tab until the screen shows that one (homelab#4615). It sends no key while something is open in the room or the screen shows no mode, since shift+tab can answer a dialog. Plan mode is shown but can't be asked for: shift+tab doesn't reach it in a session started in auto.
- `!interrupt` ends the running turn with the host's stop key (`room-session key <room> Escape`) and keeps the session (homelab#4608). No `Stop` hook comes for an interrupted turn, so the daemon ends the typing indicator itself. An approval open at that moment is denied, and a question or a plan is withdrawn. With no turn running it sends no key; when the daemon can't know (after its own restart, or an earlier interrupt) it does.
- `!queue <text>` holds a message until the running turn ends (homelab#4852). A plain message goes to the session at once, in the middle of a turn too.
  - **When it goes:** at the turn's `Stop`, after the turn's unreplied last message is posted, or on `!interrupt`. If a new turn has started by then, it stays held until that one ends; the notice of `!interrupt` says whether it went. Several held messages go in order, as one message. With no turn running, or when the daemon can't know (as for `!interrupt`), the text goes at once, as a plain message does.
  - **When it doesn't:** a session that is stopped or dies drops what is held, and so does a send that fails at the turn's end. A notice says it was not sent. An `!interrupt` that fails leaves it held.
  - **Where it is kept:** in memory only, never in `state.json` or the log. A daemon that is stopped says in the room that it was not sent. A daemon that crashes or is killed loses what is held and says nothing.
  - `!status` says how many messages are held.
- **Threads** (homelab#4062): the session's replies, and a turn's unreplied last message, go in the thread of the operator's latest message to the session, until the operator sends it one in the main timeline. Approvals, questions, plans and notices stay in the main timeline. A command, `yes <id>` / `no <id>`, a question's numbers and a reaction work from anywhere and don't move the replies. A held message moves them when it is sent, to the thread the latest one was written in. The session is told nothing of threads, and the protocol is unchanged. The thread is kept in memory only: after a daemon restart, replies go to the main timeline until the next message.
- At most four live sessions, not counting [the Operations room](#the-operations-room)'s; no `new` or `resume` under 1536 MB available; a session with no message for 24 hours is stopped (an event of [a watched pull request](#watched-pull-requests) counts as one). A second `new` for one repo and issue is refused with the existing room's name.
- A `new` first asks the host whether a room could clone the repo (`room-session check-repo`, homelab#4048). "Not found" and "could not check" each get their own notice in the lobby, and neither makes a room, a record or a volume.
- A room made for an issue opens with what the issue is about and its open board items, in the notice that the session is ready. The host reads them (`room-session brief`), inside the room; the daemon only passes the text on. It asks for a room without an issue too, where the host may have something else to say (homelab's lists the urgent board items) or nothing. If that fails, the notice says so and the session is still ready. `resume` doesn't repeat it.
- A session that dies is noticed (its channel goes, and the host says it isn't alive, after 15 s), and `resume` starts it again.
- A daemon restart stops no session. The map comes back from `state.json` and the host's list, the channels reconnect and replay their open approvals. A question or a plan open at the restart falls back to the terminal: its hook's connection ends with the old daemon.

### The lobby's agent

A lobby message the grammar refuses goes to the lobby's agent (homelab#4487; the decision is homelab's `docs/pilot/notes/lobby-agent-behind-the-daemon.md`). The daemon doesn't run the agent: it calls `room-session ask-lobby`, with no other argument.

| | |
|---|---|
| Input, on stdin | one JSON object: `{"message": "<the operator's text>", "rooms": "<the text list posts>"}` |
| Output, on stdout with exit 0 | one JSON object: `{"answer": "<Markdown>", "command": "<one lobby command>"}`. `command` is left out or null when there is none; a blank one counts as none |
| Time limit | 180 s, after which the daemon kills the call |

- **The answer** is posted in the lobby and pushes.
- **No answer:** a non-zero exit, a timeout, other output, or an empty answer without a command gives a notice that the question couldn't be answered, with the list of commands. So does available memory that is under the floor or can't be read, and then nothing is called. A `room-session` without `ask-lobby` is a non-zero exit.
- **One question at a time.** Another one gets a notice to send it again. Commands and reactions are handled meanwhile. Asking doesn't count towards the four live sessions.
- **A proposed command** is checked with the lobby's grammar. One the grammar refuses gets a notice. One it accepts is posted as a card that names it: the operator's 👍 runs it once, as if typed, 👎 drops it, and nothing else runs it. Cards are kept in memory only, so after a daemon restart a 👍 on an old card does nothing.
- **The journal** says that a question was answered or why not, and what became of a card. It never holds the question, the answer or what `ask-lobby` printed.

### The Operations room

One room can be standing: Operations, on `sometimeskind/homelab` with no issue (homelab#4821). It is made with `--board-bot`, the user ID of the factory board's bot; without that setting no such room is made and nothing else changes. Taking the setting away later leaves a room that was made.

- **Made once,** at the first start with the setting, in the Space, under the alias `#operations:<server>`, inviting the operator and the board's bot. It outlives a restart, and unlike another room it isn't forgotten when the host has no pod or volume for it. In the lobby's commands its name is `operations`. If it can't be made, the lobby says so, the other rooms are served, and the next start tries again.
- **The board's bot** can post in it and read it, and has no power there. The daemon hears it in this room only, and only as [events](#the-boards-posts).
- **Its limits:** the session doesn't count towards the four live ones, so it starts beside them and takes no place from them. The memory floor and the 24-hour idle stop hold.
- **A message to its stopped session starts it,** and is delivered once the session runs and its channel is connected. Until the first message the session is stopped. Messages sent meanwhile wait with it and keep their order. If the session can't start, or its channel isn't connected 60 s after the start, the room says why and that the message wasn't delivered. The waiting messages are kept in memory only: a daemon that is stopped says in the room that they weren't delivered, and one that is killed says nothing. In every other room a message to a stopped session still gets a notice to send `resume`.

#### The board's posts

Each post of the board carries the field `id.prins.event` in its content: `{"kind": …, "item": …, "cause": …}`, `item` and `cause` where they apply. The contract is homelab#4820's, as decided on the board in j9gazht5 (homelab#4821). A post by anyone else, one in another room, one without the field and an edit are ignored.

| Kind | Reaches the session |
|---|---|
| `incident-start`; `pause` with the cause `tripwire` or `incident` | at once: it wakes the session |
| `incident-close`, `incident-postmortem`, `incident-update`, `pause` with any other cause, `resume`, `gate`, `gate-open`, `decision`, `decision-closed`, `answer-result`, `brief`, and any kind not named here | just before the operator's next message |

- **A post that wakes** starts the session if it was stopped. The session is asked to look into the event without changing anything, which is a request and not a lock, and to give a short take.
  - **The take** goes in the event's thread as a notice, so it doesn't push. So does the turn's last message without a `reply`. An operator's message during that turn is answered where it was written, as always; what the session replies to the post itself (by its `chat_id`) still goes in the thread.
  - **When it goes:** when no turn is running, so the take gets a turn of its own.
  - **When it can't:** if the session can't start or connect, a notice in the event's thread says why, and the event is told with the missed ones. So is one that is over 30 minutes old when the daemon sees it, which wakes nothing.
- **Missed posts** are told once, just before the operator's next message, oldest first: the newest 50 at most, with how many were left out. A post is cut at 4,000 characters, and all of them together stop at 100,000, which then counts as left out.
  - **Where they are kept:** in Matrix. The daemon reads them back after a mark. `state.json` holds the mark and message IDs, never their text, and neither does the journal.
  - **If they can't be read** within 20 s, the message goes without them, the session is told so, and they come with a later message.
- **They are information.** The session gets them from `user="board"`, every line quoted, never as the operator's. They settle no approval, question or plan.
- **In an event's thread,** the operator's message comes with that event's text, each time.
- **An answer to a decision** is the board's to read, and stays out of the session: a number sent as a reply to a `decision` post or in its thread, and `answer <id> <number or text>` anywhere in the room. A bare number anywhere else answers the session's open question. When what a number replies to can't be read, a notice says so and nothing is answered.
- **After a daemon restart** in the middle of a take, the rest of it goes to the main timeline.

### The queue of session items

With `--auto-slots <n>` the daemon makes rooms for the board's open `session` items by itself (homelab#4872). The default is 0, which changes nothing.

- **What starts:** the newest item that wasn't started yet. Every 5 minutes the daemon reads the queue and starts one item at most. An item without an issue gets a homelab room of its own.
- **An issue that has a room** keeps it, also when the operator made it: its stopped session is started again, with its context, and gets the item's prompt. From then on the room follows the queue's rules. While its session is live, or the room waits for the operator on another open item, the item waits and the next one goes first.
- **When nothing starts:** the queue's sessions have all `n` slots, four sessions are live, memory is under the floor, five of the queue's rooms wait for the operator, or the host says the factory is held or can't tell.
- **Once each:** an item is started once, also over a daemon restart and when its room is gone. One whose repo isn't there is passed over, and the lobby says so. So it does for one whose session never started and whose room was forgotten.
- **The prompt** goes to the session as soon as its channel is connected, from `user="queue"` and never as the operator's words. The daemon puts its own text before it: check that the item is still needed, do what can be done alone, never merge, take approvals from the operator only, write each step that only the operator can do as a board item of its own, point it at the steps written in a repository and otherwise mark its command as unchecked with where it comes from, and end by saying what is needed. The prompt is never in `state.json` or the journal; one that a restart lost is read from the board again.
- **A slot is given up** 30 minutes after the turn ended, or an approval, question or plan was opened, with nothing from the operator since. It is two hours while the checks of a watched pull request run, and when the daemon can't know whether a turn runs (after its own restart, or an `!interrupt`). A turn that runs is never stopped.
- **A message in the room** starts the session again with its context, as in Operations. It takes any of the four places, also over `n`. What was open when the session was stopped can't be settled by its ID any more, so the operator answers in words.
- **A closed item:** its room no longer counts as waiting, and its session is stopped at the end of its turn, unless the operator writes there first. An item that was put off on the board counts as closed until it is back.
- **`auto`** shows the queue, its rooms and why the last check started nothing. `auto off` stops new starts and leaves what runs alone; it holds until `auto on`, also over a restart. `list` marks the queue's rooms.

The daemon holds no board token. It asks the host:

| Call | Output |
|---|---|
| `room-session session-items` | the open `session` items that are not deferred and wait on no other, as a JSON list of `{"id", "created", "ticket": {"repo", "number"} or null, "summary", "prompt"}`. Other fields are dropped |
| `room-session may-start` | exit 0 when an item may start, 4 when the factory is held, with why on stderr. Any other exit is "can't tell", and nothing starts |

Each has 60 s, after which the daemon kills the call.

### Watched pull requests

A session asks with the channel's `watch_pr` tool (`repo`, `number`) to be told when a pull request's CI finishes, or when it is merged or closed (homelab#4797). It needs no approval, as `reply` doesn't.

- **The watch** is kept with the room in `state.json`, so it outlives a daemon restart and a stop. Asking twice for one pull request keeps one watch, and a room has at most 5; the tool's answer says when a watch is refused. `!status` lists them.
- **What is told, once each:** all checks on the head commit finished (passed or failed), merged, closed. A new head commit is watched afresh; a re-run on a commit already told of isn't told again. Merged or closed ends the watch.
- **How it is told:** one line with the repo, the number, the short SHA and the outcome, such as `sometimeskind/homelab#12 at a1b2c3d: checks finished: passed.` The session gets it from `user="daemon"`, never as the operator's, and the room gets the same line as a notice. It never holds text that someone else can write.
- **When:** every 5 minutes, while the session runs and its channel is connected. A stopped room is neither read nor started; `resume` checks its watches at once. An event the session couldn't be sent is found again by the next check.
- **One that can't be read** is reported in the room once, and tried again every 5 minutes. After a read that works, a new failure is reported again. The cause is in the journal.

The daemon holds no GitHub token. It asks the host, which reads the pull request inside the running room with the room's own login: `room-session pr-state <room> <owner/name> <number>`.

| | |
|---|---|
| Output, on stdout with exit 0 | one JSON object: `{"state": "open", "head": "<the head commit's full SHA>", "checks": "pending"}` |
| `state` | `open` (a draft too), `merged` or `closed` (without a merge) |
| `checks` | of all check runs and commit statuses on the head commit: `pending` while one hasn't finished or there is none yet; then `failed` if one didn't pass, else `passed`. Skipped and neutral ones count as passed |
| Any other exit | it couldn't be read; stderr says why in a line, which goes to the journal, so it holds no text from the pull request |
| Time limit | 60 s, after which the daemon kills the call |

Other fields are dropped, and a value other than these counts as a failed read. So does a `room-session` without `pr-state`.

### Matrix

`@pilot` is an application service with no URL. Every request carries the registration's `as_token` and `?user_id=<the bot>`, and the bot polls `/sync` (homelab `docs/matrix/README.md`, The bots).

- **Rooms:** a Space, "Working rooms", made at the first start with the lobby in it, and a room per session in the Space. Each room invites the operator only ([the Operations room](#the-operations-room) the board's bot too), gives the operator power level 100 (the bot, as creator, outranks it), and is not encrypted. Their IDs are kept in `state.json`.
- **Only the operator counts.** Other senders' messages and reactions are dropped, except [the board's posts](#the-boards-posts), which are events and no messages. 👍 allows and 👎 denies, with any skin tone.
- **Not passed on:**
  - an edit (send the message again);
  - an image or a file (text only, for now);
  - a message older than 30 minutes, sent while the daemon was away.

  Each gets a notice. A reply's quoted fallback is stripped.
- **Threads:** a room message's `m.thread` root is passed to the core with it. A reply posted in a thread carries an `m.thread` relation to that root, with the root as its reply fallback (`is_falling_back`) for clients without threads. The lobby's threads are ignored: all the daemon posts there goes to its main timeline.
- **Push:** replies, approvals, questions, and the lobby agent's answers and cards go out as `m.text`. Everything else is an `m.notice`, which Synapse's default `.m.rule.suppress_notices` doesn't push.
- **Matrix down:** a send is retried with backoff for up to an hour under one transaction ID, so a retry never posts twice. One room's sends keep their order. Sync resumes from the last batch kept in `state.json`. The first sync acts on no backlog.
- **Typing** is refreshed every 20 s through a turn, for at most three hours.

### Running it

```sh
agent-matrix-daemon --state-dir /var/lib/agent-matrix --homeserver https://matrix.example \
  --user-id @pilot:matrix.example --operator @me:matrix.example --as-token-file /run/secrets/as-token
```

`--auto-slots 2` lets [the queue](#the-queue-of-session-items) take two of the live sessions. `--board-bot @factory:matrix.example`, which is optional, makes [the Operations room](#the-operations-room) and names whose posts are heard there. The token comes from `--as-token-file` or `AGENT_MATRIX_AS_TOKEN`, which it removes from its environment once read. It calls `room-session` (`--room-session`), so its container has `room-session`, podman's client and `CONTAINER_HOST` naming the libpod socket. SIGTERM ends it without stopping a session. homelab's `ucore/` holds its pod and Quadlet unit.

## The reader

The lobby's agent (homelab#4487) answers loose questions about issues and the board. It reads text that others can write, so it holds no token and gets no writing tool. It reaches `agent-matrix-reader` over the pod's loopback, from a container of its own, and the reader holds the two tokens. The board's session token can also write, so the limit is the reader's list of tools:

| Tool | Arguments | Gives |
|------|-----------|-------|
| `search_issues` | `words`, `repo`, `state` (`open`, `closed` or `all`, the default) | the issues that match, 30 at most; without a `repo`, in every `sometimeskind` repository the token can read |
| `show_issue` | `number`, `repo` (`sometimeskind/homelab` when left out) | title, state, labels, body and comments |
| `list_items` | `include_deferred` | the board's `list_items`: the operator's open items |
| `show_item` | `item_id` | the board's `get_item` |

```sh
agent-matrix-reader --port 8765 --github-token-file /run/secrets/github-token \
  --board-url https://board.example/mcp --board-token-file /run/secrets/board-token
```

| Option | Is |
|--------|----|
| `--port` | the port it serves MCP on, over streamable HTTP, at `/mcp`. The address is always `127.0.0.1` |
| `--github-token-file` | a token that can read issues |
| `--board-url` | the board's MCP endpoint, on its private route |
| `--board-token-file` | the board's session token. The reader's session there is `lobby` |
| `--github-url` | GitHub's REST API, `https://api.github.com` when left out |
| `--timeout` | how many seconds each request to GitHub or the board may take, 20 when left out |

- **It only reads.** GitHub gets `GET` requests and nothing else. On the board it calls `list_items` and `get_item` only.
- **Only `sometimeskind`.** A `repo` of another owner is refused, and a redirect isn't followed. A search qualifier among the `words` (`repo:`, `user:`, `OR`) is searched for as text.
- **Tokens** are read from their files on every call, so a renewed one needs no restart. Neither is in a result, an error or the log. The log names each call's tool and outcome, not its arguments.
- **A failure is an error.** When GitHub or the board fails or doesn't answer in time, the tool gives an error that says which one, never an empty result.
- **Long results are cut** at about 40,000 characters, since Claude Code refuses a much longer one, and say so. An issue keeps the start of its body and its newest comments.

## Starting a session

```sh
agent-matrix-config --out DIR --room ROOM --socket SOCKET --token-file TOKEN_FILE
```

It prints the command, which runs the session with:

- `--dangerously-load-development-channels server:agent-matrix --mcp-config DIR/mcp.json --strict-mcp-config`: the channel is the only MCP server;
- `--settings DIR/settings.json --setting-sources project,local`: the hooks, without the user's own (moshi-hook);
- `--allowedTools mcp__agent-matrix__reply,mcp__agent-matrix__watch_pr`: the channel's own tools. Plan mode asks for them all the same, and the channel allows them itself;
- `AGENT_MATRIX_ROOM`, `AGENT_MATRIX_SOCKET` and `AGENT_MATRIX_TOKEN_FILE` in its environment.

Every start shows two dialogs, which the host answers by reading the screen: the folder-trust dialog in a new directory, then the development-channels warning.

A room's session needs a claude.ai login. On a `claude setup-token` the channel doesn't register (homelab#3998).

## The protocol

Each frame is one JSON object on its own line, over the daemon's unix socket. A connection opens with `hello` (`room`, `token`, `role`), and the daemon answers `welcome` or `refused`.

| From | Frame | Means |
|------|-------|-------|
| daemon → channel | `message` (`text`, `chat_id`) | the operator's message, into the session |
| daemon → channel | `permission` (`request_id`, `behavior`) | settle a permission prompt |
| daemon → channel | `notice` (`text`, `chat_id`) | the daemon's own message, into the session with `user="daemon"`: an event of a watched pull request |
| daemon → channel | `board` (`text`, `chat_id`) | [the board's posts](#the-boards-posts), into the session with `user="board"`. For one that wakes it, `chat_id` is the post's message ID, and a `reply` with it is the take |
| daemon → channel | `queue` (`text`, `chat_id`) | the board item the session was started for, into the session with `user="queue"` |
| channel → daemon | `reply` (`text`, `chat_id`) | the session's answer |
| channel → daemon | `watch_pr` (`id`, `repo`, `number`) → `watch_answer` (`id`, `ok`, `text`) | watch a pull request; `ok` is false when it isn't watched, and `text` is what the tool gives the session |
| channel → daemon | `permission_request` (`request_id`, `tool_name`, `description`, `input_preview`, `replay`) | a prompt is waiting; `replay` when sent again after a reconnect |
| hook → daemon | `event` (`event`, `session_id`, `mode`, `source` or `last_assistant_message`) | a turn starts or ends, or the session starts |
| hook → daemon | `question` (`questions`) → `answer` (`answers`) | AskUserQuestion |
| hook → daemon | `plan` (`plan`) → `verdict` (`behavior`, `message`) | ExitPlanMode |

**Session identity.** The daemon makes a random token for each room and gives the room's pod the token as a file. The token proves which room a process serves; the socket and the peer's uid can't, since every rootless container runs as the same user. The daemon keeps the tokens on its own volume. After a daemon restart, the channel reconnects on its own and the next hook call gets through. A permission request still open is sent again with `replay: true`.

**Failing safe.** If the daemon is unreachable or refuses the hello, or an answer times out or is malformed, nothing decides: the prompt stays in the terminal. The hook prints nothing and exits 0. The channel's `reply` reports that the message wasn't sent, and `watch_pr` that nothing is watched, or after 10 s without an answer that the watch may not be kept.

**What a hook can't do.** A plan approval can't be allowed from a hook (Claude Code 2.1.351): an `allow` from `PreToolUse` or `PermissionRequest` on `ExitPlanMode` leaves the dialog up. A `deny` with a message works and sends the message to the model. To approve, the daemon presses the dialog's keys through the host.

## Development

```sh
pip install -r requirements-dev.txt -e .
ruff check . && ruff format --check . && pyright && pytest
```

`mcp` is pinned exactly. The channel needs the handshake-era loop (`mcp.server.runner.serve_loop`): under `Server.run` the SDK answers Claude Code's `server/discover` probe, negotiates 2026-07-28, and Claude Code then skips the channel. It also sends notifications through a private handle (`ServerSession._connection`). `tests/test_channel.py` checks both, so a bump that breaks either fails CI.

CI can't run Claude Code. The live check, a real session on pilot whose MCP log says `Channel notifications registered`, is done by hand. homelab's `docs/pilot/notes/` records it.
