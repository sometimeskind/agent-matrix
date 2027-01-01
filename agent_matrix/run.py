"""agent-matrix-daemon: the lobby daemon, run in its own container on pilot.

    agent-matrix-daemon --state-dir /var/lib/agent-matrix --homeserver https://matrix.example \\
        --user-id @pilot:matrix.example --operator @me:matrix.example \\
        --as-token-file /run/secrets/as-token

The token may come from AGENT_MATRIX_AS_TOKEN instead (a pod's secretKeyRef), which is removed
from the environment once read, so no child process inherits it. It reaches sessions through
`room-session` (CONTAINER_HOST names the libpod socket) and Matrix as the application service's
bot. SIGTERM and SIGINT end it without stopping any
session: a restart finds them again.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

from agent_matrix.daemon import IDLE_LIMIT, MAX_LIVE, MEMORY_FLOOR_MB, Daemon
from agent_matrix.host import RoomSessionHost
from agent_matrix.matrix import MatrixChat, MatrixConfig
from agent_matrix.store import Store

log = logging.getLogger("agent_matrix")

ENV_AS_TOKEN = "AGENT_MATRIX_AS_TOKEN"


def as_token(path: str | None) -> str:
    """The application service's token, from the file or else the environment, which loses it."""
    token = os.environ.pop(ENV_AS_TOKEN, "").strip()
    if path:
        token = Path(path).read_text().strip()
    if not token:
        raise SystemExit(f"no as_token: give --as-token-file or set {ENV_AS_TOKEN}")
    return token


async def serve(args: argparse.Namespace) -> None:
    token = as_token(args.as_token_file)
    store = Store.load(Path(args.state_dir))
    board_bot = args.board_bot or None
    config = MatrixConfig(args.homeserver, args.user_id, args.operator, token, board_bot)
    chat = MatrixChat(config, store)
    daemon = Daemon(
        store,
        RoomSessionHost(args.room_session),
        chat,
        operations=board_bot is not None,
        max_live=args.max_live,
        memory_floor_mb=args.memory_floor_mb,
        idle_limit=args.idle_hours * 3600,
        auto_slots=args.auto_slots,
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await chat.setup()
        await daemon.start()
        log.info("serving %d rooms as %s", len(daemon.rooms), args.user_id)
        tasks = [
            loop.create_task(chat.sync_forever(daemon)),
            loop.create_task(daemon.run()),
            loop.create_task(daemon.watch()),
            loop.create_task(daemon.queue()),
            loop.create_task(stop.wait()),
        ]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in tasks:
            task.cancel()
        for task in done:
            if not task.cancelled() and task.exception() is not None:
                raise task.exception()  # type: ignore[misc]
    finally:
        await daemon.close()
        await chat.close()
        log.info("stopped")


def main() -> None:
    p = argparse.ArgumentParser(prog="agent-matrix-daemon", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)  # fmt: skip
    p.add_argument("--state-dir", required=True, help="the daemon's volume")
    p.add_argument("--homeserver", required=True)
    p.add_argument("--user-id", required=True, help="the bot")
    p.add_argument("--operator", required=True, help="the one account the daemon listens to")
    p.add_argument("--board-bot", help="the board's bot; without it no Operations room is made")
    p.add_argument("--as-token-file", help=f"the application service's as_token ({ENV_AS_TOKEN})")
    p.add_argument("--room-session", default="room-session", help="the session host's command")
    p.add_argument("--max-live", type=int, default=MAX_LIVE)
    p.add_argument("--memory-floor-mb", type=int, default=MEMORY_FLOOR_MB)
    p.add_argument("--idle-hours", type=float, default=IDLE_LIMIT / 3600)
    p.add_argument("--auto-slots", type=int, default=0,
                   help="live sessions the board's session items may take (0: none)")  # fmt: skip
    p.add_argument("--debug", action="store_true")
    args = p.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    logging.getLogger("httpx2").setLevel(logging.WARNING)
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
