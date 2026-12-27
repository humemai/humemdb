"""A server for a test or a notebook: started as a process of its own, stopped at the end.

    from humemdb.testing import server

    with server("memory.db") as running:
        conn = humemdb.connect(running.url, token=running.token)

``async with server("memory.db") as running:`` is the same from asyncio.
"""

import asyncio
import contextlib
import os
import re
import secrets
import signal
import subprocess
import sys
import threading

__all__ = ["server"]


class server:
    """``humemdb serve database`` on a free port of this machine, with a new token. `url` and
    `token` say where it is; `args` are more options of the command."""

    def __init__(self, database: str | os.PathLike[str], *args: str):
        self._command = [sys.executable, "-m", "humemdb", "serve", os.fspath(database)]
        self._command += ["--listen", "127.0.0.1:0", *args]
        self.token = secrets.token_hex(16)
        self.url = None
        self._process = None

    def start(self) -> "server":
        env = {**os.environ, "HUMEMDB_TOKEN": self.token}
        env.pop("HUMEMDB_READ_TOKEN", None)
        # Windows can ask a process to stop only when it leads a group of its own
        group = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        process = subprocess.Popen(
            self._command, stderr=subprocess.PIPE, text=True, errors="replace", env=env, creationflags=group
        )
        self._process = process
        said = []
        for line in process.stderr:
            said.append(line)
            # the line of a server that listens ends with its address
            if listening := re.search(r" on (http://\S+)$", line.rstrip()):
                self.url = listening[1]
                # read on, so that the server never waits for room in the pipe
                threading.Thread(target=lambda: [None for _ in process.stderr], daemon=True).start()
                return self
        process.wait()
        raise RuntimeError(f"humemdb serve did not start: {''.join(said).strip()}")

    def stop(self) -> None:
        """Let the running write end and close the file. A server that does not is killed."""
        process, self._process = self._process, None
        if process is None:
            return
        process.send_signal(getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM))
        try:
            process.wait(60)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def __enter__(self) -> "server":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    async def __aenter__(self) -> "server":
        starting = asyncio.ensure_future(asyncio.to_thread(self.start))
        try:
            return await asyncio.shield(starting)
        except asyncio.CancelledError:
            # it may start all the same, and no one would stop it
            with contextlib.suppress(RuntimeError):
                await starting
            await asyncio.to_thread(self.stop)
            raise

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await asyncio.to_thread(self.stop)
