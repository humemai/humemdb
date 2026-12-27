"""The release check of `humemdb serve`: start it, write, read, stop, start it again, and read.

    python scripts/check-serve.py PROGRAM          # `humemdb` of an installed wheel, or a program file
    python scripts/check-serve.py --image IMAGE    # the container image, published on 127.0.0.1

Stop is what a person or a container runtime sends: SIGTERM (`docker stop`), and Ctrl-Break on Windows.
The server must then end by itself with status 0.
"""

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

TOKEN = "release-check"
CREATE = "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT)"


def sql(url: str, query: str) -> dict:
    request = urllib.request.Request(
        url + "/v1/sql",
        data=json.dumps({"query": query}).encode(),
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    with urllib.request.urlopen(request, timeout=30) as answer:
        return json.load(answer)


def write(url: str) -> None:
    sql(url, CREATE)
    sql(url, "INSERT INTO person(name) VALUES ('Ada')")


def read(url: str) -> None:
    rows = sql(url, "SELECT name FROM person")["rows"]
    assert rows == [["Ada"]], rows


def program(path: str) -> None:
    found = shutil.which(path)
    assert found, f"no program {path}"
    windows = os.name == "nt"
    with tempfile.TemporaryDirectory() as folder:
        for step in (write, read):
            server = subprocess.Popen(
                [found, "serve", os.path.join(folder, "memory.db"), "--listen", "127.0.0.1:0"],
                stderr=subprocess.PIPE,
                text=True,
                env={**os.environ, "HUMEMDB_TOKEN": TOKEN},
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if windows else 0,
            )
            try:
                # a server that never says where it listens is killed, which ends its output
                late = threading.Timer(60, server.kill)
                late.start()
                said, listening = "", None
                while not listening:
                    line = server.stderr.readline()
                    assert line, f"the server did not start: {said}"
                    said += line
                    listening = re.search(r" on (http://\S+)$", line.rstrip())
                late.cancel()
                step(listening[1])
                read(listening[1])
                server.send_signal(signal.CTRL_BREAK_EVENT if windows else signal.SIGTERM)
                _, rest = server.communicate(timeout=60)
                assert server.returncode == 0, f"stopped with status {server.returncode}: {rest}"
            finally:
                late.cancel()
                if server.poll() is None:
                    server.kill()
    print(f"ok: {found} serves, writes, reads, and stops")


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def wait_for(url: str) -> None:
    for _ in range(100):
        try:
            urllib.request.urlopen(url + "/health", timeout=5).close()
            return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.2)
    raise AssertionError(f"no answer from {url}")


def image(name: str) -> None:
    assert docker("image", "inspect", name, "--format", "{{.Config.User}}") not in ("", "0", "root")
    volume = docker("volume", "create")
    container = ""
    try:
        # the second run is a new container on the same volume
        for step in (write, read):
            os.environ["HUMEMDB_TOKEN"] = TOKEN
            container = docker(
                "run", "-d", "-p", "127.0.0.1::8080", "-e", "HUMEMDB_TOKEN", "-v", f"{volume}:/data", name
            )
            url = "http://" + docker("port", container, "8080/tcp").splitlines()[0]
            wait_for(url)
            step(url)
            read(url)
            started = time.monotonic()
            docker("stop", "--timeout", "60", container)
            took = time.monotonic() - started
            status = docker("inspect", container, "--format", "{{.State.ExitCode}}")
            assert status == "0" and took < 30, f"stopped with status {status} after {took:.1f} s"
            print(f"stopped by docker stop in {took:.2f} s with status 0")
            docker("rm", container)
            container = ""
    finally:
        if container:
            print(subprocess.run(["docker", "logs", container], capture_output=True, text=True).stderr)
            docker("rm", "-f", container)
        docker("volume", "rm", volume)
    print(f"ok: {name} serves, writes, reads, and stops")


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["--image", name]:
            image(name)
        case [path]:
            program(path)
        case _:
            sys.exit(__doc__)
