"""Temporary Knotrel servers for the examples in this directory.

Standard library only (Python 3.9+). Each server listens on loopback and keeps
its files in a directory the caller gives it.
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

LISTENING = "Knotrel listening"
CHANGED = {"result": "changed", "changed": True}


class DemoServer:
    """One server process that can be stopped, killed and started again."""

    def __init__(self, binary, directory, name="server", **settings):
        self.binary = str(Path(binary).resolve())
        self.directory = Path(directory)
        self.name = name
        # Settings of the caller's shell must not reach the demo server.
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("KNOTREL_")}
        self.env.update(KNOTREL_ADDR="127.0.0.1:0", LOG_FORMAT="json", RUST_LOG="info")
        self.env.update(settings)
        self.process = None
        self.address = None
        self.starts = 0

    @property
    def log(self):
        return self.directory / f"{self.name}-{self.starts}.log"

    def start(self):
        """Start the process and wait until it announces its address."""
        self.starts += 1
        with open(self.log, "wb") as log:
            self.process = subprocess.Popen([self.binary], env=self.env, stdout=log,
                                            stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            self.address = self._announced_address()
            if self.address:
                return self
            if self.process.poll() is not None:
                raise RuntimeError(f"{self.name} exited during startup")
            time.sleep(0.05)
        raise RuntimeError(f"{self.name} did not announce its address within 15 seconds")

    def _announced_address(self):
        for line in self.log.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                fields = json.loads(line).get("fields", {})
            except json.JSONDecodeError:
                continue
            if fields.get("message", "").startswith(LISTENING):
                return fields["address"]
        return None

    def kill(self):
        """End the process at once, as a crash would: no cleanup, no last write."""
        self.process.kill()
        self.process.wait(timeout=10)

    def stop(self):
        """Ask the process to shut down; kill it if it does not."""
        if self.process is None or self.process.poll() is not None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.kill()

    def request(self, method, path, payload=None, **headers):
        """Send one request; return status, headers and decoded JSON body."""
        return request(f"http://{self.address}{path}", method, payload, **headers)

    def post(self, path, payload, **headers):
        """POST and return the body; any status but 200 is an error."""
        status, _, body = self.request("POST", path, payload, **headers)
        if status != 200:
            raise RuntimeError(f"Unexpected status {status} for {payload}: {body}")
        return body


def request(url, method="GET", payload=None, **headers):
    """Send one JSON request, never through a proxy; HTTP errors are returned too."""
    data = None if payload is None else json.dumps(payload).encode()
    names = {name.replace("_", "-"): value for name, value in headers.items()}
    if data is not None:
        names["Content-Type"] = "application/json"
    message = urllib.request.Request(url, data=data, headers=names, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(message, timeout=10) as response:
            status, answered, raw = response.status, response.headers, response.read()
    except urllib.error.HTTPError as error:
        with error:
            status, answered, raw = error.code, error.headers, error.read()
    return status, answered, json.loads(raw) if raw else None


@contextmanager
def running(*servers):
    """Stop every server at the end, and show the logs if the example fails."""
    try:
        yield
    except BaseException:
        for server in servers:
            if server.starts:
                print(f"--- log of {server.name}")
                print(server.log.read_text(encoding="utf-8", errors="replace"))
        raise
    finally:
        for server in servers:
            server.stop()


@contextmanager
def temporary_server(binary):
    """A standalone in-memory server; yields its ``post(path, payload)``."""
    with tempfile.TemporaryDirectory(prefix="knotrel-demo-") as directory:
        server = DemoServer(binary, directory, KNOTREL_MODE="standalone",
                            KNOTREL_ENGINE="compact-bfs", KNOTREL_TOPOLOGY_LIFECYCLE="true")
        with running(server):
            yield server.start().post
