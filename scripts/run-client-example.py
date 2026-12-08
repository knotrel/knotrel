#!/usr/bin/env python3
"""Run the `connected` example of knotrel-client against a real server.

Starts an isolated standalone server on a free loopback port, runs a command
with KNOTREL_URL set to the server's URL, checks that the command printed the
example's answer, and always stops the server. The default command is the
example in this workspace; the release checks pass the same example built in
an external project from the packaged crate.

Usage: run-client-example.py SERVER_BINARY [-- COMMAND ...]
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

EXPECTED = "1 and 2 connected: true"
DEFAULT_COMMAND = ["cargo", "run", "--locked", "-p", "knotrel-client", "--example", "connected"]


def wait_for_address(process, log_path):
    """The address the server announces in its JSON log, within 15 seconds."""
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                fields = json.loads(line).get("fields", {})
            except json.JSONDecodeError:
                continue
            if fields.get("message") == "Knotrel listening; graph state is in memory":
                return fields["address"]
        if process.poll() is not None:
            raise RuntimeError("Server exited during startup")
        time.sleep(0.05)
    raise RuntimeError("Server did not announce its address within 15 seconds")


def run(binary, command):
    """Start the server, run `command` against it, and always stop it."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("KNOTREL_")}
    env.update(KNOTREL_ADDR="127.0.0.1:0", KNOTREL_MODE="standalone",
               KNOTREL_ENGINE="compact-bfs", LOG_FORMAT="json", RUST_LOG="info")
    with tempfile.TemporaryDirectory(prefix="knotrel-client-example-") as directory:
        log_path = Path(directory) / "server.log"
        with open(log_path, "wb") as log:
            process = subprocess.Popen([str(Path(binary).resolve())], env=env,
                                       stdout=log, stderr=subprocess.STDOUT)
            try:
                address = wait_for_address(process, log_path)
                client_env = dict(os.environ, KNOTREL_URL=f"http://{address}")
                result = subprocess.run(command, env=client_env, capture_output=True,
                                        text=True, timeout=600)
                sys.stdout.write(result.stdout)
                sys.stderr.write(result.stderr)
                if result.returncode != 0:
                    raise RuntimeError(f"the example exited with {result.returncode}")
                if EXPECTED not in result.stdout:
                    raise RuntimeError(f"the example did not print {EXPECTED!r}")
                print(f"client example verified against {address}")
            except BaseException:
                print(log_path.read_text(encoding="utf-8", errors="replace"))
                raise
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary", help="Path to the knotrel-server executable")
    parser.add_argument("command", nargs=argparse.REMAINDER,
                        help="Command to run (after --); default: the workspace example")
    arguments = parser.parse_args()
    command = arguments.command
    if command and command[0] == "--":
        command = command[1:]
    run(arguments.binary, command or DEFAULT_COMMAND)
