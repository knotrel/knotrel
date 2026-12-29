#!/usr/bin/env python3
"""A durable graph survives a crash: nothing acknowledged is lost.

Starts its own temporary Knotrel server with a durable graph, kills it without
warning, starts it again on the same data directory and checks that the graph
is as it was. Then it repeats a write whose answer could have been lost.
Requires Python 3.9+ and a Knotrel server binary, v1.4.0 or later.
"""

import argparse
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from demo_server import CHANGED, DemoServer, running  # noqa: E402

VERSION = "X-Knotrel-State-Version"


def run(binary):
    """Play the scenario on a temporary durable server and verify each answer."""
    with tempfile.TemporaryDirectory(prefix="knotrel-demo-") as directory:
        data = Path(directory) / "data"
        data.mkdir()
        server = DemoServer(binary, directory, KNOTREL_MODE="durable", KNOTREL_DATA_DIR=str(data))
        with running(server):
            play(server)


def play(server):
    def write(operations, key):
        """Send one batch; return the graph's version once it is on disk."""
        status, headers, body = server.request(
            "POST", "/v1/batch", {"operations": operations}, Idempotency_Key=key)
        if status != 200 or any(result != CHANGED for result in body["results"]):
            raise RuntimeError(f"Unexpected answer to {key}: {status} {body}")
        return headers[VERSION]

    def check(title, expected_connected, expected_version):
        status, headers, body = server.request(
            "POST", "/v1/operations", {"op": "connected", "source": "1", "target": "4"})
        actual = (status, body.get("connected"), headers[VERSION])
        if actual != (200, expected_connected, expected_version):
            raise RuntimeError(f"{title}: unexpected answer {actual}")
        print(f"{title}: 1 and 4 connected={str(expected_connected).lower()}, "
              f"version {expected_version}")

    def link(source, target):
        return {"op": "link", "source": source, "target": target}

    server.start()
    loaded = write([link("1", "2"), link("2", "3"), link("3", "4")], "load")
    check("Graph written", True, loaded)

    cut = [{"op": "cut", "source": "2", "target": "3"}]
    after_cut = write(cut, "maintenance-1")
    check("Link 2-3 removed", False, after_cut)

    print("Killing the server without warning, as a crash would")
    server.kill()
    server.start()
    check("After the restart", False, after_cut)

    # A client that never got the answer to its write cannot know whether it
    # was applied. With the same key it can simply send it again.
    if write(cut, "maintenance-1") != after_cut:
        raise RuntimeError("The repeated write should answer its original version")
    check("Same write sent again: recognized, not applied twice", False, after_cut)

    restored = write([link("2", "3")], "maintenance-2")
    check("Link 2-3 back", True, restored)
    print("PASS: all expected answers verified; temporary server and data will be removed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Path to the knotrel-server executable")
    run(parser.parse_args().binary)
