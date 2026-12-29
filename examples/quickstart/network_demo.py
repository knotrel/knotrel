#!/usr/bin/env python3
"""Run the README network scenario against a fresh, temporary local server.

Requires Python 3.9+ and a Knotrel server binary with v0.5.0 lifecycle support.
Only the child server is modified; no existing server or graph is contacted.
"""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from demo_server import CHANGED, temporary_server  # noqa: E402


def run(binary):
    """Run the scenario on a temporary server and verify each operation."""
    with temporary_server(binary) as post:
        def operation(payload, expected):
            actual = post("/v1/operations", payload)
            if actual != expected:
                raise RuntimeError(f"Unexpected response for {payload}: {actual}")

        for source, target in [(1, 2), (2, 4), (1, 3), (3, 4)]:
            operation({"op": "link", "source": str(source), "target": str(target)}, CHANGED)

        def check(label, expected):
            operation({"op": "connected", "source": "1", "target": "4"},
                      {"result": "connected", "connected": expected})
            print(f"{label}: connected={str(expected).lower()}")

        check("Two available paths", True)
        for node, active, label, connected in [
            ("2", False, "A offline; B still available", True),
            ("3", False, "A and B offline", False),
            ("2", True, "A restored", True),
        ]:
            operation({"op": "set_node_active", "node": node, "active": active}, CHANGED)
            check(label, connected)
        print("PASS: all expected responses verified; temporary server will stop.")


def run(binary):
    """Run the scenario on a temporary server and verify each operation."""
    with temporary_server(binary) as post:
        def operation(payload, expected):
            actual = post("/v1/operations", payload)
            if actual != expected:
                raise RuntimeError(f"Unexpected response for {payload}: {actual}")

        changed = {"result": "changed", "changed": True}
        for source, target in [(1, 2), (2, 4), (1, 3), (3, 4)]:
            operation({"op": "link", "source": str(source), "target": str(target)}, changed)

        def check(label, expected):
            operation({"op": "connected", "source": "1", "target": "4"},
                      {"result": "connected", "connected": expected})
            print(f"{label}: connected={str(expected).lower()}")

        check("Two available paths", True)
        for node, active, label, connected in [
            ("2", False, "A offline; B still available", True),
            ("3", False, "A and B offline", False),
            ("2", True, "A restored", True),
        ]:
            operation({"op": "set_node_active", "node": node, "active": active}, changed)
            check(label, connected)
        print("PASS: all expected responses verified; temporary server will stop.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Path to the knotrel-server executable")
    run(parser.parse_args().binary)
