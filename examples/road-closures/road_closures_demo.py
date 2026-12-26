#!/usr/bin/env python3
"""Which villages can still reach the hospital while roads close and reopen?

Starts its own temporary Knotrel server, closes and reopens roads of a small
invented valley, and after each change asks which villages still have a route
to the hospital. Requires Python 3.9+ and a Knotrel server binary, v0.5.0 or
later. No existing server or graph is contacted.
"""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "quickstart"))

from network_demo import temporary_server  # noqa: E402

PLACES = {
    "1": "Hospital", "2": "West Junction", "3": "East Junction",
    "4": "Oakfield", "5": "Millbrook", "6": "Pinewood",
    "7": "Stoneford", "8": "Lakeside", "9": "Highmoor",
}
HOSPITAL = "1"
VILLAGES = ("4", "5", "6", "7", "8", "9")
ROADS = {
    "Station Road": ("1", "2"), "Market Road": ("1", "3"),
    "Oak Lane": ("2", "4"), "North Bridge": ("2", "5"),
    "Pine Road": ("3", "6"), "Quarry Road": ("3", "7"),
    "Forest Road": ("5", "6"), "Lake Road": ("7", "8"),
    "Mountain Pass": ("8", "9"), "Ridge Road": ("5", "9"),
}


def road(name, is_open):
    """The operation that closes or reopens a road; a closed road stays known."""
    source, target = ROADS[name]
    return {"op": "set_edge_enabled", "source": source, "target": target, "enabled": is_open}


def junction(node, is_open):
    """The operation that closes or reopens a junction, with every road through it."""
    return {"op": "set_node_active", "node": node, "active": is_open}


#: What happens, the operations it sends, and the villages expected to be cut off.
STEPS = (
    ("The river floods: North Bridge and Lake Road close",
     (road("North Bridge", False), road("Lake Road", False)), set()),
    ("A landslide closes Forest Road",
     (road("Forest Road", False),), {"5", "8", "9"}),
    ("East Junction is under water",
     (junction("3", False),), {"5", "6", "7", "8", "9"}),
    ("North Bridge reopens",
     (road("North Bridge", True),), {"6", "7"}),
    ("East Junction reopens",
     (junction("3", True),), set()),
)


def names(villages):
    return ", ".join(PLACES[village] for village in sorted(villages)) or "none"


def run(binary):
    """Play every step on a temporary server and verify each answer."""
    with temporary_server(binary) as post:
        def batch(operations):
            """Send the operations in one request and return their results."""
            return post("/v1/batch", {"operations": list(operations)})["results"]

        def change(operations):
            results = batch(operations)
            if any(result != {"result": "changed", "changed": True} for result in results):
                raise RuntimeError(f"Unexpected results: {results}")

        def routes(pairs):
            """One question per pair, in one request: is there still a route?"""
            results = batch({"op": "connected", "source": a, "target": b} for a, b in pairs)
            return [result["connected"] for result in results]

        def cut_off():
            answers = routes((village, HOSPITAL) for village in VILLAGES)
            return {village for village, reached in zip(VILLAGES, answers) if not reached}

        def check(title, expected):
            actual = cut_off()
            if actual != expected:
                raise RuntimeError(f"{title}: cut off {names(actual)}, expected {names(expected)}")
            print(f"{title}\n  cut off from the hospital: {names(actual)}")

        change({"op": "link", "source": a, "target": b} for a, b in ROADS.values())
        check("All roads open", set())
        for title, operations, expected in STEPS:
            change(operations)
            check(title, expected)
            if title.startswith("A landslide"):
                # Cut off from the hospital, but not from each other: one
                # field hospital can serve all three villages.
                if routes([("5", "8"), ("5", "9")]) != [True, True]:
                    raise RuntimeError("Millbrook, Lakeside and Highmoor should reach each other")
                print("  they still reach each other: one field hospital can serve all three")
        print("PASS: all expected answers verified; temporary server will stop.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Path to the knotrel-server executable")
    run(parser.parse_args().binary)
