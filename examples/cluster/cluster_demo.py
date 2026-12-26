#!/usr/bin/env python3
"""Three Knotrel nodes: find a graph, move it, lose its node and get it back.

Starts etcd in Docker and three temporary nodes on this computer, then stops
and removes everything. Requires Python 3.9+, Docker, the ``openssl`` command
and a Knotrel server binary, v1.5.0 or later. Cluster mode is experimental.
"""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from demo_server import CHANGED, DemoServer, request, running  # noqa: E402

ETCD_IMAGE = "gcr.io/etcd-development/etcd:v3.6.5"
NODES = ("n1", "n2", "n3")


def command(*words, cwd=None):
    done = subprocess.run(words, cwd=cwd, capture_output=True, text=True, check=False)
    if done.returncode:
        raise RuntimeError(f"{' '.join(words[:3])} failed: {done.stderr.strip()}")
    return done.stdout.strip()


def certificates(directory):
    """A throwaway CA, etcd's server certificate and one client certificate per node."""
    command("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
            "-subj", "/CN=knotrel-demo-ca", "-keyout", "ca-key.pem", "-out", "ca.pem", cwd=directory)
    usages = {name: "extendedKeyUsage=clientAuth\n" for name in NODES}
    usages["etcd"] = "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n"
    for name, usage in usages.items():
        (directory / f"{name}.ext").write_text(usage, encoding="ascii")
        command("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}",
                "-keyout", f"{name}-key.pem", "-out", f"{name}.csr", cwd=directory)
        command("openssl", "x509", "-req", "-in", f"{name}.csr", "-CA", "ca.pem", "-CAkey",
                "ca-key.pem", "-CAcreateserial", "-days", "2", "-extfile", f"{name}.ext",
                "-out", f"{name}.pem", cwd=directory)
    # The container's user must be able to read etcd's key; all of this is throwaway.
    (directory / "etcd-key.pem").chmod(0o644)


@contextmanager
def etcd(tls):
    """One etcd member in Docker; yields its URL. A real cluster needs three or five."""
    name = f"knotrel-demo-etcd-{os.getpid()}"
    command("docker", "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::2379",
            "-v", f"{tls}:/tls:ro", ETCD_IMAGE, "/usr/local/bin/etcd",
            "--data-dir", "/tmp/etcd", "--listen-client-urls", "https://0.0.0.0:2379",
            "--advertise-client-urls", "https://127.0.0.1:2379",
            "--cert-file", "/tls/etcd.pem", "--key-file", "/tls/etcd-key.pem",
            "--client-cert-auth", "--trusted-ca-file", "/tls/ca.pem")
    try:
        yield "https://" + command("docker", "port", name, "2379/tcp").splitlines()[0]
    finally:
        command("docker", "rm", "-f", name)


def free_port():
    """A port that is free now: nodes must announce their address before they start."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def node(binary, directory, name, etcd_url):
    data, tls = directory / f"{name}-data", directory / "tls"
    data.mkdir()
    client, internal = f"127.0.0.1:{free_port()}", f"127.0.0.1:{free_port()}"
    return DemoServer(
        binary, directory, name, KNOTREL_ADDR=client, KNOTREL_DATA_DIR=str(data),
        KNOTREL_STORAGE_FORMAT_UPGRADE="true", KNOTREL_CLUSTER="true",
        KNOTREL_CLUSTER_NODE_ID=name, KNOTREL_CLUSTER_ADVERTISE_URL=f"http://{client}",
        KNOTREL_CLUSTER_INTERNAL_LISTEN=internal, KNOTREL_CLUSTER_ETCD_ENDPOINTS=etcd_url,
        KNOTREL_CLUSTER_ETCD_CA_FILE=str(tls / "ca.pem"),
        KNOTREL_CLUSTER_ETCD_CERT_FILE=str(tls / f"{name}.pem"),
        KNOTREL_CLUSTER_ETCD_KEY_FILE=str(tls / f"{name}-key.pem"))


def wait_for(what, condition, seconds=45):
    """Ask again until the condition holds; return what it returned."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = condition()
        if result:
            return result
        time.sleep(0.25)
    raise RuntimeError(f"Timed out after {seconds} seconds waiting for {what}")


def ask(first, graph, payload):
    """Send a request to any node and follow its hints to the graph's owner.

    Returns the final status, the body and the names of the owners it was sent
    on to. A node that cannot be reached counts as an unavailable owner (503).
    """
    url, hints = f"http://{first.address}", []
    for _ in range(4):
        try:
            status, _, body = request(f"{url}/v1/graphs/{graph}/batch", "POST", payload)
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            return 503, None, hints
        if status != 421:
            return status, body, hints
        hints.append(body["owner"]["node"])
        url = body["owner"]["url"]
    raise RuntimeError(f"Too many hints: {hints}")


def play(nodes):
    n1, n2, n3 = (nodes[name] for name in NODES)
    question = {"operations": [{"op": "connected", "source": "1", "target": "3"}]}

    def answered(first):
        status, body, hints = ask(first, graph, question)
        return hints if status == 200 and body["results"][0].get("connected") is True else None

    def check(title, first, owner):
        """The first node must point to the owner, which must know the graph."""
        hints = wait_for(title, lambda: answered(first))
        if hints != [owner]:
            raise RuntimeError(f"{title}: hints {hints}, expected {owner}")
        print(f"{title}\n  asked {first.name}, sent on to {owner}: 1 and 3 connected=true")

    def registered():
        return [entry["node"] for entry in n3.request("GET", "/v1/cluster/nodes")[2].get("nodes", [])]

    for server in nodes.values():
        server.start()
    wait_for("the three nodes", lambda: registered() == list(NODES))
    print("Three nodes are up: n1, n2, n3")

    created = wait_for("a graph on n1", lambda: created_graph(n1))
    graph = created["id"]
    links = [{"op": "link", "source": "1", "target": "2"}, {"op": "link", "source": "2", "target": "3"}]
    status, body, hints = ask(n1, graph, {"operations": links})
    if status != 200 or hints or body["results"] != [CHANGED, CHANGED]:
        raise RuntimeError(f"Unexpected answer to the first write: {status} {body} {hints}")
    check("The graph is on n1. Any node knows where it is", n3, "n1")

    status, _, body = n3.request("POST", f"/v1/cluster/graphs/{graph}/move", {"destination": "n2"})
    if status != 202:
        raise RuntimeError(f"The move was refused: {status} {body}")
    wait_for("the move", lambda: moved(n3, graph, "n2"))
    check("The graph moved to n2 while the nodes kept running", n3, "n2")

    n1.stop()
    check("n1 is shut down. Nobody needs it any more", n3, "n2")

    n2.kill()
    status, _, _ = ask(n3, graph, question)
    if status != 503:
        raise RuntimeError(f"The graph should be unavailable without n2, got {status}")
    print("n2 crashed: the graph is unavailable. It has one owner and no replica")

    n2.start()
    check("n2 is back with its data. So is the graph", n3, "n2")
    print("PASS: all expected answers verified; nodes, etcd and data will be removed.")


def created_graph(server):
    status, _, body = server.request("POST", "/v1/graphs", {"mode": "durable", "name": "demo"},
                                     Idempotency_Key="create-demo-graph")
    return body if status == 201 else None


def moved(server, graph, destination):
    _, _, entry = server.request("GET", f"/v1/cluster/graphs/{graph}")
    move = entry.get("move_request") or {}
    if move.get("state") == "failed":
        raise RuntimeError(f"The move failed: {move.get('reason')}")
    return (entry.get("claim") or {}).get("node") == destination


def run(binary):
    """Prepare certificates, etcd and nodes, play the scenario, remove everything."""
    with tempfile.TemporaryDirectory(prefix="knotrel-demo-") as name:
        directory = Path(name).resolve()
        (directory / "tls").mkdir()
        certificates(directory / "tls")
        with etcd(directory / "tls") as url:
            nodes = {name: node(binary, directory, name, url) for name in NODES}
            with running(*nodes.values()):
                play(nodes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Path to the knotrel-server executable")
    run(parser.parse_args().binary)
