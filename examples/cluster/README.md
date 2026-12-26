# Cluster: three nodes, one graph that moves

In cluster mode several Knotrel nodes share the work: each graph lives on one
node, its **owner**, and every node knows where it is. This example finds a
graph from another node, moves it, shuts its old node down, then crashes its new
node and brings it back.

Cluster mode is experimental and off by default (new in 1.5).

```mermaid
flowchart LR
    C["Client"] -->|1. asks any node| N3["n3"]
    N3 -.->|2. answers: ask n2| C
    C -->|3. asks the owner| N2["n2, owns the graph"]
    N1["n1"] --- E[("etcd: who owns what")]
    N2 --- E
    N3 --- E
```

## Run it

You need Python 3.9 or newer, Docker, the `openssl` command and a Knotrel
server, v1.5.0 or later
([release binaries](https://github.com/knotrel/knotrel/releases)). It is tested
on Linux and macOS. From the repository root:

```sh
python3 examples/cluster/cluster_demo.py /absolute/path/to/knotrel-server
```

The script starts etcd in Docker, where the nodes record who owns each graph,
and three nodes on this computer. It creates throwaway certificates for them,
and removes everything at the end except the etcd image, which the first run
downloads. It prints:

```text
Three nodes are up: n1, n2, n3
The graph is on n1. Any node knows where it is
  asked n3, sent on to n1: 1 and 3 connected=true
The graph moved to n2 while the nodes kept running
  asked n3, sent on to n2: 1 and 3 connected=true
n1 is shut down. Nobody needs it any more
  asked n3, sent on to n2: 1 and 3 connected=true
n2 crashed: the graph is unavailable. It has one owner and no replica
n2 is back with its data. So is the graph
  asked n3, sent on to n2: 1 and 3 connected=true
PASS: all expected answers verified; nodes, etcd and data will be removed.
```

## What it shows

- **Any node can be asked.** A node that does not own the graph answers 421 with
  the owner's address, and the client sends the same request there. The function
  `ask` does this; in Rust, [`knotrel-client`](../../docs/rust-client.md) does it
  for you.
- **A graph can move while the cluster runs**, for example before maintenance.
  After the move its old node can be shut down.
- **There is no replication.** Each graph has one copy, on its owner. When that
  node crashes, the graph is unavailable until the node returns with its data;
  no other node takes over by itself. The graph here is
  [durable](../durable-restart/README.md), so it comes back complete. The
  restarted node first waits for its old lease to end, up to ten seconds.

## Not a deployment to copy

Everything runs on one computer with a single etcd member, so losing it stops
the cluster. A real cluster needs three or five etcd members, separate machines
and a protected network between the nodes: follow the
[cluster deployment guide](../../docs/cluster-deployment.md).
