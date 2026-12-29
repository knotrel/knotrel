---
layout: default
title: Examples
---
# Examples

Small programs that show Knotrel at work. Each of the first four runs with one command: it starts its own temporary server, checks every answer and cleans up at the end. No existing server or graph is touched.

You need Python 3.9 or newer, a [server binary](https://github.com/knotrel/knotrel/releases) and a clone of the [repository](https://github.com/knotrel/knotrel). For example, from the repository root:

```sh
python3 examples/road-closures/road_closures_demo.py /absolute/path/to/knotrel-server
```

## Is the network still connected?

**[Quickstart](https://github.com/knotrel/knotrel#quickstart-a-failure-and-a-recovery).** Two routes join a source and a destination. Devices on them fail and return, and one question is asked each time: are the two ends still connected?

## Who can still reach the hospital?

**[Road closures](https://github.com/knotrel/knotrel/tree/main/examples/road-closures).** A flood closes roads in a valley. Some closures only make the trip longer; others cut villages off. The example finds which ones, and shows that three isolated villages can still reach each other.

## Is the graph still there after a crash?

**[Durable graph](https://github.com/knotrel/knotrel/tree/main/examples/durable-restart)** (experimental feature, new in 1.4). The server is killed without warning and started again: the graph comes back as it was. A write whose answer was lost is sent again and is not applied twice.

## How do several nodes share graphs?

**[Cluster](https://github.com/knotrel/knotrel/tree/main/examples/cluster)** (experimental feature, new in 1.5; needs Docker and `openssl`). Three nodes: ask any of them and it points to the one that owns the graph. The graph moves to another node, then that node crashes and returns. There is no replication, and the example shows what that means.

## Which customers lose their supply path?

**[Power grid](tutorials/power-grid.md)**, a step-by-step tutorial. Opening one connection leaves three meters without a path to the substation; closing a reserve connection restores it. You start the server yourself.

## Deploy and integrate

- [PostgreSQL feeder](https://github.com/knotrel/knotrel/tree/main/examples/postgres-feeder): a Compose setup that keeps Knotrel synchronized with PostgreSQL tables.
- [Gateway](https://github.com/knotrel/knotrel/tree/main/examples/gateway): authenticate requests before they reach Knotrel.
- [Container](https://github.com/knotrel/knotrel/tree/main/examples/container): an image of the server and a check of its deployment.
- [Observability](https://github.com/knotrel/knotrel/tree/main/examples/observability): Prometheus alert rules for one server and for a cluster.
