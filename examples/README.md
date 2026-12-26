# Knotrel examples

The first four run with one command: give them a Knotrel server binary, and they
start temporary servers, check every answer and clean up. They need Python 3.9
or newer and no Python packages; the cluster example also needs Docker and
`openssl`.

| Example | What it answers |
| --- | --- |
| [Quickstart](quickstart/network_demo.py) | Are two endpoints still connected when devices fail and return? |
| [Road closures](road-closures/README.md) | Which villages can still reach the hospital during a flood? |
| [Durable graph](durable-restart/README.md) | Is the graph still there after the server crashes? |
| [Cluster](cluster/README.md) | How do several nodes share graphs, and what happens when one is lost? |
| [Power grid](power-grid/README.md) | Which customers lose their path to the substation? With a [tutorial](../docs/tutorials/power-grid.md); you start the server yourself |

Deployment examples:

| Example | What it contains |
| --- | --- |
| [PostgreSQL feeder](postgres-feeder/README.md) | A Compose setup that keeps Knotrel synchronized with PostgreSQL tables |
| [Gateway](gateway/) | A gateway that authenticates requests before they reach Knotrel |
| [Container](container/) | A container image of the server and a check of its deployment |
| [Observability](observability/) | Prometheus alert rules for one server and for a cluster |
