# Durable graph: a crash loses nothing acknowledged

By default Knotrel keeps a graph in memory only: after a restart it is empty. A
**durable** graph also writes every change to disk before it answers. This
example kills the server and shows that the graph comes back as it was.

Durable graphs are experimental and off by default (new in 1.4).

## Run it

You need Python 3.9 or newer and a Knotrel server, v1.4.0 or later
([release binaries](https://github.com/knotrel/knotrel/releases)). From the
repository root:

```sh
python3 examples/durable-restart/durable_restart_demo.py /absolute/path/to/knotrel-server
# Windows: py examples/durable-restart/durable_restart_demo.py C:\path\to\knotrel-server.exe
```

The script starts its own temporary server, with a temporary data directory, and
removes both at the end. It prints:

```text
Graph written: 1 and 4 connected=true, version 3
Link 2-3 removed: 1 and 4 connected=false, version 4
Killing the server without warning, as a crash would
After the restart: 1 and 4 connected=false, version 4
Same write sent again: recognized, not applied twice: 1 and 4 connected=false, version 4
Link 2-3 back: 1 and 4 connected=true, version 5
PASS: all expected answers verified; temporary server and data will be removed.
```

## What it shows

- **Two settings make the default graph durable:** `KNOTREL_MODE=durable` and
  `KNOTREL_DATA_DIR`. Queries and changes use the same requests as before.
- **An answer means the change is on disk.** The server is killed without any
  chance to save, and the graph returns with the same content and version.
- **A write can be sent again safely.** If the answer to a write is lost, the
  client cannot know whether it was applied. The script sends the write with an
  `Idempotency-Key`; when the same key arrives again, the server recognizes it
  and does not apply it twice, even after a restart.

## What it does not show

The script ends the process, not the computer, so it does not test a power cut.
A durable graph does not protect against a lost disk either: for that, use
[backups](../../docs/http-api.md#backup-and-restore-experimental-new-in-14).

Read more: [durable graphs](../../docs/http-api.md#durable-graphs-experimental-new-in-14).
