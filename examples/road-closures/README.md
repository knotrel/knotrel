# Road closures: who can still reach the hospital?

Roads in a small valley close and reopen during a flood. After each change the
script asks Knotrel one question per village: *is there still any route to the
hospital?* The valley is invented.

```mermaid
flowchart LR
    H[["Hospital"]]
    W(("West Junction"))
    E(("East Junction"))
    H ---|Station Road| W
    H ---|Market Road| E
    W ---|Oak Lane| Oakfield
    W ---|North Bridge| Millbrook
    E ---|Pine Road| Pinewood
    E ---|Quarry Road| Stoneford
    Millbrook ---|Forest Road| Pinewood
    Stoneford ---|Lake Road| Lakeside
    Lakeside ---|Mountain Pass| Highmoor
    Millbrook ---|Ridge Road| Highmoor
```

## Run it

You need Python 3.9 or newer and a Knotrel server, v0.5.0 or later
([release binaries](https://github.com/knotrel/knotrel/releases)). From the
repository root:

```sh
python3 examples/road-closures/road_closures_demo.py /absolute/path/to/knotrel-server
# Windows: py examples/road-closures/road_closures_demo.py C:\path\to\knotrel-server.exe
```

The script starts its own temporary server and stops it at the end. It prints:

```text
All roads open
  cut off from the hospital: none
The river floods: North Bridge and Lake Road close
  cut off from the hospital: none
A landslide closes Forest Road
  cut off from the hospital: Millbrook, Lakeside, Highmoor
  they still reach each other: one field hospital can serve all three
East Junction is under water
  cut off from the hospital: Millbrook, Pinewood, Stoneford, Lakeside, Highmoor
North Bridge reopens
  cut off from the hospital: Pinewood, Stoneford
East Junction reopens
  cut off from the hospital: none
PASS: all expected answers verified; temporary server will stop.
```

## What it shows

- **A closure does not always cut someone off.** With North Bridge and Lake Road
  closed, every village still has a longer way round. Knotrel finds it; the
  application does not search for detours.
- **Closed is not deleted.** `set_edge_enabled` closes a road and
  `set_node_active` closes a junction with every road through it. Both stay in
  the graph, so reopening takes one operation. These operations need
  `KNOTREL_TOPOLOGY_LIFECYCLE=true`, which the script sets
  ([lifecycle contract](../../docs/topology-lifecycle.md)).
- **Several changes, one request.** Closures that happen together go in one
  `/v1/batch` request, and so do the questions about all the villages.
- **Any two places can be compared.** After the landslide, Millbrook, Lakeside
  and Highmoor cannot reach the hospital but can still reach each other.

## What it does not show

Knotrel says whether a route exists. It does not find the route, its length or
the travel time, and it does not know one-way roads: its graphs are undirected.
This is a demonstration, not a tool for emergency planning.
