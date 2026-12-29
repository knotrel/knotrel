# ADR 0053: model of the copy choice

`model.py` checks decision 3 of
[ADR 0053](../../architecture/0053-rebuilding-the-catalog-and-releasing-copies.md):
which copy of a graph a rebuilt catalog gives to its owner. It simulates one
graph on four nodes, with writes, crashes, returns, planned moves, adoptions,
claims that fail after their epoch was recorded, and interrupted deletions.
Then etcd is lost, and the script compares the copy each rule chooses with the
writes that were acknowledged.

Run it with the number of histories and a seed; it needs only Python 3:

```bash
python3 model.py 250000 1
```

Results for seeds 1 to 4, 250,000 histories each:

| Rule | Chosen without the operator | Histories that lost an acknowledged write |
| --- | ---: | ---: |
| ADR 0053 | 66 % | 0 |
| Highest epoch | 100 % | 9,274 |
| Highest position | 100 % | 0 |

**Limits.**
- The histories are random and much rougher than a real cluster, so 66 % says
  nothing about how often an operator would have to choose.
- Every node gives an inventory, no disk is lost, and an adoption starts from a
  stopped owner's final data (ADR 0031 decision 2). The highest position is
  safe only under that last assumption, which Knotrel cannot check.
- It models the design, not the code.
