# ADR 0056: model of the replicated commit

`model.py` checks decisions 1, 4 and 5 of
[ADR 0056](../../architecture/0056-replicated-commits-and-the-turn.md): when a
replicated write is committed, how the in-sync set changes, and what a new
leader may serve. It visits every reachable state of one graph on three nodes
within the bounds given, so it has no seed and every run gives the same counts.

The property: what a client was shown, by an answered write or a read, is never
lost or replaced.

It needs only Python 3 and about half a minute per command:

```bash
python3 model.py --all
python3 model.py --records 3 --epochs 3 --losses 1
python3 model.py --records 2 --epochs 4 --losses 2
```

`--all` also runs five variants, each with one rule removed. The exit status is
0 only if the rules of the ADR hold and every variant fails.

| Rules | Records, epochs, lost disks | States | Result |
| --- | --- | ---: | --- |
| ADR 0056 | 2, 3, 1 | 441,038 | no violation |
| ADR 0056 | 2, 3, 2 | 763,462 | no violation |
| ADR 0056 | 3, 3, 1 | 1,511,466 | no violation |
| ADR 0056 | 2, 4, 2 | 1,830,617 | no violation |
| An added member is waited for only once etcd confirms it | 2, 3, 1 | stops at the first | violation |
| A removed member is no longer waited for once the removal is sent | 2, 3, 1 | stops at the first | violation |
| A new leader serves reads at the commit position it knows | 2, 3, 1 | stops at the first | violation |
| A new leader serves its whole log at once | 2, 3, 1 | stops at the first | violation |
| A member that lost its copy gets a new one without being removed first | 2, 3, 1 | stops at the first | violation |

For each violation the script prints the shortest history that leads to it.

**Limits.**
- It models the design, not the code.
- An old leader stops serving and loses its claim in one step. That order comes
  from the lease deadline of ADR 0026, which the model does not check.
- Clocks, the engine, level `leader`, promotions with accepted data loss and
  compromised nodes are left out.
