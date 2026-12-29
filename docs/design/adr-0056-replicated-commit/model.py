#!/usr/bin/env python3
"""Exhaustive model of the commit rules of ADR 0056 for one replicated graph.

Three nodes, level `in_sync`, `min_in_sync` = 2. Every reachable state within
the bounds is visited, so a run has no seed and always gives the same result.

    python3 model.py [--records 2] [--epochs 3] [--variant NAME | --all]

A record is its epoch tag: a leader never writes a position twice in one
epoch, so (position, tag) identifies it. `seen` is the longest history that an
answer has ever shown (an acknowledged write or a read). The property checked
is that a leader that serves shows a history that starts with `seen`: nothing
acknowledged or read is ever lost or replaced.

Modelled as one step: the old leader stops serving and its claim ends (ADR 0026
decision 4 orders the two). Not modelled: clocks, the engine, level `leader`,
promotions with accepted data loss, a compromised node.
"""
import argparse
import time
from collections import namedtuple

N = (0, 1, 2)
MIN_IN_SYNC = 2

# Each variant removes one rule. The model must find a violation in it.
VARIANTS = {
    "adr": "the rules of ADR 0056",
    "late-wait": "an added member is waited for only once etcd confirms it",
    "early-drop": "a removed member is no longer waited for once the removal is sent",
    "read-known": "a new leader serves reads at the commit position it knows",
    "read-all": "a new leader serves everything in its log at once",
    "copy-while-member": "a member that lost its copy gets a new one without being removed first",
}

# copies: per node, a tuple of epoch tags, or None without a copy
# known:  per node, the commit position learned from a leader, or None
# epoch, owner, claim, members: what etcd holds
# lead: the leader's memory, or None: (serving, commit, confirmed members,
#       extra nodes waited for, reported positions, transaction in flight)
State = namedtuple("State", "copies known epoch owner claim members lead seen losses")
Lead = namedtuple("Lead", "serving commit members extra reported flight")


def put(t, i, v):
    return t[:i] + (v,) + t[i + 1:]


def common(a, b):
    n = 0
    while n < len(a) and n < len(b) and a[n] == b[n]:
        n += 1
    return n


def steps(s, v, records, epochs, losses):
    out = []
    l = s.lead
    o = s.owner
    if l is not None:
        log = s.copies[o]
        if len(log) < records and l.serving:
            grown = put(s.copies, o, log + (s.epoch,))
            out.append(("append", s._replace(copies=grown)))
        # Commit everything the leader holds.
        waited = l.members | l.extra
        if v == "early-drop" and l.flight and l.flight[0] == "remove":
            waited = waited - {l.flight[1]}
        p = len(log)
        if ((p > l.commit or not l.serving) and len(l.members) >= MIN_IN_SYNC
                and all(m == o or l.reported[m] >= p for m in waited)):
            out.append(("commit", s._replace(lead=l._replace(serving=True, commit=p))))
        for m in N:
            if m == o:
                continue
            copy = s.copies[m]
            if copy is not None:
                # Fetch: drop what the leader does not have, take one more record.
                n = common(copy, log)
                for size in {n, min(n + 1, len(log))}:
                    if (copy, l.reported[m]) != (log[:size], size):
                        out.append((f"fetch {m}", s._replace(
                            copies=put(s.copies, m, log[:size]),
                            known=put(s.known, m, None) if copy != log[:size] else s.known,
                            lead=l._replace(reported=put(l.reported, m, size)))))
                if l.serving and s.known[m] != l.commit and copy == log[:len(copy)]:
                    out.append((f"learn {m}", s._replace(known=put(s.known, m, l.commit))))
            elif v == "copy-while-member" or m not in l.members | l.extra:
                out.append((f"new copy {m}", s._replace(
                    copies=put(s.copies, m, ()), known=put(s.known, m, None),
                    lead=l._replace(reported=put(l.reported, m, -1)))))
            if l.flight is None:
                if m in l.members:
                    out.append((f"send remove {m}",
                                s._replace(lead=l._replace(flight=("remove", m, False)))))
                elif l.reported[m] >= (l.commit if l.serving else len(log)) and copy is not None:
                    # A leader that does not serve yet asks for its whole log.
                    extra = l.extra if v == "late-wait" else l.extra | {m}
                    out.append((f"send add {m}", s._replace(
                        lead=l._replace(extra=extra, flight=("add", m, False)))))
        if l.flight:
            kind, m, applied = l.flight
            if not applied:
                members = s.members | {m} if kind == "add" else s.members - {m}
                out.append((f"etcd {kind} {m}", s._replace(
                    members=members, lead=l._replace(flight=(kind, m, True)))))
            # The leader reads the record again: applied or not, it now knows.
            out.append((f"confirm {kind} {m}", s._replace(lead=l._replace(
                members=s.members, extra=l.extra - {m}, flight=None))))
    # The leader stops and its claim ends; a transaction in flight then fails.
    if s.claim:
        out.append(("leader lost", s._replace(
            claim=False, lead=None, known=put(s.known, o, None))))
    elif s.epoch < epochs:
        for x in N:
            log = s.copies[x]
            # The owner may claim again; another node needs to be a member.
            if log is None or (x != o and x not in s.members):
                continue
            members = s.members if x == o else frozenset({x})
            known = s.known[x]
            serving, commit = known == len(log), known if known is not None else -1
            if v == "read-known" and known is not None:
                serving, commit = True, min(known, len(log))
            if v == "read-all":
                serving, commit = True, len(log)
            out.append((f"claim {x}", State(
                s.copies, put(s.known, x, None), s.epoch + 1, x, True, members,
                Lead(serving, commit, members, frozenset(), (-1, -1, -1), None),
                s.seen, s.losses)))
    for n in N:
        if n == o and s.claim:
            continue
        if s.known[n] is not None:
            out.append((f"restart {n}", s._replace(known=put(s.known, n, None))))
        if s.losses < losses and s.copies[n] is not None:
            out.append((f"disk lost {n}", s._replace(
                copies=put(s.copies, n, None), known=put(s.known, n, None),
                losses=s.losses + 1)))
    return out


def settle(s):
    """Records what a serving leader shows. Returns None on a violation."""
    if s.lead is None or not s.lead.serving:
        return s
    shown = s.copies[s.owner][:s.lead.commit]
    if shown[:len(s.seen)] != s.seen:
        return None
    return s._replace(seen=shown)


def run(v, records, epochs, losses):
    every = frozenset(N)
    start = State(((), (), ()), (None,) * 3, 1, 0, True, every,
                  Lead(True, 0, every, frozenset(), (0, 0, 0), None), (), 0)
    parent = {start: None}
    level = [start]
    transitions = 0
    # States where a node other than the previous leader serves a graph that
    # was not empty, after having to commit again: shows that the run covers
    # the interesting case.
    again = 0
    while level:
        following = []
        for s in level:
            for name, t in steps(s, v, records, epochs, losses):
                transitions += 1
                kept = settle(t)
                if kept is None:
                    path, at = [name], s
                    while parent[at]:
                        at, step = parent[at]
                        path.append(step)
                    return len(parent), transitions, again, path[::-1]
                if kept not in parent:
                    again += (name == "commit" and s.epoch > 1 and not s.lead.serving
                              and s.owner != 0 and bool(s.seen))
                    parent[kept] = (s, name)
                    following.append(kept)
        level = following
    return len(parent), transitions, again, None


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--records", type=int, default=2)
    parser.add_argument("--epochs", type=int, default=3)
    parser.add_argument("--losses", type=int, default=1)
    parser.add_argument("--variant", choices=VARIANTS, default="adr")
    parser.add_argument("--all", action="store_true")
    a = parser.parse_args()
    failed = False
    for v in VARIANTS if a.all else [a.variant]:
        began = time.monotonic()
        states, transitions, again, path = run(v, a.records, a.epochs, a.losses)
        verdict = "no violation" if path is None else "VIOLATION: " + ", ".join(path)
        print(f"{v}: {states} states, {transitions} transitions, "
              f"{again} commits by a new leader before serving: {verdict}", flush=True)
        print(f"  ({VARIANTS[v]}; {time.monotonic() - began:.0f} s)", flush=True)
        failed |= (path is None) != (v == "adr")
    raise SystemExit(failed)


if __name__ == "__main__":
    main()
