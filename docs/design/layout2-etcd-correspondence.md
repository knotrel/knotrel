# Layout 2 on etcd: correspondence with the model (#409, W2)

Status: evidence for the W2 step of
[#409](https://github.com/knotrel/knotrel/issues/409), 2026-12-19. It
checks that the etcd backend of control-plane layout 2 does what the model
of the [W1 gate](layout2-model-gate.md) verified. W3 (server and API) and
W4 (upgrade tool) wait for it.

The backend (`crates/knotrel-cluster/src/etcd/layout2/`) is compiled into
the same binary as layout 1, since rollback needs layout 1. W2 left the
production path unchanged; W3 wires it into the server, which selects the
layout from the layout record at startup (`crates/knotrel-server/src/cluster/layout.rs`).
The W3 additions are marked "W3" below.

**Result.** No substantive divergence was found. The differences listed in
section 4 refuse the same transactions as the model or more, and none
weakens a property the gate checks.

## 1. How the backend reuses the model

The backend does not reimplement the protocol. It runs the model's code on
etcd data:

- **The same rules and reader.** Every write calls the model's
  `ops::prepare_with` with the same rule as the in-memory layout 2
  (`rules::*`), and every read uses the model's reader (ADR 0045's reader
  rule, as amended by ADR 0047). The rule runs on a model store `Kv` built
  from etcd keys read at one revision R.
- **A partial store, completed at one revision.** The store holds only
  the keys the rule asked for. Each lookup it lacks (a key, a prefix or a
  lease) is recorded as a miss, and the result is then thrown away. The
  backend fetches the misses at revision R and runs the rule again, until
  a run has no miss (`Store::fixpoint_at`). The final run has therefore
  read the state at R for every key it looked at, as if it had run on the
  whole store at R. A lookup the store holds but reports missing is an
  error, not a retry. When the rule asks about a graph outside its scope
  (`OutOfScope`), the scope is widened and the rule runs again.
- **The same transactions.** The model's transaction is sent as one etcd
  transaction (`Store::etcd_txn`):
  - its compares, on the modification revision of each key, with 0 for
    an absent key. Revisions need no translation: the model store built
    from the snapshot carries etcd's revisions;
  - one more compare, on `admin/members` (section 4.2);
  - its puts, each with its lease, and its deletes.
- **The same principals.** Node `x` writes as etcd user `x`, whose role
  `knotrel-node-x` grants read-write on `n/x/` only. Every node also has
  `knotrel-read`, which reads the whole prefix. The operator tool writes
  as root, the only principal that writes `admin/`. etcd enforces the
  per-node write isolation of ADR 0037 that the model enforces in its
  store.
- **Compare failure.** The backend reads again and runs the rule again,
  up to 32 times. A permission refusal marks the node excluded (section 3,
  step b).

So the correspondence rests on two claims, each checked below:
1. etcd's store gives the model's transactions the results the model's
   store gives them (section 2).
2. The parts the model does not contain are correct on their own: the
   operator tool, the split adoption, the members compare, the
   `max-txn-ops` check and the watch (sections 3 and 4).

## 2. The store: model traces replayed on etcd

`etcd::layout2::tests::model_traces_replay_identically` runs gate
simulations with the model store's events recorded
(`memory::layout2::kv::recording`):
- users created, and write roles revoked and granted;
- leases granted, revoked by their node, and ended;
- seeded keys;
- every transaction with the result the model gave it.

It sends each event to a three-member etcd as the principal that made it,
then compares:
- **Each outcome.** Applied, compare failed, permission denied, lease not
  found, too many operations, duplicate key. The model checks a put's lease
  before the compares, while etcd checks it after them. So "lease not
  found" and "compare failed" are counted as the same refusal (nothing
  applies either way) and reported apart.
- **The final store.** The same keys, values and leases, and modification
  revisions that map onto each other. A model compare at revision m becomes
  a compare at the etcd revision of the write that gave the key revision m.

**Results.** Ten seeds of each of the 8 classes, on etcd v3.5.21 and
v3.6.5 alike:

| Model \ etcd | Applied | Compare failed | Permission denied | Lease not found |
| --- | ---: | ---: | ---: | ---: |
| Applied | 5,743 | 0 | 0 | 0 |
| Compare failed | 0 | 114 | 0 | 0 |
| Permission denied | 0 | 0 | 438 | 0 |
| Lease not found | 0 | 124 | 0 | 239 |

- There were 10,601 events and 6,471 transactions.
- Outside the lease-or-compare ordering, every outcome matched, and so did
  every final store.
- The 124 "lease not found, compare failed" cases are all of one kind. The
  lease had ended, and ending it deleted a key the transaction compares, so
  etcd reports the compare. Both stores refuse the transaction.

## 3. The exclusion (gate section 9.1)

`Operator::exclude`, with the node side in `EtcdLayout2`:

| Step | Model | etcd | Test |
| --- | --- | --- | --- |
| (a) role, then lease | role revoke, lease revoke once the role revoke is known applied | `user/revoke` of `knotrel-node-x`, retried until known applied. Then every lease attached to a key under `n/x/`, read after the role revoke, each retried until known applied | `exclusion_then_adoption` |
| (b) detection | stop at a refused write, a failed keep-alive or a lease seen ended | a write refused with "permission denied" sets `excluded`. Later writes, keep-alives and lease grants are refused locally | `exclusion_then_adoption`, `requests_sent_before_a_revocation_are_refused_after_it` |
| (c) the wait | complete TTL × (1 + ρ) after both revocations are known applied | `Exclusion::complete_at`, taken after the last lease revoke is known applied | `exclusion_then_adoption`, `concurrent_operators_assign_one_holder` |

- **Writes in flight.** The model refuses a write applied after the role
  revoke. etcd checks permissions when it applies a request, not when the
  request arrives. Measured on v3.5.21 and v3.6.5: a transaction built and
  sent before the role revoke, held, and delivered after it, is refused
  with "permission denied". A claim put held until after its lease ended
  is refused too, either for its compares or for the lease. Both are
  covered by `requests_sent_before_a_revocation_are_refused_after_it`.
- **Leases with no key.** A lease the node holds with no key attached is
  not revoked. With the role revoked, the node cannot attach a key to it,
  and in the model the claim gap concerns only keys.
- **Detection on the keep-alive stream.** The node side of a lease seen
  ended is the server's lease-loss path, connected to this backend as it is
  to layout 1 (W3).
- **Detection while not writing (W3).** The model's node sees a role
  revoke at its next step even when it writes nothing. A server node that
  only serves reads would see it only through its lease. W3 adds an active
  check at every maintenance step (every 3 seconds): a transaction whose
  compare never holds, with a put under `n/x/` in its success branch and a
  read of `admin/members` in its failure branch. etcd checks the
  permissions of both branches before it evaluates the compare, so a
  revoked role is refused with "permission denied" and a granted one
  writes nothing (`the_write_role_check_finds_a_revoked_role_and_writes_nothing`).
  On any detection the server node drops its lease and claims at once,
  reports `excluded`, and never joins again in the process. Its local
  deadline is the renewal time plus the TTL minus 1 second of drift, so a
  node that never sees the revocation stops before the operator's wait of
  TTL × (1 + ρ) ends, as step (c) assumes. The TTL here is the one the
  node asks for, `EXCLUSION_LEASE_TTL` (10 s). The server takes its lease
  TTL from that constant, and the unit test
  `the_lease_ttl_is_the_one_the_exclusion_wait_assumes` checks it. The
  local deadline never counts a larger TTL that etcd grants (etcd raises
  a TTL below about 1.5 election timeouts to that value), so a lease that
  outlives the wait in etcd still does not extend the node's own deadline
  (`a_larger_granted_ttl_does_not_lengthen_the_deadline`). The server test
  `layout2_nodes_start_route_and_stop_when_excluded` checks that a node
  stops before that wait ends.
- **ADR 0047 decisions 2, 6 and 8, and ADR 0043 decision 6.**
  - Decision 2 (`ops::operator_assignable`) guards `Operator::write_record`
    and, through the compared record key, the candidate's claim.
  - Decision 6's anchors come from the model's `ops::anchor_writes`, used
    by both the simulator and `Operator::revoke_key`.
  - Decision 8: `Operator::retire_key` refuses while `untaken_under(kid)`
    finds a handover not yet taken.
  - ADR 0043 (the liveness key, promotion and decision 6's read after a
    lapse) has no API in the `ControlPlane` trait yet; it arrives with
    #412. The backend therefore has no promotion path that could bypass
    decision 6.

## 4. What the model does not contain

### 4.1 The split adoption

In the model and the in-memory layout 2, an adoption is one transition
(`Adoption::Combined`): the operator record and the candidate's record are
two transactions prepared from one read, applied one after the other. On
etcd only root writes `admin/`, so the tool writes the record
(`Operator::assign_adoption`). The candidate then reads again and writes
only its own side (`Adoption::CandidateOnly`). That side requires the
record to name it at the logical epoch, and compares the record's key, so
a rival record written in between refuses it.

The gate's sweeps never ran this order, in which other steps can run
between the operator's record and the candidate's claim. W2 adds a
simulator mode for it, `KNOTREL_GATE_SPLIT_ADOPTION=1`, off by default so
the gate's figures are unchanged. In it:
- the candidate's side runs after the record, after zero to three other
  steps chosen at random;
- it is prepared with `CandidateOnly` from a new read;
- it is dropped if the candidate lost its lease or went down meanwhile,
  which leaves an incomplete assignment that decision 2 lets the tool
  replace.

**Results.** 10,000 seeds of each of the 8 classes in this mode, all with
no violation of any gate property.
- Two classes adopt. In Adoption, 5,342 candidate sides were prepared
  after the record and all applied; in NodeFaults, 5,164 were prepared and
  all applied.
- A candidate whose re-read no longer allowed its side (the record
  replaced, or the graph moved on) prepared nothing and wrote nothing.
  These cases are not counted.
- The other six classes prepared no candidate side in this mode. They
  are included as a check.

On etcd, `concurrent_operators_assign_one_holder` runs two tool instances
assigning one graph to two candidates. Decision 2 lets a second record
replace the first while it is incomplete, so both records may land, but
exactly one candidate adopts, and the loser's later attempt is refused.

The server (W3) maps a candidate side refused for want of a record naming
it (`Conflict::NotOwner` on layout 2) to 409 `adoption_not_assigned`. The
refused side wrote nothing, because the record check comes before any write
is prepared. The server test `layout2_nodes_start_route_and_stop_when_excluded`
starts a node on the excluded node's data directory. It checks that the
adoption is refused and that the catalog entry is unchanged, then that it
succeeds once the tool has assigned it.

### 4.2 The node set: `admin/members`

The model's transactions compare the keys of every node's namespace that
the rule depends on: for example, that no node has a record of the graph.
The node set is the set of provisioned nodes. On etcd it is the list
`admin/members`, which only the tool writes (`Operator::provision`). Every
transaction compares that list's modification revision. A node provisioned
between a node's read and its transaction would otherwise have keys the
transaction did not compare. With the compare, such a transaction is
refused and run again against the new list. This only refuses more than
the model.

Each etcd transaction is one compare larger than the model's: 3n + 4
compares for a creation, 2n + 8 for a take-over, 2n + 2 for an operator
record. `ops::max_nodes_on_etcd(L)` is `max_nodes_for(L − 1)`, which gives
41 nodes at the default limit of 128, as in the model (gate section 10).

### 4.3 The `max-txn-ops` check (gate section 10)

- **etcd does not report the limit.** Checked on v3.5.21 and v3.6.5: no
  field of the maintenance status or the member list carries it, and no
  metric names it.
- **The setting.** `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` defaults to 128;
  values below 8 are refused (`probe::max_txn_ops_setting`).
- **The probe** (`probe::probe_members`) sends, to each member with its
  own client, a read-only transaction of L compares on an absent key. It
  must succeed, and one of L + 1 compares must be refused as too large,
  so the probe measures each member's limit exactly. It writes nothing:
  the store revision is unchanged. Measured: 225 to 236 ms for three
  members at L = 128 (`the_probe_confirms_each_members_limit`).
- **The refusal.** The node set is `admin/members`, and only provisioning
  grows it, so the limit is enforced there. The tool provisions a node only
  if the node count, including the new node, stays within
  `max_nodes_on_etcd(setting)`. The refusal names both numbers, the
  setting and the etcd flag. From 80 % of the limit the result carries a
  warning (`Provisioned::warn`). The provisioning transaction compares the
  list it read, so concurrent admissions cannot overshoot. In
  `concurrent_admissions_stop_at_the_limit`, 8 nodes race against a limit
  of 5 (setting 20) and exactly 5 are admitted. An unprovisioned node has
  no etcd user, so it cannot register past the limit.
- **Startup and margin (W3).** A server node on layout 2 runs the probe on
  every member at startup and refuses to start when a member's limit is
  below `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS`, or when the node list is longer
  than the setting allows. It logs a warning from 80 % of the limit, at
  startup and whenever its maintenance step reads the count across it, and
  exports the limit and the margin
  (`knotrel_cluster_layout2_node_limit`, `knotrel_cluster_layout2_node_margin`).
  In `admissions_race_to_the_default_limit_of_41`, 45 tools race at the
  default of 128 and exactly 41 nodes are admitted.
- **The limit is real.** In `forty_one_nodes_fit_the_default_limit`, 41
  nodes create, claim and activate a graph in 120 to 133 ms. With a 42nd
  node provisioned past the check, etcd refuses the creation with "too
  many operations in txn request".
- **Raising the limit is not recommended here**, so its cost on latency
  and throughput was not measured (gate section 10 asks for that
  measurement before any such recommendation).

### 4.4 The watch

The watch over the logical view (`LogicalWatcher`) opens one etcd watch on
the whole prefix. W2 recomputed the whole logical view at each revision,
O(keys) per change. W3 makes it incremental (`etcd/layout2/mirror.rs`): the
watcher keeps a mirror of the keys, applies each revision's events, and
recomputes, with the model's reader, only the graphs and nodes whose keys
or record values changed, or every one when a key they all depend on
changed (`admin/members`, `admin/layout`, `admin/keys/`). It then reports
the difference of those graphs and nodes. The cost per revision is
proportional to the keys of the graphs it touches, plus O(log keys) per
event; a change to a global key still costs O(keys), and those are
operator writes. The test `the_mirror_matches_whole_reads` replays the
recorded simulator runs of every class and checks after each revision that
the mirror equals the whole read and that the reported changes equal the
difference of whole reads. `the_watch_follows_the_catalog_through_faults`
follows the catalog on real etcd through leader moves, a leader kill and a
partition.

## 5. Faults on real etcd

`scripts/etcd-layout2-check.sh <etcd tag>` starts three etcd members with
TLS, client certificates, authentication and `--max-txn-ops 128`, and
runs the suite `etcd::layout2::tests`. All tests pass on v3.5.21 and
v3.6.5:

| Test | What it checks |
| --- | --- |
| `lifecycle_handover_and_isolation` | creation, claim, activation, handover and deletion; a node cannot write another node's namespace or `admin/` |
| `exclusion_then_adoption` | steps (a) to (c); the excluded node is refused and stops; adoption after the wait |
| `concurrent_operators_assign_one_holder` | two tool instances: one adopter |
| `concurrent_admissions_stop_at_the_limit` | no admission past the node limit |
| `forty_one_nodes_fit_the_default_limit` | the limit of 41 nodes at 128 |
| `the_probe_confirms_each_members_limit` | the probe on every member |
| `writes_survive_leader_changes_and_partitions` | moving and killing the leader, partitioning a member |
| `key_rotation_retirement_and_revocation` | rotation, retirement refused while a handover is untaken, revocation with anchors |
| `lost_answers_and_late_requests` | lost answers and late deliveries of node and tool requests |
| `requests_sent_before_a_revocation_are_refused_after_it` | permission checked at apply time |
| `an_operator_record_between_read_and_take_over_refuses_it` | the gate's mutation 4 schedule (gate section 5): an assignment between the destination's read and its take-over refuses the take-over |
| `model_traces_replay_identically` | section 2 |
| `the_write_role_check_finds_a_revoked_role_and_writes_nothing` | W3: the maintenance check reads the node count, writes nothing, and finds a role revoked before its lease |
| `admissions_race_to_the_default_limit_of_41` | W3: 45 concurrent admissions at 128, exactly 41 admitted |
| `the_watch_follows_the_catalog_through_faults` | W3: the incremental watch through leader moves, a leader kill and a partition |
| `layout2_nodes_start_route_and_stop_when_excluded` (server) | W3: the startup refusals, the routes only a designated node serves, an excluded node stopping before the operator's wait ends, and an adoption refused (`adoption_not_assigned`, nothing written) until the tool assigns it |

The natural fault runs produced no unknown outcome, so lost answers and
held requests are injected deterministically (`TestFault`).

## 6. The model is unchanged

W2 moved model code into shared modules (`anchor_writes`,
`operator_write`, `max_nodes_for`), made the store work on a partial
snapshot, added Ed25519 signing and the event recorder, and added the
split-adoption mode. A sweep of 1,000 seeds of each class, of the
key-compromise class with a lost and a partial log, and of the
interleaved Adoption class, gives reports identical byte for byte before
and after these changes: 11 of 11 reports, every count included.
