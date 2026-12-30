# Cluster operations: `knotrel-server cluster`

Experimental, new in 1.8.0. The commands, their options and their output
may change in a later release.

`knotrel-server cluster <command>` runs one operator command against the
etcd cluster that holds the
[control plane](cluster-deployment.md#control-plane-layout-2), then exits.
These commands set up a new cluster on control-plane layout 2, upgrade an
existing cluster from layout 1, provision and exclude nodes, generate,
list, retire and revoke signing keys, assign the adoption of a lost
node's graphs, and rebuild the catalog after etcd is lost. The operator runs
them, never a server.

Running `knotrel-server` without `cluster` starts the server, as before.
With `cluster`, the binary starts nothing of the server: it reads no server
setting, binds no port, starts no background task and writes no log. Two
commands, [`inventory`](#inventory---out-file----cancel) and
[`repin`](#repin-etcd-cluster-id---yes----dry-run), are the exception: they
work on the data directory of a stopped node, and read that node's settings.

- [Before you start](#before-you-start)
- [How every command behaves](#how-every-command-behaves)
- [Commands](#commands)
- [Procedures](#procedures), including
  [key rotation](#rotating-a-nodes-signing-key) and
  [an exposed key](#when-a-signing-key-is-exposed)
- [Recovery](#recovery)
- [Reference](#reference)

## Before you start

### etcd and its operator user

The commands need etcd authentication turned on
([etcd authentication](cluster-deployment.md#etcd-authentication)) and an
etcd user with the `root` role for the operator. Turning authentication on
creates the `root` user, so `root` is the default. On a new cluster, the
commands create everything else: the nodes' users, their roles and the
records of layout 2. An upgrade from layout 1 keeps the nodes' existing
etcd users and passwords and changes only their roles.

### The operator's credentials

The operator has its own credentials, separate from every node's:

- an etcd user with the `root` role (`root` unless you set
  `KNOTREL_OPERATOR_ETCD_USER`) and a file holding its password;
- a client certificate and key that etcd's CA trusts, with no common name.
  With `--client-cert-auth`, etcd would take a common name as the user.

The commands never use a node's credentials. They refuse to run when only a
node's variables are set (`KNOTREL_CLUSTER_ETCD_CERT_FILE`,
`KNOTREL_CLUSTER_ETCD_KEY_FILE`, `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`), when
an operator variable names the same file as the node variable beside it,
and when the operator's user is a provisioned node's (or the
`KNOTREL_CLUSTER_NODE_ID` in the same environment). Only the endpoints and
the CA, which are not credentials, are shared with the nodes. Keep the
operator's files on the machine you run the commands from, readable only by
you, and not on the nodes. A server started with a `KNOTREL_OPERATOR_*`
variable refuses to start, as for any unknown setting.

An environment for the examples below:

```bash
export KNOTREL_CLUSTER_ETCD_ENDPOINTS=https://etcd-1:2379,https://etcd-2:2379,https://etcd-3:2379
export KNOTREL_CLUSTER_ETCD_CA_FILE=/etc/knotrel/etcd-ca.pem
export KNOTREL_OPERATOR_ETCD_CERT_FILE=$HOME/.knotrel/operator.pem
export KNOTREL_OPERATOR_ETCD_KEY_FILE=$HOME/.knotrel/operator-key.pem
export KNOTREL_OPERATOR_ETCD_PASSWORD_FILE=$HOME/.knotrel/etcd-root-password
```

If etcd runs with a `--max-txn-ops` other than its default of 128, also set
`KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` to that value, as on the nodes. Every
command that writes first checks that each etcd member accepts transactions
of that size, with a transaction that writes nothing.

## How every command behaves

**Output.** Each command prints `name: value` lines on standard output and
nothing else. `next:` says what to do next. Errors go to standard error as
`knotrel-server cluster: <reason>`.

**Changes need `--yes`.** A command that revokes access, or rewrites or
deletes keys, runs only with `--yes`: `exclude`, `assign-adoption`,
`assign-promotion`, `retire-key`, `revoke-key`, `rebuild-catalog`, `repin` and
every `upgrade-layout` step except `status`. Without `--yes` it does nothing and
exits with status 2.

**Dry runs.** These commands, `init` and `provision` accept `--dry-run`
instead. A dry run reads the cluster, makes every check the command would
make, prints what it would do and writes nothing. Its output starts with
`dry_run: true`. When the dry run refuses, the command would refuse too.
To apply what a dry run printed, run the same command with `--yes` in place
of `--dry-run`; `init` and `provision` take no `--yes`, so run them without
`--dry-run`.

**Secrets.** Passwords and keys come only from files. No output or error
contains a password, a private key or a file's content; an error names the
file. Errors never repeat a free-form argument either, so a secret pasted in
the wrong place is not echoed. `generate-key` prints the public key only.

**Exit status.**

| Status | Meaning | What to do |
| --- | --- | --- |
| 0 | Done | Follow `next:` |
| 1 | Refused: a missing or unsafe setting, a check of the tool, or etcd's refusal | Read the reason; the cluster is as it says |
| 2 | Wrong command line: an unknown command or option, a missing argument, or `--yes` missing | Fix the command; nothing was read or written |
| 3 | Not decided: etcd could not be reached, or its answers were lost | Run the same command again |

**Every command is idempotent.** Running a command again after an
interruption, a lost answer or status 3 finishes what the earlier run
started, or finds it done. Steps that can be retried safely are retried a
few times inside the command, and the output's `attempts:` line says how
many runs it took.

## Commands

### `generate-key <path>`

Writes a new Ed25519 signing key for a node to `<path>` (PKCS #8, DER,
readable by its owner only), then prints its public key and key id. The
file must not exist: `generate-key` never replaces a key file.

```bash
knotrel-server cluster generate-key /secure/n1-signing.pk8
```

```text
private_key_file: /secure/n1-signing.pk8
public_key: 927eec22128bc0e70bac630486617409e81e982c9427031fdee332dcb0ebd170
kid: 2d0a7f60d3035a0e42a6855153ef7164
next: give the public key to `cluster provision --public-key` and the file to the node (KNOTREL_CLUSTER_SIGNING_KEY_FILE)
```

Copy the file to the node, where `KNOTREL_CLUSTER_SIGNING_KEY_FILE` names
it, and give the public key to `provision`.

### `init [--dry-run]`

Sets up layout 2 on a new cluster: the layout record, the empty node list
and the shared roles. It refuses unless etcd authentication is on and the
key prefix is empty (or already holds layout 2, which it then checks). A
cluster that holds layout-1 keys moves with
[`upgrade-layout`](#upgrading-a-cluster-from-layout-1) instead.

```bash
knotrel-server cluster init
```

```text
layout: 2
already_set_up: false
layout_id: 7310455212380129641
next: `cluster provision` each node, then start the nodes with KNOTREL_CLUSTER_ETCD_AUTH=password
```

### `provision <node> --password-file <path> [--public-key <hex>] [--dry-run]`

Adds a node: its etcd user, with the password in `<path>`, its write role
(`knotrel-node-<node>`), its place in the node list and, with
`--public-key`, its signing key. Give the node the same password in
`KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`. Layout 2 must be set up.

```bash
knotrel-server cluster provision n1 --password-file /secure/n1-etcd-password \
  --public-key 927eec22128bc0e70bac630486617409e81e982c9427031fdee332dcb0ebd170
```

```text
node: n1
attempts: 1
members: 1
limit: 41
kid: 2d0a7f60d3035a0e42a6855153ef7164
next: start node n1 with KNOTREL_CLUSTER_NODE_ID=n1, its password file and KNOTREL_CLUSTER_ETCD_AUTH=password
```

`limit` is the most nodes etcd's `--max-txn-ops` allows (41 at 128).
`provision` refuses a node past it, and adds a `warning:` line from 80 % of
it ([node limit](cluster-deployment.md#node-limit)).

A node provisioned without `--public-key` cannot start on layout 2: it
refuses to start and names the key id the operator has to register. Running
`provision` again for a provisioned node gives it its write role
back and registers a `--public-key` it does not have yet: this is how a
node gets a second key when you [rotate its key](#rotating-a-nodes-signing-key).
It refuses a `--public-key` registered before as retired or revoked: a key
never becomes active again, so generate a new one. It never changes
an existing etcd user's password: change that with `etcdctl user passwd`.

### `exclude <node> (--yes | --dry-run)`

Excludes a node whose credentials may be compromised, or that must stop
writing for good. It revokes the node's write role, then its leases, then
waits 10.1 seconds (the lease TTL of 10 seconds plus 1 % for clock drift),
after which the node has stopped writing whatever its clock did
([excluding a node](cluster-deployment.md#excluding-a-node)).

```bash
knotrel-server cluster exclude n2 --dry-run
```

```text
dry_run: true
node: n2
role_to_revoke: knotrel-node-n2
leases_to_revoke: 7587887471342297637
wait_ms: 10100
next: nothing was written; run the same command with --yes instead of --dry-run to apply it
```

```bash
knotrel-server cluster exclude n2 --yes
```

```text
node: n2
exclusion_attempts: 1
leases_revoked: 7587887471342297637
excluded: complete
next: node n2 writes nothing more; `cluster assign-adoption <graph> <node>` moves each of its graphs to a node started on its data
```

An excluded node stops serving and does not join again. To admit it again,
run `provision` for it again, then restart it.

### `assign-adoption <graph> <node> (--yes | --dry-run)`

On layout 2, only the operator can let a node adopt a lost owner's graph.
Start `<node>` on the lost owner's data directory, then run this command.
It reads the graph's owner from the catalog, excludes that owner (as
`exclude` does, including the wait), and only then writes the adoption
record naming `<node>`. Then send
`POST /v1/cluster/graphs/{graph_id}/adopt` to `<node>`
([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)).
Until the record exists, that route answers 409 `adoption_not_assigned`.

```bash
knotrel-server cluster assign-adoption g_85699ce2-4026-48e4-9f73-a0d2c035b4ea n3 --yes
```

```text
graph: g_85699ce2-4026-48e4-9f73-a0d2c035b4ea
lost_owner: n1
candidate: n3
exclusion_attempts: 1
leases_revoked: none
excluded: complete
record_epoch: 4
record_attempts: 1
next: node n3 adopts the graph (POST /v1/cluster/graphs/g_85699ce2-4026-48e4-9f73-a0d2c035b4ea/adopt on it); n1 stays excluded
```

It refuses when `<node>` already owns the graph, when either node is not
provisioned, and when the graph has no single current record.

### `assign-promotion <graph> <node> [--accept-data-loss] (--yes | --dry-run)`

New in 1.9. Lets `<node>`, which has a replica of the graph, become its owner
once the owner is lost. It writes the promotion record naming `<node>` at the
graph's epoch. Then send `POST /v1/cluster/graphs/{graph_id}/promote` to
`<node>` ([making a replica the owner](http-api.md#making-a-replica-the-owner)).
Until the record exists, that route answers 409 `promotion_not_assigned`.

```bash
knotrel-server cluster assign-promotion g_85699ce2-4026-48e4-9f73-a0d2c035b4ea n2 --yes
```

```text
graph: g_85699ce2-4026-48e4-9f73-a0d2c035b4ea
lost_leader: n1
candidate: n2
record_epoch: 4
accept_data_loss: false
record_attempts: 1
next: node n2 promotes its replica (POST /v1/cluster/graphs/g_85699ce2-4026-48e4-9f73-a0d2c035b4ea/promote on it, with expected_epoch 4); if n1 starts again before that, it keeps the graph
```

It refuses:

- while the owner holds the graph. Its lease expires about ten seconds after it
  stops. A node that may come back can take its graphs again before the
  promotion: run `exclude` for it first if it must not;
- a node without a replica of the graph, or that is not running;
- a replica that may lack acknowledged writes, unless `--accept-data-loss` is
  given.

If the promotion does not happen, run the command again for another node.

### `list-keys <node>`

Lists the signing keys registered for a node, by state. It writes nothing.
Use it to find a key id for `retire-key` or `revoke-key`.

```bash
knotrel-server cluster list-keys n1
```

```text
node: n1
provisioned: true
active: 13c7606e04999202d47e0378379f79d9
retired: 0802425bd6f43a5e0b6d8ef9ff63f1e1
revoked: none
```

- **active**: the node signs its handovers with it, and receipts signed with
  it verify.
- **retired**: receipts it signed still verify, but a destination refuses
  any new handover signed with it.
- **revoked**: receipts it signed no longer verify.

It refuses a node that is not provisioned and has no key.

### `retire-key <node> <kid> (--yes | --dry-run)`

The last step of a [key rotation](#rotating-a-nodes-signing-key): marks a
key retired once the node runs on its new key.

```bash
knotrel-server cluster retire-key n1 0802425bd6f43a5e0b6d8ef9ff63f1e1 --dry-run
```

```text
dry_run: true
node: n1
kid: 0802425bd6f43a5e0b6d8ef9ff63f1e1
state: active
other_active_keys: 13c7606e04999202d47e0378379f79d9
untaken_handovers: none
would: mark key 0802425bd6f43a5e0b6d8ef9ff63f1e1 retired: it keeps verifying the handovers it signed and signs no new one
next: nothing was written; run the same command with --yes instead of --dry-run to apply it
```

```bash
knotrel-server cluster retire-key n1 0802425bd6f43a5e0b6d8ef9ff63f1e1 --yes
```

```text
node: n1
kid: 0802425bd6f43a5e0b6d8ef9ff63f1e1
state: active
other_active_keys: 13c7606e04999202d47e0378379f79d9
untaken_handovers: none
retired: true
attempts: 1
next: node n1 signs with its other active key; keep the retired key's file until you no longer need to restart n1 on it, then delete it
```

Run again, it prints `already_retired: true` and changes nothing. It
refuses:

- an unknown node or key id;
- a revoked key;
- the only active key of a running node: register and start a new key
  first. The last key of an excluded node, or of a node no longer
  provisioned, can be retired, since that node can never start on a new
  key;
- a key that signed a handover its destination has not taken yet. The
  destination could never take it from a retired key, and in 1.8.0 no node
  signs such a handover again with its new key. Wait until the
  destination takes the graph, then run the command again. If the
  destination is lost, move the graph as for
  [a lost node](#a-lost-node-exclusion-then-adoption) with
  `assign-adoption`; once the graph has a new holder, the retirement goes
  through. The check and the write happen in one etcd transaction: a
  handover signed with the key between them makes the command check
  again.

### `revoke-key <node> <kid> [--confirm <graph>=<holder>]... (--yes | --dry-run)`

For a key that may be exposed: after it, nothing signed with the key
verifies. Follow the [exposed key](#when-a-signing-key-is-exposed)
procedure.

A graph handed over by the node is held by its new owner on the strength of
a receipt the node signed. Revoking the key would leave that owner without
proof, so for each such graph the command needs you to choose:

- **Confirm the holder** with `--confirm <graph>=<holder>` once you have
  checked that this node really holds the graph (see the procedure). The
  command writes an anchor first, a record only the operator can write, and
  the holder keeps the graph.
- **Stop the holder** with `cluster exclude <holder>` if you cannot vouch
  for it. After the revocation its graph has no owner until you move it
  with `assign-adoption`. A holder counts as stopped once its write role
  and leases are gone; `revoke-key --yes` then waits 10.1 seconds
  (`wait_ms`), the longest a stopped node can still believe it holds a
  graph, and checks again that it is still stopped before it writes.

The dry run lists every graph to decide:

```bash
knotrel-server cluster revoke-key n1 0802425bd6f43a5e0b6d8ef9ff63f1e1 --dry-run
```

```text
dry_run: true
node: n1
kid: 0802425bd6f43a5e0b6d8ef9ff63f1e1
state: retired
other_active_keys: 13c7606e04999202d47e0378379f79d9
held_under_key: g_985481bf-e02b-4be1-9d6b-59d0382f74d6=n3,g_e4fc17fb-0afd-400c-a19e-fcc4c098e701=n2
confirmed: none
stopped: none
unconfirmed: g_985481bf-e02b-4be1-9d6b-59d0382f74d6=n3,g_e4fc17fb-0afd-400c-a19e-fcc4c098e701=n2
contested: none
to_anchor: none
would: refuse: every unconfirmed holder must be confirmed or stopped first
next: nothing was written; for each unconfirmed graph, check its holder yourself and add --confirm <graph>=<holder>, or stop the holder with `cluster exclude <holder>`; then run this command again
```

| Line | Meaning |
| --- | --- |
| `held_under_key` | every graph whose owner holds it under a receipt signed with the key, as `<graph>=<holder>` |
| `confirmed` | the holders you confirmed with `--confirm` |
| `stopped` | the holders excluded (their write role and leases revoked) |
| `unconfirmed` | the holders neither confirmed nor excluded: `--yes` refuses while any remain |
| `contested` | graphs with two claimed owners where one claim uses the key (someone used the exposed key to sign a handover to itself); `contested_action` says what to do |
| `wait_ms` | present when a holder is stopped: how long `--yes` waits before writing |
| `to_anchor` | the anchors the command will write |

Here n2 was confirmed and n3 excluded:

```bash
knotrel-server cluster revoke-key n1 0802425bd6f43a5e0b6d8ef9ff63f1e1 \
  --confirm g_e4fc17fb-0afd-400c-a19e-fcc4c098e701=n2 --yes
```

```text
node: n1
kid: 0802425bd6f43a5e0b6d8ef9ff63f1e1
state: retired
other_active_keys: 13c7606e04999202d47e0378379f79d9
held_under_key: g_985481bf-e02b-4be1-9d6b-59d0382f74d6=n3,g_e4fc17fb-0afd-400c-a19e-fcc4c098e701=n2
confirmed: g_e4fc17fb-0afd-400c-a19e-fcc4c098e701=n2
stopped: g_985481bf-e02b-4be1-9d6b-59d0382f74d6=n3
unconfirmed: none
contested: none
to_anchor: g_e4fc17fb-0afd-400c-a19e-fcc4c098e701=n2
wait_ms: 10100
anchored: g_e4fc17fb-0afd-400c-a19e-fcc4c098e701
revoked: true
attempts: 1
next: receipts signed with key 0802425bd6f43a5e0b6d8ef9ff63f1e1 no longer verify; the confirmed holders keep their graphs. Move each stopped graph with `cluster assign-adoption <graph> <node>` (g_985481bf-e02b-4be1-9d6b-59d0382f74d6=n3). Delete the key's file wherever a copy exists
```

**Contested graphs.** A contested graph has no owner and nobody serves
it. Confirm its genuine holder with `--confirm <graph>=<holder>`, and
exclude the node whose record you do not recognize: it used the exposed
key. The command judges every graph as it will stand once the key is
revoked, so a forged record, which nobody confirms, no longer counts and
the confirmed holder gets its anchor. `--yes` proceeds with contested
graphs; one left unconfirmed shows its earlier record after the
revocation and needs `assign-adoption`. The same holds when the forged
record beats the genuine one: the forger is then listed as an unconfirmed
holder; exclude it and confirm the genuine holder.

Run again, it prints `already_revoked: true` and changes nothing. It
refuses:

- an unknown node or key id;
- the only active key of a running node: register and start a new key
  first. The last key of an excluded or unprovisioned node can be revoked.
  To stop a node altogether, `exclude` it, which needs no revocation;
- a `--confirm` naming a node that would not be the graph's holder under
  the key once it is revoked: the graph changed since your check, so run
  the dry run again;
- any unconfirmed holder, and a stopped holder whose write role or lease
  came back during the wait.

The command checks the confirmations again on every read, and each anchor
is written in a transaction that compares the graph's records it read, so
a holder that changes between your check and the write refuses rather
than being anchored. The revoked state is written only if no node's graph
records changed since the command's last check, so a handover taken
meanwhile is checked again.

### `upgrade-layout status`

Where the cluster stands. It writes nothing and takes no `--yes`.

```text
revision: 48211
layout: 1
operation: none
layout1_graphs: 1250
layout2_keys: 0
leased_keys: 0
backup_digest: 5c0e0f...
```

- `layout`: the layout in force (1, 2, or `unknown` with the reason).
- `operation`: an upgrade step under way or left behind (`frozen`,
  `switched`, `live`, `finalizing`, `rolling_back`, `aborting`), or `none`.
- `leased_keys`: keys still held by a node's lease. Upgrade steps that
  rewrite the cluster refuse until this is 0: stop every node and wait for
  its lease to expire (about 10 seconds).
- `backup_digest`: the digest of the layout-1 keys. Run `status` against a
  member restored from your backup to read the digest the backup gives.

### `upgrade-layout prepare|run|abort|finalize|rollback`

The steps of the [upgrade](#upgrading-a-cluster-from-layout-1), each with
`--yes` or `--dry-run`:

| Step | Arguments | What it does |
| --- | --- | --- |
| `prepare` | `--node <id>=<public key hex>` for every node | Refuses while a node runs. Records the upgrade, freezes layout 1 (revokes the nodes' layout-1 write role), checks it, and prints the manifest digest and the digest your backup must give |
| `run` | the same `--node` list, `--backup-digest <hex>` | Checks the backup digest, writes the layout-2 keys, verifies them, switches to layout 2, waits 10.1 seconds and grants the per-node roles |
| `abort` | none | Before the switch: deletes the layout-2 keys and gives layout 1 back to the nodes |
| `finalize` | `--backup-digest <hex>` of a new backup | After the upgrade: deletes the layout-1 keys and role. No rollback remains |
| `rollback` | none | After the switch and before `finalize`: writes layout 1 back from layout 2 and returns the cluster to it |

A dry run of `prepare` or `run` prints the graph count, the manifest digest,
the backup digest and how many layout-2 keys `run` would write. A dry run of
`rollback` lists the graphs the rollback would drop (`would_drop`).

Run again after it finished, a step finds itself done and exits with status
0, changing nothing: `run` prints `already_upgraded: true`, `abort`
`already_aborted: true`, `rollback` `already_rolled_back: true` and
`finalize` `already_finalized: true`. With no upgrade recorded the tool
cannot tell a finished step from one never needed: `abort` and `rollback`
on layout 1, and `finalize` on layout 2, say only that nothing is in
progress and which layout is in force. A rerun of `finalize` does not check
the backup digest, since no layout 1 remains to compare it with. Wrong use
is still refused: `finalize` on layout 1, `abort` or `rollback` after
`finalize`, and any step while another one is in progress.

### `inventory (--out <file> | --cancel)`

New in 1.9. Run on a **stopped node, with that node's settings**
(`KNOTREL_DATA_DIR`, `KNOTREL_CLUSTER_NODE_ID` and, if set,
`KNOTREL_MAX_GRAPHS`), as the first step of
[rebuilding the catalog](#etcd-is-lost-rebuilding-the-catalog). It does not
contact etcd.

It first marks the data directory, so that no server from version 1.9 on
starts on it, then verifies every graph's files and writes what the directory
holds to `<file>`. It changes no graph. The time grows with the size of the data.

```bash
knotrel-server cluster inventory --out /secure/n1.inventory
```

```text
node: n1
etcd_cluster_id: ff2731f8818d8719
copies: 12
unusable_copies: 0
inventory_digest: 8862710398d6c25f52ef7f16530cb24582ac8cf90584033dfd2ddc01f25bfe26
```

`unusable_copies` counts the copies whose files do not verify; the file says
why for each. The file is readable by its owner only, holds the graphs' names
and metadata, and ends with a checksum. An existing file is never replaced.

`--cancel` removes the mark, so that the node starts again on the etcd cluster
it belonged to. Use it only to give the rebuild up: once the node has started, its
inventory is no longer valid.

### `rebuild-catalog --nodes <a,b,...> --inventory <file>... (--disks-intact | --disk-lost <node>...) [options] (--yes | --dry-run)`

New in 1.9. Writes the catalog again on a **new, empty etcd cluster**, from the
inventories of every node. Run it with the operator's credentials, after
`init` and `provision`.

| Option | Meaning |
| --- | --- |
| `--nodes` | Every node of the old cluster, comma-separated. The command refuses if the inventory of one is missing |
| `--inventory <file>` | A node's inventory; once per node |
| `--disks-intact` | Every node still has the data directory it had when etcd was lost |
| `--disk-lost <node>` | This node's data directory was lost and replaced. Its inventory cannot show what it held before |
| `--without <node>` | Go on without this node's inventory |
| `--accept-data-loss` | Required with `--disk-lost` or `--without`: the missing data may have been the newest copy of any graph |
| `--choose <graph>=<node>` | Use that node's copy of the graph |
| `--leave-out <graph>` | Do not bring the graph back; its copies stay on disk, quarantined |
| `--choices <file>` | The same decisions from a file, one per line: `choose <graph>=<node>` or `leave-out <graph>`; lines that start with `#` are ignored |

**Which copy is used.** The command chooses by itself only when it is safe:
one active copy, claimed by its own node, is alone at the highest epoch, and
no other copy of the graph reaches a higher position. It lists every other
graph as `undecided`, with its copies, and writes nothing until you decide each
one. Prefer the copy with the higher position; if two differ in both epoch and position,
compare their content first.

For a `source_managed` graph the position is that of its last snapshot, and a
node counts it from the start again after a restart. A higher position is then only a hint. The
choice does not put data at risk: the graph is not ready until its feeder has
synchronized it with the source.

The command writes `plan_digest` and `catalog_digest`, reads the catalog back
and compares it, and only then marks the rebuild finished. No node starts on
an unfinished rebuild.

### `repin <etcd-cluster-id> (--yes | --dry-run)`

New in 1.9. Run on each **stopped node, with that node's settings**, after
`rebuild-catalog`. It moves the data directory to the new etcd cluster: the
graphs the catalog gives this node become active, and its other copies are
quarantined. It deletes no graph.

It refuses unless the node's endpoints reach the cluster you name, the rebuild
there is finished and replaces the cluster this directory belonged to, and the
directory still holds exactly what its inventory said. Like the inventory, it
verifies every file.

Besides the settings `inventory` reads, it needs the node's own
`KNOTREL_CLUSTER_ETCD_ENDPOINTS`, `_CA_FILE`, `_CERT_FILE`, `_KEY_FILE`,
`KNOTREL_CLUSTER_ETCD_AUTH=password` and `_PASSWORD_FILE`, and
`KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` if you changed it.

## Procedures

### A new cluster on layout 2

1. Turn on etcd authentication and set the operator's environment
   ([before you start](#before-you-start)).
2. Set up layout 2: `knotrel-server cluster init`.
3. For each node: `generate-key`, then `provision` with the node's password
   file and public key.
4. Start each node with `KNOTREL_CLUSTER_ETCD_AUTH=password`,
   `KNOTREL_CLUSTER_NODE_ID`, its password file and its signing key
   ([starting a node on layout 2](cluster-deployment.md#starting-a-node-on-layout-2)).

### Adding a node

```bash
knotrel-server cluster generate-key /secure/n4-signing.pk8
knotrel-server cluster provision n4 --password-file /secure/n4-etcd-password \
  --public-key <public_key printed above> --dry-run
knotrel-server cluster provision n4 --password-file /secure/n4-etcd-password \
  --public-key <public_key printed above>
```

Then start n4 as in the previous procedure.

### Upgrading a cluster from layout 1

The upgrade is offline: every node is stopped from `prepare` until `run`
has finished.

It starts from a cluster that already runs with etcd authentication on:
every node on 1.8 or later, with its own etcd user and password file
([turning authentication on in a running cluster](cluster-deployment.md#turning-authentication-on-in-a-running-cluster)).
`upgrade-layout` creates no etcd user. A cluster still on an earlier
version first moves to 1.8 with a rolling upgrade and turns authentication
on, then upgrades its layout.

1. Generate a signing key for each node (`generate-key`) and note its
   public key.
2. Stop every node. Wait until `upgrade-layout status` shows
   `leased_keys: 0`.
3. Check the plan, then prepare:

   ```bash
   NODES="--node n1=<n1 public key> --node n2=<n2 public key> --node n3=<n3 public key>"
   knotrel-server cluster upgrade-layout prepare $NODES --dry-run
   knotrel-server cluster upgrade-layout prepare $NODES --yes
   ```

   Note the printed `backup_digest`.
4. Take a backup and verify it: `etcdctl snapshot save`, restore the
   snapshot into a throwaway member with `etcdutl snapshot restore`, and
   run `upgrade-layout status` against that member with the operator's
   environment. Its `backup_digest` must equal the one `prepare` printed.
   Keep the snapshot: it is the way back if everything else fails.
5. Run the upgrade:

   ```bash
   knotrel-server cluster upgrade-layout run $NODES --backup-digest <digest> --dry-run
   knotrel-server cluster upgrade-layout run $NODES --backup-digest <digest> --yes
   ```

6. Set `KNOTREL_CLUSTER_SIGNING_KEY_FILE` on every node (each keeps
   `KNOTREL_CLUSTER_ETCD_AUTH=password` and its password file), and start
   them. Check that they serve.
7. When you no longer want to roll back: take and verify a new backup as in
   step 4, then finalize with its digest:

   ```bash
   knotrel-server cluster upgrade-layout finalize --backup-digest <digest> --dry-run
   ```

   ```text
   dry_run: true
   layout: 2
   operation: live
   layout1_keys_to_delete: 13
   would: delete the layout-1 keys and the knotrel-write role, then the upgrade record
   next: nothing was written; run the same command with --yes instead of --dry-run to apply it
   ```

   ```bash
   knotrel-server cluster upgrade-layout finalize --backup-digest <digest> --yes
   ```

   ```text
   layout: 2
   operation: none
   already_finalized: false
   next: the layout-1 keys and role are deleted; no rollback remains
   ```

   Run again, for example after a lost answer, it prints
   `already_finalized: true` and changes nothing.

### Rotating a node's signing key

A node's signing key does not expire. Rotate it on a schedule you choose,
or when a key file may have been copied (then also follow
[when a signing key is exposed](#when-a-signing-key-is-exposed)).

1. Generate a new key on a new path, and register it for the node. The
   node's etcd user and password do not change:

   ```bash
   knotrel-server cluster generate-key /secure/n1-signing-2.pk8
   knotrel-server cluster provision n1 --password-file /secure/n1-etcd-password \
     --public-key <public_key printed above>
   knotrel-server cluster list-keys n1
   ```

   `list-keys` now shows both keys as active.
2. Restart the node with `KNOTREL_CLUSTER_SIGNING_KEY_FILE` naming the new
   file. A node reads its key file only at startup; until it restarts it
   signs with the old key.
3. Retire the old key:

   ```bash
   knotrel-server cluster retire-key n1 <old kid> --dry-run
   knotrel-server cluster retire-key n1 <old kid> --yes
   ```

   If it refuses because of untaken handovers, wait until those moves
   complete and run it again.

Retire the old key only after step 2. The tool cannot tell which key a
running node uses: a node still running on a retired key signs handovers
that no destination accepts, and in 1.8.0 nothing signs them again, so
those moves cannot complete. Restart the node on its new key; each such
graph then needs `assign-adoption` as for a lost node.

Graphs handed over under the old key stay with their owners: a retired key
still verifies what it signed. Keep the old file until you are sure you
will not start the node on it again, then delete it.

### When a signing key is exposed

If the node itself may be compromised, [exclude it](#a-lost-node-exclusion-then-adoption)
instead: excluding a node needs no revocation of its key.

If only the key file was exposed (a copy left on a backup, a leaked
volume) and the node is sound:

1. Give the node a new key and restart it, as in steps 1 and 2 of
   [rotating a node's signing key](#rotating-a-nodes-signing-key). The old
   key need not be retired first.
2. List what depends on the old key:

   ```bash
   knotrel-server cluster revoke-key n1 <old kid> --dry-run
   ```

3. For each graph under `unconfirmed`, check its holder. Someone holding
   the key can sign a handover the node never made, so confirm a holder
   only when you know the graph moved to it: the move was one you or your
   automation started, and `GET /v1/graphs/{graph_id}/stats` on that node
   answers 200. Confirm it with `--confirm <graph>=<holder>`. If you cannot
   vouch for a holder, run `cluster exclude <holder> --yes`. For each graph
   under `contested`, confirm the genuine holder and exclude the other
   node.
4. Revoke, with every confirmation. The example confirms one graph;
   repeat `--confirm <graph>=<holder>` once for each graph you confirmed:

   ```bash
   knotrel-server cluster revoke-key n1 <old kid> --confirm <graph>=<holder> --dry-run
   knotrel-server cluster revoke-key n1 <old kid> --confirm <graph>=<holder> --yes
   ```

5. For each graph under `stopped`, start a node on the excluded holder's
   data and run `assign-adoption` as for
   [a lost node](#a-lost-node-exclusion-then-adoption).
6. Delete every copy of the old key file.

No node keeps a log of the receipts it signed, so the tool cannot tell a
genuine handover from one forged with the key: that is why each holder
needs your confirmation.

## Recovery

### A command ended with status 3, or was interrupted

Run the same command again with the same arguments. Every command
continues from where the cluster stands. When etcd stays unreachable, fix
that first: the command changes nothing it cannot finish later.

### An interrupted upgrade

Run `upgrade-layout status`:

- `operation: frozen` and `layout: 1`: `prepare` has run, or `run` was
  interrupted before the switch. Run `upgrade-layout run` again with the
  same nodes and backup digest, or `upgrade-layout abort --yes` to go back.
- `operation: switched` and `layout: 2`: `run` was interrupted after the
  switch. Run `upgrade-layout run` again to finish it, or `rollback`.
- `operation: aborting`, `rolling_back` or `finalizing`: run the same step
  again (`abort`, `rollback` or `finalize`) until `operation: none`.
- `operation: live` and `layout: 2`: the upgrade is done. Start the nodes.
- `operation: none` and `layout: 2`: no step is under way. The upgrade was
  finalized (or the cluster was set up on layout 2). Running `finalize`
  again prints `already_finalized: true`.
- `operation: none` and `layout: 1`: no step is under way. Either no
  upgrade started, or an `abort` or `rollback` finished. Running either
  again prints `already_aborted: true` or `already_rolled_back: true`.
  Start the nodes with their layout-1 settings.

### Aborting an upgrade

Before the switch (`layout: 1`), with every node stopped:

```bash
knotrel-server cluster upgrade-layout abort --dry-run
knotrel-server cluster upgrade-layout abort --yes
```

The nodes get their layout-1 write role back and start as before.

### Rolling back to layout 1

After the switch and before `finalize`, with every node stopped
(`leased_keys: 0`):

```bash
knotrel-server cluster upgrade-layout rollback --dry-run
knotrel-server cluster upgrade-layout rollback --yes
```

The rollback writes layout 1 back from layout 2, including graphs created
on layout 2. It refuses while a claim, a migration, a move, a drain or a
registration is still recorded, or while a graph has two current owners:
let the nodes finish their moves and drains first, stop them, and run it
again. Graphs listed in `would_drop` (and then `dropped`) have no catalog
entry that layout 1 can hold, for example a creation that never completed.
Start the nodes with their layout-1 settings afterwards.

After `finalize` no rollback remains. The backup from step 4 of the upgrade
still holds layout 1, as `prepare` left it: frozen, so `upgrade-layout abort`
must follow the restore. Restoring it is disaster recovery, not a rollback. It
takes the catalog and the ownership of every graph back to that moment, so the
nodes quarantine the copies of graphs created or moved since. Read
[what restoring etcd does](cluster-deployment.md#etcd) first. Finalize only
when you are sure you will stay on layout 2.

### A failed provision

- Status 3: run the same `provision` again.
- `layout 2 allows at most N nodes`: raise `--max-txn-ops` on every etcd
  member, then `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` on every node and in the
  operator's environment, then provision again
  ([node limit](cluster-deployment.md#node-limit)).
- `layout 2 is not set up`: run `init`, or finish the upgrade first.
- The node does not start because its password is wrong: `provision` keeps
  an existing user's password; set the right one with `etcdctl user passwd`.

### A lost node: exclusion, then adoption

When a node is lost (its machine is gone or its credentials may be
compromised) and its data directory is available:

1. Start a provisioned node on the lost node's data directory.
2. Check the plan for each of the lost node's graphs, then assign it:

   ```bash
   knotrel-server cluster assign-adoption <graph_id> <new node> --dry-run
   knotrel-server cluster assign-adoption <graph_id> <new node> --yes
   ```

   The first assignment excludes the lost node and waits; later ones find
   it excluded and only wait again.
3. Send `POST /v1/cluster/graphs/{graph_id}/adopt` to the new node for each
   graph. The response names the new owner.

To exclude a node without moving its graphs yet, run `exclude` alone.

A graph with a replica on another node does not need the lost node's disk
([replicated graphs](cluster-deployment.md#the-owner-of-a-replicated-graph-is-lost)).

### etcd is lost: rebuilding the catalog

New in 1.9. When a majority of etcd's members lost their data, the nodes' own
data directories are the only record of the cluster's graphs. This procedure
writes the catalog again on a new etcd, on control-plane layout 2, without
losing any write the nodes acknowledged, as long as their disks survive. Until
it ends, created graphs are not served.

**An etcd restored from a snapshot is a lost etcd.** It remembers old owners: a
node started on it could serve an old copy of a graph that has moved since.
Do not start nodes on it. Follow this procedure on a new, empty etcd.

1. **Stop every node** and keep them stopped. Take a copy of each data
   directory if you can.
2. On each node, with its settings, write its inventory:

   ```bash
   knotrel-server cluster inventory --out /secure/n1.inventory
   ```

   Do not start a server older than 1.9 on a data directory after this: it
   does not know the mark, and what it writes would make the rebuild refuse.
3. Start a **new etcd cluster** with authentication on
   ([etcd and its operator user](#etcd-and-its-operator-user)), then run
   `init`, and `provision` for every node, with the operator's settings
   pointing at it.
4. Bring the inventories together and look at the plan:

   ```bash
   knotrel-server cluster rebuild-catalog --nodes n1,n2,n3 \
     --inventory n1.inventory --inventory n2.inventory --inventory n3.inventory \
     --disks-intact --dry-run
   ```

   Read the list of graphs. Decide each `undecided` graph with `--choose` or
   `--leave-out`, and leave out graphs that you know were deleted. Then run the
   same command with `--yes` in place of `--dry-run`.
5. Read the new cluster's ID (`etcdctl endpoint status -w json` prints it in
   decimal as `cluster_id`; convert it with `printf '%x\n' <cluster_id>`). Point
   each node's `KNOTREL_CLUSTER_ETCD_*` settings at the new etcd and run on it:

   ```bash
   knotrel-server cluster repin <etcd-cluster-id> --yes
   ```

6. Start the nodes. Each claims its graphs and serves them. Feeders of
   `source_managed` graphs connect again and synchronize them.
7. Check the graphs, then list the copies that lost with
   `GET /v1/cluster/copies` on each node. To look at what one of them holds,
   make a new graph from it with
   `POST /v1/cluster/copies/{graph_id}/release`
   ([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)).
   Delete the copies you no longer need.

An interrupted command is completed by running it again.

**What a rebuild cannot bring back:**

- writes held only by a disk that was lost. Restore those graphs from a backup;
- graphs without files: `standalone` ones, and `source_managed` ones without
  persistence. Create them again;
- the memory of deletions: a graph deleted while a node that held a copy was
  away can come back. The plan lists every graph; use `--leave-out`;
- idempotency keys of graph creations: a creation retried after the rebuild can
  create a second graph;
- moves and drains in progress: request them again.

**If a node cannot give its inventory** (its disk is lost, or you no longer
trust the node), pass `--without <node> --accept-data-loss`, and never start it on its
old data again: give it a new data directory. If its disk was replaced and the
node already runs on a new one, take the inventory of the new directory and pass
`--disk-lost <node> --accept-data-loss`. An inventory cannot show that by itself, which is
why the command asks. An inventory is believed as it is: leave out a node that may have been
compromised.

## Reference

| Variable | Meaning | Default |
| --- | --- | --- |
| `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | etcd client URLs, comma-separated (as on the nodes) | required |
| `KNOTREL_CLUSTER_ETCD_CA_FILE` | CA of etcd's server certificates (as on the nodes) | required |
| `KNOTREL_OPERATOR_ETCD_CERT_FILE` | the operator's client certificate, no common name | required |
| `KNOTREL_OPERATOR_ETCD_KEY_FILE` | its key | required |
| `KNOTREL_OPERATOR_ETCD_USER` | the operator's etcd user, with the `root` role | `root` |
| `KNOTREL_OPERATOR_ETCD_PASSWORD_FILE` | the file holding its password (one final line break is ignored) | required |
| `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` | etcd's `--max-txn-ops`, at least 8 | `128` |

The server never reads the `KNOTREL_OPERATOR_*` variables.
`knotrel-server cluster help` prints the commands, options, variables and
exit statuses.
