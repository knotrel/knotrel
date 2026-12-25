# Cluster operations: `knotrel-server cluster`

Experimental, new in 1.8.0. The commands, their options and their output
may change in a later release.

`knotrel-server cluster <command>` runs one operator command against the
etcd cluster that holds the
[control plane](cluster-deployment.md#control-plane-layout-2), then exits.
These commands set up a new cluster on control-plane layout 2, upgrade an
existing cluster from layout 1, provision and exclude nodes, generate
signing keys, and assign the adoption of a lost node's graphs. Server nodes
never run these commands.

Running `knotrel-server` without `cluster` starts the server, as before.
With `cluster`, the binary starts nothing of the server: it reads no server
setting, binds no port, starts no background task and writes no log.

- [Before you start](#before-you-start)
- [How every command behaves](#how-every-command-behaves)
- [Commands](#commands)
- [Procedures](#procedures)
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
deletes keys, runs only with `--yes`: `exclude`, `assign-adoption` and every
`upgrade-layout` step except `status`. Without `--yes` it does nothing and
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
back and registers a `--public-key` it does not have yet. It never changes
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
   knotrel-server cluster upgrade-layout finalize --backup-digest <digest> --yes
   ```

   ```text
   dry_run: true
   layout: 2
   operation: live
   layout1_keys_to_delete: 13
   would: delete the layout-1 keys and the knotrel-write role, then the upgrade record
   next: nothing was written; run the same command with --yes instead of --dry-run to apply it

   layout: 2
   operation: none
   already_finalized: false
   next: the layout-1 keys and role are deleted; no rollback remains
   ```

   Run again, for example after a lost answer, it prints
   `already_finalized: true` and changes nothing.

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
Start the nodes with their layout-1 settings afterwards. After `finalize`
no rollback remains; restore the backup taken before `prepare` instead.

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
