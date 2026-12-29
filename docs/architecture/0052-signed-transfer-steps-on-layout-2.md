# ADR 0052: signed transfer steps on layout 2

Status: Accepted on 2026-12-25 for
[#409](https://github.com/knotrel/knotrel/issues/409) (1.8.0),
[#472](https://github.com/knotrel/knotrel/pull/472). Proposed on 2026-12-24. The
maintainer approved the direction the same day, through the release
coordinator. The question was "Approvi il testo della ADR 0051, la firma
del nodo per gli spostamenti e l'aggiunta della nuova prova con le 8
finestre al piano della 1.8.0?" ("Do you approve the text of ADR 0051, the
node signature for moves and the addition of the new test with the 8
windows to the 1.8.0 plan?"), and the answer, verbatim, was "approvo" ("I
approve"). The maintainer accepted the final text on 2026-12-25, through the
release coordinator. The question was "Approvi il testo della ADR 0052 sulla
firma del nodo, compresi i due limiti descritti, e l'unione della PR 472
quando i controlli sono verdi?" ("Do you approve the text of ADR 0052 on the
node signature, including the two limits described, and the merge of PR 472
when the checks are green?"), and the answer, verbatim, was "confermo,
procedi" ("I confirm, go ahead"). The two limits are those the decision
states under Replays and What remains: with `off`, a node with stolen credentials can still read a moving graph and
suspend its writes for a bounded time; and a source restarted between an abort
whose outcome the destination did not learn and the failure of the request.

It changes how [ADR 0033](0033-node-identity-and-certificate-binding.md)
decision 7 describes the transfer token on layout 2; ADR 0033's text is
not changed, it gets a status pointer to this one.

Related: [ADR 0029](0029-migration-transport-trust-boundary.md) (the
internal listener's trust conditions),
[ADR 0034](0034-internal-listener-mutual-tls.md) (internal mutual TLS),
[ADR 0037](0037-per-node-write-isolation.md) decision 3 (on layout 2 the
source writes its migration record),
[ADR 0045](0045-signed-handover-receipts.md) decision 3 (node signing
keys), threat T8.22 of the [threat model](../threat-model.md).

## Context

On layout 2 only a move's source writes its migration record (ADR 0037
decision 3). The destination still drives the move: it asks the source,
over the source's internal listener, to write each step (`begin`,
`commit`, `abort`, `clear`; the routes are in
[openapi-internal.yaml](../openapi-internal.yaml)). The destination
chooses the transfer token and sends it with `begin`.

With `KNOTREL_CLUSTER_INTERNAL_TLS=off` the caller's identity is only
claimed. While a move request is pending, anyone who reaches the source's
internal listener can open the move as the named destination with a token
of its choice. It can then read the graph, suspend its writes up to the
cutover bound, or commit it to the named destination, which never copied
it. The infrastructure's trust conditions (ADR 0029) exclude an outside
party, but not a node with stolen etcd credentials: condition 2
authenticates "a cluster node", not which one. Layout 2 is meant to stop
exactly that node from changing graphs it does not hold.

On layout 1 the destination wrote these steps to etcd itself, so a token
never granted a commit. ADR 0033 decision 7 still describes that: the
token is under the destination's prefix and "grants no write and no
ownership". On layout 2 with `off` neither holds.

## Decision

1. **The destination signs each step.** On layout 2 the destination signs
   every `begin`, `commit`, `abort` and `clear` request with its node
   signing key, the key it already holds for handover receipts
   (`KNOTREL_CLUSTER_SIGNING_KEY_FILE`, ADR 0045 decision 3). The request
   carries the key's identifier and the signature, in headers the
   [internal API](../openapi-internal.yaml) names. A destination that
   cannot sign a step does not send it.
2. **What is signed.** A canonical encoding, as for receipts (integers as
   unsigned 64-bit big-endian, text as a 32-bit big-endian length and its
   UTF-8 bytes), of:
   - the domain `knotrel/v1/transfer-step`, different from the receipts'
     `knotrel/v1/handover-receipt`, so neither can be taken for the
     other;
   - the step (`begin`, `commit`, `abort` or `clear`);
   - the layout identifier of `admin/layout`, so a signature from another
     cluster never verifies;
   - the graph, the epoch, the source and the destination;
   - the SHA-256 of the transfer token;
   - for `begin`, the revision of the pending move request it answers,
     which stays the same while the request is pending (a new request,
     even of the same move, has a new one); for the other steps, the
     record revision they expect;
   - the key identifier.
3. **What the source accepts.** Before it reads the graph or writes
   anything for the step, the source reads, from etcd at its current
   revision (never from a cache), the destination's key record
   `admin/keys/<destination>/<kid>` and the layout record, and for `begin`
   the pending move request it recorded naming that destination. So a key
   retired or revoked is refused from the next step on. It accepts the
   step only if:
   - the key record names the destination and is **active** (a retired or
     revoked key is refused);
   - the key identifier is that of the public key the record holds;
   - the signature verifies over the statement the source builds itself
     from the request, its own node identifier, its own layout identifier
     and, for `begin`, the request it read.

   A missing, malformed or wrong signature, another node's key, another
   step's or another move's signature, a retired or revoked key: refused,
   nothing written (403 `transfer_refused`). A source that cannot read the
   key or layout record refuses too (503 `transfer_unavailable`); it never
   skips the check.
4. **In both TLS modes.** The check applies with `mutual` too. There the
   certificate already identifies the destination; the signature adds a
   second, independent proof bound to the step and the token, and keeps
   one code path for both modes.
5. **Layout 1 is unchanged.** Its nodes refuse these routes, as before.
   No etcd key, value, role or model rule changes: the signing keys and
   their records exist already.

**Replays.** A captured, signed request can be sent again. What it does:
- `commit`, `abort`, `clear`: the signature names the token and the
  expected revision. Repeated, it answers the outcome of the same move;
  against any other move it is refused, because the token differs.
- `begin` while its move is open: it answers the open record, as a repeat
  after a lost answer does today.
- `begin` for a later request of the same move (an abort keeps the epoch,
  and the operator may request the same move again): refused, because
  the signature names the earlier request.
- `begin` after its move ended, for the same request: the source records,
  in memory, the request revision and token digest of each `begin` before
  its write, under the same lock as the check, and refuses a repeat whose
  move is no longer open (409 `migration_aborted`), even while the request
  is still pending because the destination did not learn the abort's
  outcome. A `begin` whose connection closed during the write counts as
  written; only a write that definitely wrote nothing is forgotten. A
  repeat while the first write is in flight answers an unknown outcome.
  Once the destination failed or removed the request, a repeat is refused
  anyway.
- The one gap: a source restarted between that abort and the
  destination's failure of the request has forgotten the `begin`, and a
  replay then reopens the move with the old token. The destination's own
  next `begin` is refused, and it cannot abort that record (the token
  differs); the record ends when the token holder's cutover runs out (the
  source aborts once the bound passes) or when the source restarts again
  (a restarted source aborts every copying move). Only a party that
  captured the request can do this, which with `off` means reading the
  internal traffic (condition 3 excludes it) and with `mutual` is
  impossible.

**What remains.** The `cutover` route and the transfer routes (checkpoint,
log, snapshot) still rely on the token alone with `off`, as on layout 1.
After `begin` the token is in the source's migration record, which every
node can read. A node holding it can still pull the graph's data, and can
suspend the graph's writes for up to the cutover bound each time it
triggers a cutover, as on layout 1; it can no longer commit, abort or
open a move.

## Alternatives considered

- **A digest of the token in the destination's reply record**
  (`n/<d>/replies/<g>`). It closes `begin`, but changes a layout-2 value
  and a rule (so the model gate runs again), and leaves `commit` and
  `abort` open to any node that has read the token. Rejected.
- **Refuse planned moves and drains on layout 2 with `off`.** It is the
  smallest change, but takes moves and drains away from every layout-2
  cluster without internal mutual TLS. Rejected.
- **Accept the risk and document it.** It contradicts what layout 2
  promises against a node with stolen credentials. Rejected.

## Consequences

- A destination signs four requests per move with a key it already has,
  and the source reads two etcd keys per step.
- A destination whose configured key is not active cannot move graphs:
  its steps are refused and the move request fails with the reason. A node
  already refuses to start on layout 2 unless its key is active; a key
  retired or revoked while the node runs takes effect at its next step.
- After a key rotation (ADR 0045), the node must run with its new active
  key before it can move graphs again.
- The four step routes gain two request headers; the
  [HTTP API](../http-api.md) and T8.22 describe them and what remains.
- `knotrel-cluster` gains experimental public items: `TransferStep`,
  `TransferStepStatement`, `TransferStepSignature`, and two provided
  `ControlPlane` methods that refuse on layout 1 and in memory
  ([stability](../stability.md)).
