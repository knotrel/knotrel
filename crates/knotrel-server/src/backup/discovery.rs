//! Discovering a tenant's backups on every node of a cluster (experimental,
//! new in 1.8, #406).
//!
//! A backup directory is a node's own, unless the operator shares one
//! between nodes (ADR 0054), and a move does not take a graph's backups
//! along. `GET /v1/backups?scope=cluster` on any node lists the
//! tenant's backups wherever they are, each with the nodes that hold it:
//!
//! 1. The client route authorizes first, as in node scope: `graph-admin` on
//!    the tenant (the principal's, or `?tenant=` with `tenant-admin`). A
//!    refused request reads no directory and contacts no node.
//! 2. The node lists its own backup directory, and asks every other
//!    registered node for the same tenant (and graph, if named) on
//!    [`INTERNAL_ROUTE`] of its internal listener, all at once, each
//!    request bounded by [`PEER_TIMEOUT`].
//! 3. Each answer is checked again: an entry of another tenant or another
//!    graph is dropped and the node marked `failed`. The entries are merged
//!    newest first, the same set on several nodes once, and cut at `limit`.
//!
//! The answer names every node asked and its status. A node that did not
//! answer, or answered something unusable, makes the listing `partial`: its
//! backups may be missing. A node whose lease has expired is no longer
//! registered, so it is not asked and not named; the API contract says so.
//!
//! The internal route answers backup metadata only (the manifest fields of
//! the client resource), never a backup file. It carries no transfer token:
//! a listing has no move to bind one to ([ADR 0046] decision 2).
//!
//! # Only with internal mutual TLS
//!
//! [ADR 0046] allows cluster-scope discovery only with internal mutual TLS
//! (ADR 0034). With `KNOTREL_CLUSTER_INTERNAL_TLS=off`, both the client
//! route in cluster scope and [`INTERNAL_ROUTE`] answer 409
//! `cluster_discovery_disabled`, after authorization on the client route
//! and before anything is read on either; node scope is unchanged. Tests
//! also run the logic over plain HTTP, through
//! `ClusterSettings::with_backup_discovery_for_test`.
//!
//! With `mutual`, ADR 0046 decision 3 holds:
//!
//! - one shared internal client ([`InternalClient`]) asks every node, with
//!   the TLS configuration migration uses, and never over plain HTTP;
//! - the asking node checks that each listener's certificate identifies the
//!   node it asks;
//! - each request names the asking node in [`NODE_HEADER`], and the
//!   listener checks that the client certificate identifies that node
//!   (ADR 0033 decision 3) before it reads the query or the directory; a
//!   missing header or another certificate answers 403 `listing_refused`,
//!   counted and written as an `internal_peer_refused` audit event, and a
//!   connection without a valid certificate fails its handshake.
//!
//! Cost: one manifest read per backup set on every node, `O(sets)` per node
//! as in node scope, and one request per registered node.
//!
//! [ADR 0046]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0046-backup-discovery-over-the-internal-listener.md

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use axum::Extension;
use axum::Router;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use knotrel_cluster::ClusterNodeId;
use knotrel_runtime::TenantId;
use knotrel_storage::backup::FoundBackup;
use serde::{Deserialize, Serialize};

use super::{BackupResource, Backups, Share, newest, no_store};
use crate::api::{ErrorCode, error_response};
use crate::cluster::ClusterNode;
use crate::cluster::telemetry::TlsSide;
use crate::graphs::invalid;
use crate::internal::identity;
use crate::internal::{InternalClient, InternalTls, PeerChain, Refusal};
use crate::service::Service;

/// The internal listener's route that lists this node's backups of one
/// tenant.
pub(crate) const INTERNAL_ROUTE: &str = "/internal/v1/backups";

/// The header naming the node that asks [`INTERNAL_ROUTE`], whose client
/// certificate must identify it with internal mutual TLS.
pub(crate) const NODE_HEADER: &str = "x-knotrel-node";

/// How long the request to one node may take, connection included.
pub(crate) const PEER_TIMEOUT: Duration = Duration::from_secs(5);

/// The largest answer read from a node: [`super::MAX_LIMIT`] entries of
/// well under 4 KiB each.
const MAX_PEER_BODY: usize = 4 << 20;

/// The query of [`INTERNAL_ROUTE`]. A missing `tenant` is the local
/// default tenant (a backup whose manifest records no tenant).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InternalQuery {
    tenant: Option<String>,
    graph_id: Option<String>,
    limit: Option<String>,
}

/// One backup in a node's answer: the client resource, the completion time
/// in milliseconds (a decimal string), the merge's sort key, and the SHA-256
/// digest of the manifest in hexadecimal, which tells the same set on two
/// nodes from two sets with one name. A 1.8 node sends no digest.
#[derive(Serialize, Deserialize)]
struct PeerBackup {
    #[serde(flatten)]
    backup: BackupResource,
    completed_at_ms: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    manifest_sha256: Option<String>,
}

/// A node's answer on [`INTERNAL_ROUTE`]: its newest backups that match,
/// and whether more matched.
#[derive(Serialize, Deserialize)]
struct PeerListing {
    backups: Vec<PeerBackup>,
    truncated: bool,
}

/// The state of [`INTERNAL_ROUTE`].
#[derive(Clone)]
struct Listing {
    /// The backup directory.
    share: Option<Share>,
    /// Internal mutual TLS and this node, which reads the registrations:
    /// every request's client certificate must identify the node named in
    /// [`NODE_HEADER`]. `None` with `off` (tests only).
    identity: Option<(Arc<InternalTls>, ClusterNode)>,
}

/// The routes this module adds to the internal listener, for a node whose
/// backup directory is `share` and whose internal mutual TLS, if any, is
/// `tls`. Unless `enabled` (ADR 0046: internal mutual TLS is active),
/// [`INTERNAL_ROUTE`] refuses every request before reading its query or the
/// directory.
pub(crate) fn internal_routes(
    share: Option<Share>,
    enabled: bool,
    tls: Option<Arc<InternalTls>>,
    cluster: Option<ClusterNode>,
) -> Router {
    if !enabled {
        return Router::new().route(INTERNAL_ROUTE, get(internal_disabled));
    }
    Router::new()
        .route(INTERNAL_ROUTE, get(internal_list))
        .with_state(Listing {
            share,
            identity: tls.zip(cluster),
        })
}

/// Checks, with internal mutual TLS, that the client certificate (`peer`)
/// identifies the node named in [`NODE_HEADER`] (ADR 0046 decision 3,
/// ADR 0033 decision 3). A refusal is 403 `listing_refused`, counted and
/// written as an `internal_peer_refused` audit event; registrations that
/// cannot be read are 503 `listing_failed`. One read of the registrations
/// and one name check per registered node.
async fn identified(
    listing: &Listing,
    headers: &HeaderMap,
    peer: Option<&PeerChain>,
) -> Result<(), Response> {
    let Some((tls, cluster)) = &listing.identity else {
        return Ok(());
    };
    let refuse = |reason: &str| {
        tracing::warn!(reason, "refused a backup listing request");
        crate::cluster::audit::Event::new(
            crate::cluster::audit::Kind::InternalPeerRefused,
            cluster,
        )
        .refused(reason);
        internal_refusal(StatusCode::FORBIDDEN, "listing_refused", reason)
    };
    let named = headers
        .get(NODE_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| ClusterNodeId::new(value).ok());
    let Some(node) = named else {
        tls.telemetry()
            .internal_tls_refusal(TlsSide::Listener, Refusal::NotRegistered);
        return Err(refuse(&format!(
            "the request names no valid asking node in {NODE_HEADER}"
        )));
    };
    let registrations = cluster
        .plane()
        .nodes_with_creation()
        .await
        .map_err(|error| {
            tracing::warn!(%error, "cannot read the node registrations to check a listing request");
            internal_refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                "listing_failed",
                "the node registrations cannot be read",
            )
        })?;
    let registered = identity::registered(registrations);
    let chain = peer.map_or(&[][..], |peer| &peer.0[..]);
    match identity::verify_client(&tls.current(), chain, &node, &registered) {
        Ok(()) => Ok(()),
        Err(reason) => {
            tls.telemetry()
                .internal_tls_refusal(TlsSide::Listener, reason);
            Err(refuse(&format!(
                "the client certificate does not identify node {node}: {reason}"
            )))
        }
    }
}

/// [`INTERNAL_ROUTE`] while discovery is disabled: 409
/// `cluster_discovery_disabled`.
async fn internal_disabled() -> Response {
    internal_refusal(
        StatusCode::CONFLICT,
        "cluster_discovery_disabled",
        DISABLED_MESSAGE,
    )
}

/// Why cluster-scope discovery is refused.
const DISABLED_MESSAGE: &str =
    "cluster-scope backup discovery requires internal mutual TLS, which is not active on this node";

/// A refusal of [`INTERNAL_ROUTE`], in the internal listener's error
/// object: `{"error": {"code": "...", "message": "..."}}`.
fn internal_refusal(status: StatusCode, code: &str, message: &str) -> Response {
    let body = serde_json::json!({"error": {"code": code, "message": message}});
    (status, axum::Json(body)).into_response()
}

/// `GET /internal/v1/backups?tenant=&graph_id=&limit=`: this node's
/// complete backups of the tenant, newest first.
async fn internal_list(
    State(listing): State<Listing>,
    headers: HeaderMap,
    peer: Option<Extension<PeerChain>>,
    query: Result<Query<InternalQuery>, QueryRejection>,
) -> Response {
    if let Err(refused) = identified(&listing, &headers, peer.as_deref()).await {
        return refused;
    }
    let bad = |message: &str| {
        internal_refusal(StatusCode::BAD_REQUEST, "invalid_backup_listing", message)
    };
    let Ok(Query(query)) = query else {
        return bad("the query parameters are tenant, graph_id and limit, each at most once");
    };
    let tenant = match query.tenant {
        None => TenantId::local_default(),
        Some(name) => match TenantId::new(name) {
            Ok(tenant) => tenant,
            Err(_) => return bad("invalid tenant"),
        },
    };
    let Some(limit) = super::parse_limit(query.limit.as_deref()) else {
        return bad("invalid limit");
    };
    let Some(share) = listing.share else {
        return internal_refusal(
            StatusCode::CONFLICT,
            "backups_disabled",
            "KNOTREL_BACKUP_DIR is not set",
        );
    };
    let graph = query.graph_id;
    let listed = share
        .read(move |storage| newest(storage, &tenant, graph.as_deref(), limit))
        .await;
    match listed {
        Ok((found, truncated)) => axum::Json(PeerListing {
            backups: found
                .iter()
                .map(|found| PeerBackup {
                    backup: BackupResource::new(&found.manifest),
                    completed_at_ms: found.manifest.completed_at_ms.to_string(),
                    manifest_sha256: Some(digest(found)),
                })
                .collect(),
            truncated,
        })
        .into_response(),
        Err(error) => {
            tracing::error!(%error, "cannot list the backup directory");
            internal_refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                "listing_failed",
                "cannot list the backup directory",
            )
        }
    }
}

/// The digest of a found set's manifest, in hexadecimal.
fn digest(found: &FoundBackup) -> String {
    found
        .digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// What a node's part of a cluster listing came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeStatus {
    /// Its backups are in the listing.
    Listed,
    /// It has no backup directory, so no backups.
    BackupsDisabled,
    /// No answer: refused connection, timeout or an address that cannot be
    /// used. Its backups may be missing.
    Unreachable,
    /// An answer that is not a listing, or a listing with entries outside
    /// the request. Its backups may be missing.
    Failed,
}

impl NodeStatus {
    fn label(self) -> &'static str {
        match self {
            Self::Listed => "listed",
            Self::BackupsDisabled => "backups_disabled",
            Self::Unreachable => "unreachable",
            Self::Failed => "failed",
        }
    }

    /// Whether the node's backups may be missing from the listing.
    fn incomplete(self) -> bool {
        matches!(self, Self::Unreachable | Self::Failed)
    }
}

/// One node in a cluster listing.
#[derive(Serialize)]
struct NodeAnswer {
    node: String,
    status: &'static str,
}

/// The `GET /v1/backups?scope=cluster` answer.
#[derive(Serialize)]
struct ClusterBackupList {
    backups: Vec<BackupResource>,
    truncated: bool,
    partial: bool,
    nodes: Vec<NodeAnswer>,
}

/// One backup of a node's part.
struct Entry {
    /// The sort key.
    completed_at_ms: u64,
    /// The digest of the manifest, unless the node is of 1.8.
    digest: Option<String>,
    backup: BackupResource,
}

/// One node's part: its status, its entries and whether it had more.
struct Part {
    status: NodeStatus,
    entries: Vec<Entry>,
    truncated: bool,
}

impl Part {
    fn without(status: NodeStatus) -> Self {
        Self {
            status,
            entries: Vec::new(),
            truncated: false,
        }
    }
}

/// `GET /v1/backups?scope=cluster`, once the principal is authorized on
/// `tenant`: the tenant's backups on every registered node, merged.
pub(crate) async fn cluster_list(
    service: &Service,
    backups: &Backups,
    tenant: TenantId,
    graph: Option<String>,
    limit: usize,
) -> Result<Response, Response> {
    let Some(cluster) = service.cluster() else {
        return Err(invalid("scope=cluster needs cluster mode"));
    };
    if !backups.discovery {
        return Err(error_response(
            StatusCode::CONFLICT,
            ErrorCode::ClusterDiscoveryDisabled,
            DISABLED_MESSAGE.into(),
        ));
    }
    let registrations = cluster.plane().nodes().await.map_err(|error| {
        tracing::warn!(%error, "cannot read the node registrations to list backups");
        error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::ClusterUnavailable,
            "the cluster catalog cannot be read".into(),
        )
    })?;
    let me = cluster.node_id().as_str().to_owned();
    // The other nodes are asked first, so the answer takes as long as the
    // slowest of them or the local listing, not their sum. Dropping the
    // set (the client went away) aborts the requests.
    let mut asks = tokio::task::JoinSet::new();
    for registration in registrations {
        let id = registration.value.node;
        let node = id.as_str().to_owned();
        if node == me {
            continue;
        }
        let path = internal_path(&tenant, graph.as_deref(), limit);
        let url = registration.value.internal_url;
        let client = cluster.internal_client().clone();
        let asking = me.clone();
        asks.spawn(async move {
            let part = remote_part(&client, &asking, &id, &url, &path).await;
            (node, part)
        });
    }
    let mut parts = BTreeMap::new();
    parts.insert(
        me.clone(),
        local_part(backups, &tenant, graph.clone(), limit, PEER_TIMEOUT).await,
    );
    while let Some(joined) = asks.join_next().await {
        let (node, part) =
            joined.unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()));
        parts.insert(node, part);
    }
    Ok(no_store(axum::Json(merge(
        &me,
        parts,
        &tenant,
        graph.as_deref(),
        limit,
    ))))
}

/// This node's part, from its own backup directory. A directory that
/// cannot be listed is logged and marks this node `failed`, and one that
/// does not answer within `wait` `unreachable`, like another node.
async fn local_part(
    backups: &Backups,
    tenant: &TenantId,
    graph: Option<String>,
    limit: usize,
    wait: Duration,
) -> Part {
    let Ok(share) = backups.share() else {
        return Part::without(NodeStatus::BackupsDisabled);
    };
    let tenant = tenant.clone();
    let listing = share.read(move |storage| newest(storage, &tenant, graph.as_deref(), limit));
    let (found, truncated) = match tokio::time::timeout(wait, listing).await {
        Ok(Ok(listed)) => listed,
        Ok(Err(error)) => {
            tracing::error!(%error, "cannot list the backup directory");
            return Part::without(NodeStatus::Failed);
        }
        Err(_) => {
            tracing::error!("the backup directory was not listed in time");
            return Part::without(NodeStatus::Unreachable);
        }
    };
    Part {
        status: NodeStatus::Listed,
        entries: found
            .iter()
            .map(|found| Entry {
                completed_at_ms: found.manifest.completed_at_ms,
                digest: Some(digest(found)),
                backup: BackupResource::new(&found.manifest),
            })
            .collect(),
        truncated,
    }
}

/// The path and query of [`INTERNAL_ROUTE`] for this listing.
fn internal_path(tenant: &TenantId, graph: Option<&str>, limit: usize) -> String {
    let mut path = format!("{INTERNAL_ROUTE}?limit={limit}");
    if let Some(name) = tenant.name() {
        path.push_str("&tenant=");
        encode_into(&mut path, name);
    }
    if let Some(graph) = graph {
        path.push_str("&graph_id=");
        encode_into(&mut path, graph);
    }
    path
}

/// Appends `text` to `out`, percent-encoding every byte but the unreserved
/// characters of RFC 3986.
fn encode_into(out: &mut String, text: &str) {
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
}

/// Node `id`'s part, asked by node `asking` through `client` at its
/// internal URL `url`. Every failure is logged with the node and becomes a
/// status: the listing goes on.
async fn remote_part(
    client: &InternalClient,
    asking: &str,
    id: &ClusterNodeId,
    url: &str,
    path: &str,
) -> Part {
    let node = id.as_str();
    let peer = match client.peer(id, url) {
        Ok(peer) => peer,
        Err(error) => {
            tracing::warn!(node, %error, "cannot list backups on the node");
            return Part::without(NodeStatus::Unreachable);
        }
    };
    let headers = [(NODE_HEADER, asking)];
    let fetch = client.send(&peer, "GET", path, &headers, MAX_PEER_BODY);
    let answer = tokio::time::timeout(PEER_TIMEOUT, fetch).await;
    let (status, body) = match answer {
        Ok(Ok(answer)) => answer,
        Ok(Err(error)) => {
            tracing::warn!(node, %error, "cannot list backups on the node");
            return Part::without(NodeStatus::Unreachable);
        }
        Err(_) => {
            tracing::warn!(
                node,
                timeout_ms = PEER_TIMEOUT.as_millis(),
                "no backup listing from the node in time"
            );
            return Part::without(NodeStatus::Unreachable);
        }
    };
    if status == StatusCode::CONFLICT && error_code(&body) == "backups_disabled" {
        return Part::without(NodeStatus::BackupsDisabled);
    }
    if !status.is_success() {
        tracing::warn!(node, %status, code = error_code(&body), "the node refused to list its backups");
        return Part::without(NodeStatus::Failed);
    }
    let Ok(listing) = serde_json::from_slice::<PeerListing>(&body) else {
        tracing::warn!(node, "the node's backup listing is invalid");
        return Part::without(NodeStatus::Failed);
    };
    let mut entries = Vec::with_capacity(listing.backups.len());
    for entry in listing.backups {
        let Ok(completed) = entry.completed_at_ms.parse() else {
            tracing::warn!(node, "the node's backup listing is invalid");
            return Part::without(NodeStatus::Failed);
        };
        entries.push(Entry {
            completed_at_ms: completed,
            digest: entry.manifest_sha256,
            backup: entry.backup,
        });
    }
    Part {
        status: NodeStatus::Listed,
        entries,
        truncated: listing.truncated,
    }
}

/// The `code` of an internal error object, or `""`.
fn error_code(body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|value| value["error"]["code"].as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// Merges the nodes' parts for node `me`: every backup of `tenant` (and
/// `graph`) once, newest first, cut at `limit`.
///
/// Sets with the same manifest digest are one backup, held by several nodes:
/// they share a backup directory, or the set was copied. `nodes` names them
/// all and `node` one, `me` if it is among them. Two different sets with one
/// name on two nodes stay two entries.
///
/// An entry outside the request (a node that answered for another tenant
/// or graph) is dropped and its node marked [`NodeStatus::Failed`], so a
/// faulty node can neither leak another tenant's backups nor pass
/// unnoticed. `O(n log n)` for `n` entries, at most `limit` per node.
fn merge(
    me: &str,
    parts: BTreeMap<String, Part>,
    tenant: &TenantId,
    graph: Option<&str>,
    limit: usize,
) -> ClusterBackupList {
    let mut entries: Vec<Entry> = Vec::new();
    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut nodes = Vec::with_capacity(parts.len());
    let mut truncated = false;
    let mut partial = false;
    for (node, part) in parts {
        let mut status = part.status;
        let mut kept = Vec::with_capacity(part.entries.len());
        for mut entry in part.entries {
            let backup = &mut entry.backup;
            let theirs = backup.tenant.as_deref() != tenant.name();
            let other_graph = graph.is_some_and(|graph| backup.graph_id != graph);
            if theirs || other_graph {
                tracing::warn!(%node, "a node listed a backup outside the request; dropped");
                status = NodeStatus::Failed;
                break;
            }
            backup.node = Some(node.clone());
            backup.nodes = Some(vec![node.clone()]);
            kept.push(entry);
        }
        // Nothing is kept of a node whose answer was partly wrong.
        if status == NodeStatus::Listed {
            for entry in kept {
                let known = entry.digest.as_ref().and_then(|digest| seen.get(digest));
                if let Some(first) = known.map(|&index| &mut entries[index].backup) {
                    if node == me {
                        first.node = Some(node.clone());
                    }
                    first.nodes.get_or_insert_default().push(node.clone());
                    continue;
                }
                if let Some(digest) = &entry.digest {
                    seen.insert(digest.clone(), entries.len());
                }
                entries.push(entry);
            }
            truncated |= part.truncated;
        }
        partial |= status.incomplete();
        nodes.push(NodeAnswer {
            node,
            status: status.label(),
        });
    }
    entries.sort_by(|a, b| {
        let key = |entry: &Entry| entry.completed_at_ms;
        (key(b), &b.backup.backup_id, &b.backup.node).cmp(&(
            key(a),
            &a.backup.backup_id,
            &a.backup.node,
        ))
    });
    truncated |= entries.len() > limit;
    entries.truncate(limit);
    ClusterBackupList {
        backups: entries.into_iter().map(|entry| entry.backup).collect(),
        truncated,
        partial,
        nodes,
    }
}

#[cfg(test)]
mod tests;
