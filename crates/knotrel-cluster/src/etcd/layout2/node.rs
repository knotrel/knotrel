//! The public node side of layout 2 on etcd (#409 W3): what a server needs
//! to run as a node of a layout-2 cluster.
//!
//! - [`EtcdControlPlane::layout_version`] reads the layout record, so one
//!   binary serves both layouts: version 1 (or no record) is the layout of
//!   [`EtcdControlPlane`], version 2 is [`EtcdLayout2`];
//! - [`NodeSigningKey`] is the node's Ed25519 handover-receipt key
//!   ([ADR 0045] decision 3);
//! - [`probe_max_txn_ops`] confirms etcd's `--max-txn-ops` on every member
//!   and [`max_nodes_for_max_txn_ops`] gives the node limit it implies
//!   (gate document section 10);
//! - [`EtcdLayout2::admission`] checks that this node is provisioned within
//!   the limit with an active key, and [`EtcdLayout2::check_write_role`]
//!   detects an exclusion without writing (gate section 9.1, step b);
//! - [`EXCLUSION_WAIT`] is the wait of step c.
//!
//! All of it is experimental, like cluster mode.
//!
//! [ADR 0045]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md

use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Value as Json, json};

use crate::auth::EtcdAuth;
use crate::error::ControlPlaneError;
use crate::ids::ClusterNodeId;
use crate::layout2::ops;
use crate::layout2::values::{KeyState, LAYOUT_KEY, Signer, Value, signing_key_key};
use crate::plane::{BoxFuture, ControlPlaneResult};

use super::super::transport::Failure;
use super::super::{EtcdConfig, EtcdControlPlane, base64_decode, base64_encode, kvs};
use super::probe::{self, MemberLimit};
use super::{EtcdLayout2, Store, codec, is_permission_denied};

/// etcd's default `--max-txn-ops`, the default of
/// `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS`.
pub const DEFAULT_MAX_TXN_OPS: usize = crate::layout2::kv::DEFAULT_MAX_TXN_OPS;

/// The lease time-to-live the exclusion wait assumes: the node lease of a
/// Knotrel server, 10 seconds.
pub const EXCLUSION_LEASE_TTL: Duration = Duration::from_secs(10);

/// The clock-rate drift ρ the exclusion wait tolerates, in parts per
/// million: 1 %, as the #409 model gate checked it.
pub const EXCLUSION_DRIFT_PPM: u32 = 10_000;

/// How long after both revocations of an exclusion are known applied the
/// operator tool waits before it counts the exclusion complete (gate
/// section 9.1, step c): TTL × (1 + ρ) = 10,100 ms. The excluded node's last
/// local deadline was set at most one TTL of its own clock ahead, which a
/// clock running at least at rate 1 − ρ reaches within this wait. Only then
/// may an adoption, a promotion or a key revocation that depends on the
/// exclusion go ahead.
pub const EXCLUSION_WAIT: Duration = Duration::from_millis(
    EXCLUSION_LEASE_TTL.as_millis() as u64 * (1_000_000 + EXCLUSION_DRIFT_PPM as u64) / 1_000_000,
);

/// The largest node count a layout-2 cluster supports with etcd's
/// `--max-txn-ops` at `max_txn_ops`: creating a graph is one transaction of
/// 3n + 4 compares for n nodes on etcd (gate document section 10, plus the
/// node-list compare), so 41 nodes at the default of 128.
///
/// ```
/// assert_eq!(knotrel_cluster::max_nodes_for_max_txn_ops(128), 41);
/// assert_eq!(knotrel_cluster::max_nodes_for_max_txn_ops(1024), 340);
/// ```
pub fn max_nodes_for_max_txn_ops(max_txn_ops: usize) -> usize {
    ops::max_nodes_on_etcd(max_txn_ops)
}

/// Parses a value of `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS`: [`DEFAULT_MAX_TXN_OPS`]
/// when unset or empty.
///
/// # Errors
///
/// [`ControlPlaneError::Invalid`] unless the value is an integer of at
/// least 8.
///
/// ```
/// use knotrel_cluster::parse_max_txn_ops;
///
/// assert_eq!(parse_max_txn_ops(None).unwrap(), 128);
/// assert_eq!(parse_max_txn_ops(Some("1024")).unwrap(), 1024);
/// assert!(parse_max_txn_ops(Some("4")).is_err());
/// ```
pub fn parse_max_txn_ops(value: Option<&str>) -> ControlPlaneResult<usize> {
    probe::max_txn_ops_setting(value)
}

/// Confirms on every endpoint of `config`, each on a connection of its
/// own and authenticated with `auth`, that the etcd member accepts
/// transactions of `max_txn_ops` operations: a read-only transaction of
/// that many compares on a key that does not exist, which writes nothing.
/// Each member checks requests against its own `--max-txn-ops`, so a member
/// configured differently from the others is found.
///
/// # Errors
///
/// [`ControlPlaneError::Invalid`] naming the member when its limit is below
/// `max_txn_ops`; the transport's error when a member cannot be reached.
pub async fn probe_max_txn_ops(
    config: &EtcdConfig,
    auth: &EtcdAuth,
    max_txn_ops: usize,
) -> ControlPlaneResult<Vec<MemberLimit>> {
    probe::probe_members(config, auth, max_txn_ops).await
}

/// The state of a node's registered signing key ([ADR 0045] decision 3).
///
/// [ADR 0045]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SigningKeyState {
    /// The key signs new receipts and verifies.
    Active,
    /// The key verifies the receipts it signed, and signs no new one.
    Retired,
    /// Receipts the key signed no longer verify.
    Revoked,
}

/// A node's Ed25519 handover-receipt key ([ADR 0045] decision 3): the node
/// signs a receipt with it when it hands a graph over. The private key
/// stays in this value; [`Debug`](std::fmt::Debug) shows only the node and
/// the key identifier.
///
/// [ADR 0045]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeSigningKey {
    signer: Signer,
}

impl NodeSigningKey {
    /// The key of `node` from a PKCS #8 document holding an Ed25519 private
    /// key, in DER or PEM (`-----BEGIN PRIVATE KEY-----`), version 1 (as
    /// `openssl genpkey -algorithm ed25519` writes it) or 2.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] when the document holds no Ed25519
    /// private key.
    ///
    /// ```
    /// use knotrel_cluster::{ClusterNodeId, NodeSigningKey};
    ///
    /// let document = NodeSigningKey::generate_pkcs8()?;
    /// let key = NodeSigningKey::from_pkcs8(ClusterNodeId::new("n1")?, &document)?;
    /// assert_eq!(key.kid().len(), 32);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_pkcs8(node: ClusterNodeId, document: &[u8]) -> ControlPlaneResult<Self> {
        let der = pem_body(document).unwrap_or_else(|| document.to_vec());
        let signer = Signer::ed25519_from_pkcs8(&node, &der)
            .map_err(|reason| ControlPlaneError::Invalid(format!("signing key: {reason}")))?;
        Ok(Self { signer })
    }

    /// [`Self::from_pkcs8`] on the contents of the file at `path`.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] when the file cannot be read or holds
    /// no Ed25519 private key.
    pub fn load(node: ClusterNodeId, path: &Path) -> ControlPlaneResult<Self> {
        let document = std::fs::read(path).map_err(|error| {
            ControlPlaneError::Invalid(format!(
                "signing key {} cannot be read: {error}",
                path.display()
            ))
        })?;
        Self::from_pkcs8(node, &document)
    }

    /// A new Ed25519 private key from the operating system's random
    /// source, as a PKCS #8 v2 DER document.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] when the random source fails.
    pub fn generate_pkcs8() -> ControlPlaneResult<Vec<u8>> {
        ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
            .map(|document| document.as_ref().to_vec())
            .map_err(|_| ControlPlaneError::Unavailable("no random source".to_owned()))
    }

    /// The node the key belongs to.
    pub fn node(&self) -> &ClusterNodeId {
        &self.signer.node
    }

    /// The key identifier: the first 16 bytes of the SHA-256 of the public
    /// key, in lowercase hexadecimal, as the operator registers it at
    /// `admin/keys/<node>/<kid>`.
    pub fn kid(&self) -> &str {
        &self.signer.kid.0
    }

    /// The 32-byte Ed25519 public key.
    pub fn public_key(&self) -> Vec<u8> {
        self.signer
            .public_key()
            .expect("a node signing key is an Ed25519 key")
    }
}

/// The DER body of a PEM private key, if `document` is one.
fn pem_body(document: &[u8]) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(document).ok()?;
    let body = text
        .split("-----BEGIN PRIVATE KEY-----")
        .nth(1)?
        .split("-----END PRIVATE KEY-----")
        .next()?;
    let compact: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    base64_decode(&compact)
}

/// What a node of layout 2 finds about its own admission (gate document
/// section 10, ADR 0045 decision 3): read by [`EtcdLayout2::admission`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout2Admission {
    /// Whether the node list `admin/members` lists this node.
    pub provisioned: bool,
    /// The provisioned node count.
    pub members: usize,
    /// The largest node count etcd's `--max-txn-ops` allows
    /// ([`max_nodes_for_max_txn_ops`]).
    pub limit: usize,
    /// The state of this node's signing key as the operator registered it,
    /// `None` when it is not registered.
    pub key: Option<SigningKeyState>,
    /// The layout identifier of the layout record, 0 without one.
    pub layout_id: u64,
}

impl Layout2Admission {
    /// Whether the node count reached 80 % of the limit, from which every
    /// node warns.
    pub fn near_limit(&self) -> bool {
        self.members * 5 >= self.limit * 4
    }
}

/// The outcome of [`EtcdLayout2::check_write_role`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteRoleCheck {
    /// Whether etcd refused this node's write role: the node is excluded
    /// and must stop serving.
    pub excluded: bool,
    /// The provisioned node count read in the same request, when etcd
    /// answered it.
    pub members: Option<usize>,
}

impl EtcdControlPlane {
    /// The control-plane layout version of the etcd data under the prefix:
    /// the version of the layout record `admin/layout`, or 1 without one
    /// (layout 1 has no record). A server runs [`EtcdControlPlane`] on
    /// layout 1 and [`EtcdLayout2`] on layout 2, and refuses any other
    /// version ([ADR 0037] decision 9).
    ///
    /// # Errors
    ///
    /// The transport's error when etcd cannot be read, and
    /// [`ControlPlaneError::Invalid`] for a layout record that does not
    /// decode.
    ///
    /// [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md
    pub fn layout_version(&self) -> BoxFuture<'_, ControlPlaneResult<u64>> {
        Box::pin(async move {
            let key = codec::etcd_key(self.layout.prefix(), LAYOUT_KEY);
            let answer = self
                .call(
                    "/v3/kv/range",
                    &json!({"key": base64_encode(key.as_bytes())}),
                )
                .await
                .map_err(Failure::for_read)?;
            let Some(kv) = kvs(&answer)?.into_iter().next() else {
                return Ok(1);
            };
            match codec::decode(LAYOUT_KEY, &kv.value).0 {
                Value::Layout { version, .. } => Ok(version),
                _ => Err(ControlPlaneError::Invalid(format!(
                    "the layout record {key} does not decode"
                ))),
            }
        })
    }
}

impl EtcdLayout2 {
    /// A node's client of layout 2: `etcd` authenticates as the node's
    /// etcd user, `key` is the node's signing key and `max_txn_ops` the
    /// confirmed `--max-txn-ops` ([`probe_max_txn_ops`]). The node is the
    /// key's node.
    pub fn connect(etcd: EtcdControlPlane, key: NodeSigningKey, max_txn_ops: usize) -> Self {
        let node = key.signer.node.clone();
        Self::new(Store { etcd, max_txn_ops }, node, Some(key.signer))
    }

    /// The node this client writes as.
    pub fn node_id(&self) -> &ClusterNodeId {
        &self.node
    }

    /// etcd's `--max-txn-ops` this client was connected with.
    pub fn max_txn_ops(&self) -> usize {
        self.store.max_txn_ops
    }

    /// Whether this node detected its exclusion: etcd refused one of its
    /// writes for lack of permission (gate section 9.1, step b). From then
    /// on the client refuses every write, lease grant and keep-alive
    /// locally; it stays excluded for the life of the client.
    pub fn is_excluded(&self) -> bool {
        self.excluded()
    }

    /// Reads, at one revision, whether this node is provisioned, the node
    /// count against the limit, and the state of its signing key.
    ///
    /// # Errors
    ///
    /// The transport's error.
    pub fn admission(&self) -> BoxFuture<'_, ControlPlaneResult<Layout2Admission>> {
        Box::pin(async move {
            let snap = self.store.base().await?;
            let key = self.signer.as_ref().and_then(|signer| {
                match snap
                    .entries
                    .get(&signing_key_key(&self.node, &signer.kid))
                    .map(|entry| &entry.value)
                {
                    Some(Value::Key(KeyState::Active)) => Some(SigningKeyState::Active),
                    Some(Value::Key(KeyState::Retired)) => Some(SigningKeyState::Retired),
                    Some(Value::Key(KeyState::Revoked)) => Some(SigningKeyState::Revoked),
                    _ => None,
                }
            });
            Ok(Layout2Admission {
                provisioned: snap.members.contains(&self.node),
                members: snap.members.len(),
                limit: max_nodes_for_max_txn_ops(self.store.max_txn_ops),
                key,
                layout_id: snap.layout_id,
            })
        })
    }

    /// Checks, without writing, that etcd still grants this node its write
    /// role, and reads the node count in the same request. It sends one
    /// transaction whose compare never holds (a modification revision below
    /// 0), with a put under the node's own prefix in its success branch and
    /// a read of `admin/members` in its failure branch. etcd checks the
    /// permissions of both branches before it evaluates the compare, so a
    /// revoked write role refuses the request with "permission denied",
    /// while a granted one runs the read and writes nothing.
    ///
    /// A refusal marks the client excluded ([`Self::is_excluded`]), as a
    /// refused write does. This is how a node that is not writing learns of
    /// its exclusion at its next maintenance step, as the model's node does
    /// at its next step (gate section 9.1, step b).
    ///
    /// # Errors
    ///
    /// The transport's error when etcd does not answer; the client's state
    /// is unchanged then.
    pub fn check_write_role(&self) -> BoxFuture<'_, ControlPlaneResult<WriteRoleCheck>> {
        Box::pin(async move {
            if self.excluded() {
                return Ok(WriteRoleCheck {
                    excluded: true,
                    members: None,
                });
            }
            let probe = base64_encode(
                self.store
                    .etcd_key(&format!("n/{}/role-probe", self.node))
                    .as_bytes(),
            );
            let members = base64_encode(self.store.etcd_key(codec::MEMBERS_NAME).as_bytes());
            let request = json!({
                "compare": [{"key": probe, "target": "MOD", "result": "LESS", "mod_revision": "0"}],
                "success": [{"request_put": {"key": probe, "value": ""}}],
                "failure": [{"request_range": {"key": members}}],
            });
            match self.store.etcd.call("/v3/kv/txn", &request).await {
                Ok(answer) => {
                    if answer.get("succeeded").and_then(Json::as_bool) == Some(true) {
                        return Err(ControlPlaneError::Invalid(
                            "the write-role probe's compare held: it wrote its key".to_owned(),
                        ));
                    }
                    let range = answer
                        .get("responses")
                        .and_then(Json::as_array)
                        .and_then(|responses| responses.first())
                        .and_then(|response| response.get("response_range"))
                        .unwrap_or(&Json::Null);
                    let members = match kvs(range)?.into_iter().next() {
                        Some(kv) => {
                            let key = self.store.etcd_key(codec::MEMBERS_NAME);
                            Some(codec::decode_members(&key, &kv.value)?.len())
                        }
                        None => Some(0),
                    };
                    Ok(WriteRoleCheck {
                        excluded: false,
                        members,
                    })
                }
                Err(failure) if is_permission_denied(&failure) => {
                    self.excluded.store(true, Ordering::SeqCst);
                    Ok(WriteRoleCheck {
                        excluded: true,
                        members: None,
                    })
                }
                Err(failure) => Err(failure.for_read()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_exclusion_wait_is_one_ttl_plus_the_drift_margin() {
        assert_eq!(EXCLUSION_WAIT, Duration::from_millis(10_100));
        assert_eq!(max_nodes_for_max_txn_ops(DEFAULT_MAX_TXN_OPS), 41);
    }

    #[test]
    fn signing_keys_load_from_der_and_pem() {
        let der = NodeSigningKey::generate_pkcs8().unwrap();
        let node = ClusterNodeId::new("n1").unwrap();
        let key = NodeSigningKey::from_pkcs8(node.clone(), &der).unwrap();
        let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
        let encoded = base64_encode(&der);
        for line in encoded.as_bytes().chunks(64) {
            pem.push_str(std::str::from_utf8(line).unwrap());
            pem.push('\n');
        }
        pem.push_str("-----END PRIVATE KEY-----\n");
        let again = NodeSigningKey::from_pkcs8(node.clone(), pem.as_bytes()).unwrap();
        assert_eq!(key.kid(), again.kid());
        assert_eq!(key.public_key().len(), 32);
        assert_eq!(key.node(), &node);
        assert!(NodeSigningKey::from_pkcs8(node, b"not a key").is_err());
        let shown = format!("{key:?}");
        assert!(shown.contains("n1") && !shown.contains(&encoded));
    }

    #[test]
    fn eighty_percent_of_the_limit_warns() {
        let admission = |members| Layout2Admission {
            provisioned: true,
            members,
            limit: 41,
            key: Some(SigningKeyState::Active),
            layout_id: 1,
        };
        assert!(!admission(32).near_limit());
        assert!(admission(33).near_limit());
    }
}
