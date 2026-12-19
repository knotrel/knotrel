//! The startup check of etcd's `--max-txn-ops` (gate decision on the
//! transaction size limit, design document section 10).
//!
//! Layout 2's largest transactions grow with the node count (3n + 4
//! compares for a creation on etcd), so a cluster must know the limit of
//! every etcd member: the setting `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` (etcd's
//! default, 128, when unset) says what the operator configured, and this
//! probe confirms it on each member before the node serves. etcd checks the
//! limit in each member's own request handling, from that member's flag,
//! so every endpoint is probed separately.
//!
//! The probe is read-only: one transaction of L compares on a key that
//! does not exist and no operation must succeed (it writes nothing and
//! leaves the revision unchanged), and one of L + 1 compares is expected to
//! be refused with "too many operations in txn request". Two requests per
//! member.

use serde_json::{Value as Json, json};

use crate::auth::EtcdAuth;
use crate::error::ControlPlaneError;
use crate::plane::ControlPlaneResult;

use super::super::transport::Failure;
use super::super::{EtcdConfig, EtcdControlPlane, base64_encode};
use super::codec;

/// The name of the (never written) key the probe compares.
const PROBE_NAME: &str = "admin/max-txn-ops-probe";

/// What [`probe_max_txn_ops`](crate::probe_max_txn_ops) found on one etcd
/// member: it accepts transactions of the configured size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberLimit {
    /// The member's client URL, as `KNOTREL_CLUSTER_ETCD_ENDPOINTS` lists it.
    pub endpoint: String,
    /// Whether the member refused L + 1 compares: its limit is exactly L.
    /// `false` means it accepts more than the setting says (safe: the
    /// setting under-states it).
    pub exact: bool,
}

/// The parsed setting: etcd's default when unset.
pub(crate) fn max_txn_ops_setting(value: Option<&str>) -> ControlPlaneResult<usize> {
    match value.map(str::trim) {
        None | Some("") => Ok(crate::layout2::kv::DEFAULT_MAX_TXN_OPS),
        Some(text) => text
            .parse::<usize>()
            .ok()
            .filter(|limit| *limit >= 8)
            .ok_or_else(|| {
                ControlPlaneError::Invalid(format!(
                    "KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS must be an integer of at least 8, not {text:?}"
                ))
            }),
    }
}

/// One compare-only transaction of `count` compares.
fn probe_txn(prefix: &str, count: usize) -> Json {
    let key = base64_encode(codec::etcd_key(prefix, PROBE_NAME).as_bytes());
    let compare: Vec<Json> = (0..count)
        .map(|_| json!({"key": key, "target": "MOD", "result": "EQUAL", "mod_revision": "0"}))
        .collect();
    json!({ "compare": compare })
}

fn too_many(failure: &Failure) -> bool {
    matches!(failure, Failure::Status { message, .. } if message.contains("too many operations"))
}

/// Probes one connected member.
pub(crate) async fn probe_member(
    etcd: &EtcdControlPlane,
    endpoint: &str,
    limit: usize,
) -> ControlPlaneResult<MemberLimit> {
    let prefix = etcd.layout.prefix().to_owned();
    match etcd.call("/v3/kv/txn", &probe_txn(&prefix, limit)).await {
        Ok(_) => {}
        Err(failure) if too_many(&failure) => {
            return Err(ControlPlaneError::Invalid(format!(
                "etcd member {endpoint} refuses transactions of {limit} operations: its \
                 --max-txn-ops is below KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS={limit}"
            )));
        }
        Err(failure) => return Err(failure.for_read()),
    }
    let exact = match etcd
        .call("/v3/kv/txn", &probe_txn(&prefix, limit + 1))
        .await
    {
        Ok(_) => false,
        Err(failure) if too_many(&failure) => true,
        Err(failure) => return Err(failure.for_read()),
    };
    Ok(MemberLimit {
        endpoint: endpoint.to_owned(),
        exact,
    })
}

/// Probes every endpoint of `config`, each on a connection of its own.
pub(crate) async fn probe_members(
    config: &EtcdConfig,
    auth: &EtcdAuth,
    limit: usize,
) -> ControlPlaneResult<Vec<MemberLimit>> {
    let mut found = Vec::with_capacity(config.endpoints.len());
    for endpoint in &config.endpoints {
        let mut one = config.clone();
        one.endpoints = vec![endpoint.clone()];
        let etcd = EtcdControlPlane::connect_with_auth(one, auth.clone())?;
        found.push(probe_member(&etcd, endpoint, limit).await?);
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_setting_defaults_to_etcds_default() {
        assert_eq!(max_txn_ops_setting(None).unwrap(), 128);
        assert_eq!(max_txn_ops_setting(Some(" ")).unwrap(), 128);
        assert_eq!(max_txn_ops_setting(Some("1024")).unwrap(), 1024);
        assert!(max_txn_ops_setting(Some("7")).is_err());
        assert!(max_txn_ops_setting(Some("many")).is_err());
    }
}
