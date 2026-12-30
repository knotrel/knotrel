//! The operator tool's side of layout 2, for other crates' tests
//! (feature `test-support`, unsupported in production): the server's
//! layout-2 tests provision nodes, exclude them and assign adoptions with
//! it, against a real etcd. It runs the operator code of
//! `etcd::layout2::operator`, the code the etcd suite of #409 W2 checks.

use std::path::Path;
use std::time::Instant;

use serde_json::json;

use crate::auth::EtcdAuth;
use crate::error::ControlPlaneError;
use crate::ids::{ClusterNodeId, Epoch, GraphId};
use crate::plane::ControlPlaneResult;

use super::super::transport::Failure;
use super::super::{EtcdConfig, EtcdControlPlane, base64_encode, prefix_end};
use super::Store;
use super::exclusion::{EXCLUSION_DRIFT_PPM, EXCLUSION_LEASE_TTL};
use super::operator::Operator;

/// The outcome of [`Layout2Operator::provision`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProvisionedNode {
    /// The provisioned node count, this node included.
    pub members: usize,
    /// The largest node count etcd's `--max-txn-ops` allows.
    pub limit: usize,
    /// Whether the count reached 80 % of the limit.
    pub warn: bool,
}

/// The layout-2 operator tool, connected as etcd's root user (tests only).
#[derive(Debug)]
pub struct Layout2Operator {
    operator: Operator,
}

impl Layout2Operator {
    /// The tool on `root`, a connection authenticated as etcd's root user,
    /// with etcd's `--max-txn-ops` at `max_txn_ops`.
    pub fn connect(root: EtcdControlPlane, max_txn_ops: usize) -> Self {
        Self {
            operator: Operator::new(Store {
                etcd: root,
                max_txn_ops,
            }),
        }
    }

    /// Resets the etcd of `config` for a test and returns the tool on it:
    /// authentication off, every user, role and lease deleted, every key
    /// under the prefix deleted; then root alone, with the password held in
    /// `root_password_file`, authentication on, and layout 2 set up with
    /// `layout_id`. Destroys everything in that etcd: tests only.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] naming the call that failed.
    pub async fn reset(
        config: EtcdConfig,
        root_password_file: &Path,
        max_txn_ops: usize,
        layout_id: u64,
    ) -> ControlPlaneResult<Self> {
        let failed = |what: &str, failure: Failure| {
            ControlPlaneError::Unavailable(format!("test reset: {what}: {failure:?}"))
        };
        let password = std::fs::read_to_string(root_password_file)
            .map_err(|error| ControlPlaneError::Invalid(error.to_string()))?
            .trim_end_matches(['\n', '\r'])
            .to_owned();
        let prefix = config.prefix.clone();
        let anonymous = EtcdControlPlane::connect(config.clone())?;
        let root = || {
            EtcdControlPlane::connect_with_auth(
                config.clone(),
                EtcdAuth::password("root", root_password_file),
            )
        };
        // Authentication off first: as root when it is on; when it is off
        // already, root's sign-in is refused and this changes nothing.
        let _ = root()?.call("/v3/auth/disable", &json!({})).await;
        let names = |answer: &serde_json::Value, field: &str| -> Vec<serde_json::Value> {
            answer[field].as_array().cloned().unwrap_or_default()
        };
        let users = anonymous
            .call("/v3/auth/user/list", &json!({}))
            .await
            .map_err(|f| failed("user list", f))?;
        for user in names(&users, "users") {
            anonymous
                .call("/v3/auth/user/delete", &json!({"name": user}))
                .await
                .map_err(|f| failed("user delete", f))?;
        }
        let roles = anonymous
            .call("/v3/auth/role/list", &json!({}))
            .await
            .map_err(|f| failed("role list", f))?;
        for role in names(&roles, "roles") {
            anonymous
                .call("/v3/auth/role/delete", &json!({"role": role}))
                .await
                .map_err(|f| failed("role delete", f))?;
        }
        let leases = anonymous
            .call("/v3/lease/leases", &json!({}))
            .await
            .map_err(|f| failed("lease list", f))?;
        for lease in names(&leases, "leases") {
            let _ = anonymous
                .call("/v3/lease/revoke", &json!({"ID": lease["ID"]}))
                .await;
        }
        anonymous
            .call(
                "/v3/kv/deleterange",
                &json!({
                    "key": base64_encode(prefix.as_bytes()),
                    "range_end": base64_encode(&prefix_end(&prefix)),
                }),
            )
            .await
            .map_err(|f| failed("delete range", f))?;
        for (path, body) in [
            (
                "/v3/auth/user/add",
                json!({"name": "root", "password": password}),
            ),
            ("/v3/auth/role/add", json!({"name": "root"})),
            (
                "/v3/auth/user/grant",
                json!({"user": "root", "role": "root"}),
            ),
            ("/v3/auth/enable", json!({})),
        ] {
            anonymous
                .call(path, &body)
                .await
                .map_err(|f| failed(path, f))?;
        }
        let tool = Self::connect(root()?, max_txn_ops);
        tool.set_up(layout_id).await?;
        Ok(tool)
    }

    /// Writes the layout record (version 2, `layout_id`), an empty node
    /// list and the shared read role, unless present.
    ///
    /// # Errors
    ///
    /// etcd's error.
    pub async fn set_up(&self, layout_id: u64) -> ControlPlaneResult<()> {
        self.operator.set_up(layout_id).await
    }

    /// Provisions `node`: its place in `admin/members` (refused past the
    /// node limit), its etcd user with `password`, its write role, and its
    /// signing key's public part as `active` when given.
    ///
    /// # Errors
    ///
    /// [`crate::ControlPlaneError::Invalid`] past the node limit; etcd's
    /// error otherwise.
    pub async fn provision(
        &self,
        node: &ClusterNodeId,
        password: &str,
        public_key: Option<&[u8]>,
    ) -> ControlPlaneResult<ProvisionedNode> {
        let provisioned = self.operator.provision(node, password, public_key).await?;
        Ok(ProvisionedNode {
            members: provisioned.members,
            limit: provisioned.limit,
            warn: provisioned.warn,
        })
    }

    /// Excludes `node` (gate section 9.1): revokes its write role, then the
    /// leases of its keys, each retried until known applied. Returns when
    /// the exclusion is complete: [`crate::EXCLUSION_WAIT`] after both were
    /// known applied.
    ///
    /// # Errors
    ///
    /// etcd's error when a revocation is not known applied.
    pub async fn exclude(&self, node: &ClusterNodeId) -> ControlPlaneResult<Instant> {
        let drift = f64::from(EXCLUSION_DRIFT_PPM) / 1_000_000.0;
        let exclusion = self
            .operator
            .exclude(node, EXCLUSION_LEASE_TTL, drift)
            .await?;
        Ok(exclusion.complete_at)
    }

    /// Grants `node` its write role again.
    ///
    /// # Errors
    ///
    /// etcd's error.
    pub async fn readmit(&self, node: &ClusterNodeId) -> ControlPlaneResult<()> {
        self.operator.readmit(node).await
    }

    /// Writes the adoption record naming `node` for `graph` (ADR 0047
    /// decision 2), the tool's half of an adoption; returns its epoch.
    ///
    /// # Errors
    ///
    /// [`crate::ControlPlaneError::Invalid`] when the graph has no single
    /// current record or the record may not be written; etcd's error
    /// otherwise.
    pub async fn assign_adoption(
        &self,
        graph: &GraphId,
        node: &ClusterNodeId,
    ) -> ControlPlaneResult<Epoch> {
        self.operator.assign_adoption(graph, node).await
    }

    /// Writes the promotion record naming `node` for `graph` at the catalog
    /// epoch `epoch` (ADR 0042 decision 6), the tool's half of a promotion.
    ///
    /// # Errors
    ///
    /// The conflicts of [`crate::ControlPlane::promote`] about the graph
    /// and the node; [`crate::ControlPlaneError::Invalid`] when the record
    /// may not be written; etcd's error otherwise.
    pub async fn assign_promotion(
        &self,
        graph: &GraphId,
        node: &ClusterNodeId,
        epoch: Epoch,
        accept_data_loss: bool,
    ) -> ControlPlaneResult<()> {
        self.operator
            .assign_promotion(graph, node, epoch, accept_data_loss)
            .await
    }
}
