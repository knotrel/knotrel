//! The capacity reservations a node holds, read for its metrics (#417).
//!
//! A reservation holds room on a node for a graph being created on it by
//! another node, or moving to it, until the graph is there. The control
//! plane keeps them, so a scrape cannot read them without waiting for etcd:
//! a task of its own reads them every [`READ_EVERY`], only when metrics are
//! enabled, and the scrape reports the last reading. After a reading that
//! failed there is nothing to report, so the series are absent rather than
//! out of date.

use std::time::Duration;

use knotrel_cluster::Reservation;

use super::ClusterNode;
use super::placement::wall_clock_ms;
use crate::service::Service;

/// The pause between two readings: one request to etcd each.
const READ_EVERY: Duration = Duration::from_secs(5);

/// The reservations of a node, as last read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    /// How many there are.
    pub(crate) count: u64,
    /// The accounted bytes they reserve; a move reserves none.
    pub(crate) bytes: u64,
    /// When the oldest was made, in milliseconds since the Unix epoch by
    /// the clock of the node that made it.
    pub(crate) oldest_ms: Option<u64>,
}

impl Held {
    pub(crate) fn of(reservations: &[Reservation]) -> Self {
        Self {
            count: reservations.len() as u64,
            bytes: reservations
                .iter()
                .fold(0, |sum, held| sum.saturating_add(held.bytes)),
            oldest_ms: reservations.iter().map(|held| held.created_at_ms).min(),
        }
    }

    /// The age of the oldest reservation at `now_ms`, in whole seconds; 0
    /// without one.
    pub(crate) fn oldest_age_seconds(&self, now_ms: u64) -> u64 {
        self.oldest_ms
            .map_or(0, |made| now_ms.saturating_sub(made) / 1000)
    }
}

/// Starts reading this node's reservations, in cluster mode with background
/// tasks and metrics.
pub(crate) fn start(service: &Service, metrics: bool) {
    let background = service.cluster().is_some_and(ClusterNode::runs_background);
    if !background || !metrics {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak = service.downgrade();
    handle.spawn(async move {
        while let Some(service) = weak.upgrade() {
            if let Some(cluster) = service.cluster() {
                cluster.read_reservations().await;
            }
            drop(service);
            tokio::time::sleep(READ_EVERY).await;
        }
    });
}

impl ClusterNode {
    /// Reads this node's reservations once, for the next scrapes.
    pub(crate) async fn read_reservations(&self) {
        let read = self.plane().reservations(self.node_id().clone()).await;
        let held = read
            .inspect_err(|error| tracing::debug!(%error, "the reservations cannot be read"))
            .ok()
            .map(|reservations| Held::of(&reservations));
        self.telemetry().reservations_read(held);
    }
}

/// The age of the oldest of `held` now.
pub(crate) fn oldest_age_seconds(held: &Held) -> u64 {
    held.oldest_age_seconds(wall_clock_ms())
}

#[cfg(test)]
mod tests {
    use super::*;
    use knotrel_cluster::{GraphId, TenantId};

    #[test]
    fn reservations_add_up_and_the_oldest_gives_the_age() {
        let held = |graph: &str, bytes, created_at_ms| Reservation {
            graph: GraphId::new(graph).unwrap(),
            tenant: TenantId::local_default(),
            bytes,
            created_at_ms,
        };
        assert_eq!(Held::of(&[]), Held::default());
        assert_eq!(Held::default().oldest_age_seconds(9_000), 0);
        let both = Held::of(&[held("a", 5, 4_000), held("b", 7, 2_500)]);
        assert_eq!((both.count, both.bytes), (2, 12));
        assert_eq!(both.oldest_age_seconds(9_000), 6);
        // Made by a node whose clock runs ahead.
        assert_eq!(both.oldest_age_seconds(1_000), 0);
    }
}
