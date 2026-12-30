//! What a replica and its leader send each other over the internal listener
//! (`docs/openapi-internal.yaml`). An answer is one line of JSON, an
//! [`Head`], followed by the bytes it announces.

use knotrel_cluster::{ClusterNodeId, Epoch};
use knotrel_storage::wal::{CommitPosition, EpochHistory, EpochRun};
use serde::{Deserialize, Serialize};

use super::CopyId;
use super::leader::Fetch;

/// The body of a fetch.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FetchBody {
    /// The asking node, which its certificate must identify.
    pub(super) node: String,
    pub(super) epoch: u64,
    /// The copy's identifier, 32 hexadecimal digits.
    copy: String,
    /// The end of the replica's synced log.
    end: u64,
    /// The epochs of the replica's log: each with the position it follows.
    epochs: Vec<(u64, u64)>,
    /// The commit position the replica knows: a newer one is an answer.
    pub(super) commit: u64,
    /// The position of the replica's graph in memory; absent while it is not
    /// there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) applied: Option<u64>,
}

impl FetchBody {
    pub(super) fn new(
        fetch: &Fetch,
        commit: CommitPosition,
        applied: Option<CommitPosition>,
    ) -> Self {
        let runs = fetch.epochs.runs().iter();
        Self {
            node: fetch.node.as_str().to_owned(),
            epoch: fetch.epoch.get(),
            copy: copy_text(fetch.copy),
            end: fetch.end.get(),
            epochs: runs.map(|run| (run.epoch, run.from.get())).collect(),
            commit: commit.get(),
            applied: applied.map(CommitPosition::get),
        }
    }

    /// The fetch; `None` if no replica can have sent it.
    pub(super) fn fetch(&self) -> Option<Fetch> {
        let runs = self.epochs.iter().map(|&(epoch, from)| EpochRun {
            epoch,
            from: CommitPosition::new(from),
        });
        let epochs = EpochHistory::from_runs(runs.collect())?;
        let end = CommitPosition::new(self.end);
        // The newest record of a log is not after its end.
        (epochs.runs().last()?.from <= end).then_some(())?;
        Some(Fetch {
            node: ClusterNodeId::new(&self.node).ok()?,
            epoch: Epoch::new(self.epoch),
            copy: parse_copy(&self.copy)?,
            end,
            epochs,
        })
    }
}

/// The body of a request for a new copy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CopyBody {
    pub(super) node: String,
    pub(super) epoch: u64,
    copy: String,
}

impl CopyBody {
    pub(super) fn new(node: &ClusterNodeId, epoch: Epoch, copy: CopyId) -> Self {
        Self {
            node: node.as_str().to_owned(),
            epoch: epoch.get(),
            copy: copy_text(copy),
        }
    }

    pub(super) fn copy(&self) -> Option<CopyId> {
        parse_copy(&self.copy)
    }
}

fn copy_text(copy: CopyId) -> String {
    format!("{:032x}", copy.0)
}

fn parse_copy(text: &str) -> Option<CopyId> {
    let digits = text.len() == 32 && text.bytes().all(|b| b.is_ascii_hexdigit());
    digits.then(|| u128::from_str_radix(text, 16).ok().map(CopyId))?
}

/// The first line of an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub(super) enum Head {
    /// A record chunk follows.
    Records {
        /// The leader's commit position; absent while it does not serve.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit: Option<u64>,
    },
    /// The two logs agree only up to `to`.
    Diverged { to: u64 },
    /// The replica has to ask for a new copy.
    NewCopy,
    /// A checkpoint at `position` follows; the leader's record that ends
    /// there is of `epoch`.
    Checkpoint { position: u64, epoch: u64 },
}

impl Head {
    /// The start of an answer's body.
    pub(super) fn line(self) -> Vec<u8> {
        let mut line = serde_json::to_vec(&self).expect("numbers and names always serialize");
        line.push(b'\n');
        line
    }

    /// An answer's head and what follows it.
    pub(super) fn split(body: &[u8]) -> Option<(Self, &[u8])> {
        let end = body.iter().position(|byte| *byte == b'\n')?;
        let head = serde_json::from_slice(&body[..end]).ok()?;
        Some((head, &body[end + 1..]))
    }
}

/// The path of `route`, [`super::serve::FETCH_ROUTE`] or
/// [`super::serve::COPY_ROUTE`], for `graph`.
pub(super) fn path(route: &str, graph: &knotrel_cluster::GraphId) -> String {
    use std::fmt::Write;
    let mut id = String::new();
    for byte in graph.as_str().bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            id.push(char::from(byte));
        } else {
            let _ = write!(id, "%{byte:02X}");
        }
    }
    route.replace("{graph_id}", &id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fetch() -> Fetch {
        let mut epochs = EpochHistory::new(CommitPosition::new(2), 1);
        epochs.record(CommitPosition::new(5), 3);
        Fetch {
            node: ClusterNodeId::new("n2").unwrap(),
            epoch: Epoch::new(3),
            copy: CopyId(0xab),
            end: CommitPosition::new(7),
            epochs,
        }
    }

    #[test]
    fn a_fetch_arrives_as_it_was_sent() {
        let sent = fetch();
        let body = FetchBody::new(&sent, CommitPosition::new(6), Some(CommitPosition::new(5)));
        let text = serde_json::to_string(&body).unwrap();
        let body: FetchBody = serde_json::from_str(&text).unwrap();
        let got = body.fetch().unwrap();
        assert_eq!(
            (got.node, got.epoch, got.copy, got.end, got.epochs),
            (sent.node, sent.epoch, sent.copy, sent.end, sent.epochs)
        );
        assert_eq!((body.commit, body.applied), (6, Some(5)));
    }

    #[test]
    fn a_fetch_that_no_replica_sends_is_refused() {
        let good = FetchBody::new(&fetch(), CommitPosition::new(6), None);
        let changed = |change: &dyn Fn(&mut FetchBody)| {
            let mut body = good.clone();
            change(&mut body);
            body.fetch().is_none()
        };
        assert!(changed(&|body| body.node = String::new()));
        assert!(changed(&|body| body.copy = "ab".into()));
        assert!(changed(&|body| body.copy = "+".repeat(32)));
        assert!(changed(&|body| body.epochs.clear()));
        assert!(changed(&|body| body.epochs.reverse()));
        assert!(changed(&|body| body.end = 4));
    }

    #[test]
    fn an_answer_is_a_line_and_its_bytes() {
        for head in [
            Head::Records { commit: Some(4) },
            Head::Records { commit: None },
            Head::Diverged { to: 3 },
            Head::NewCopy,
            Head::Checkpoint {
                position: 8,
                epoch: 2,
            },
        ] {
            let mut body = head.line();
            body.extend_from_slice(b"\nbytes\n");
            assert_eq!(Head::split(&body), Some((head, &b"\nbytes\n"[..])));
        }
        assert_eq!(Head::split(b"{\"answer\":\"new_copy\"}"), None);
        assert_eq!(Head::split(b"{\"answer\":\"other\"}\n"), None);
    }

    #[test]
    fn a_path_names_the_graph() {
        let graph = knotrel_cluster::GraphId::new("g_1").unwrap();
        assert_eq!(path("/a/{graph_id}/fetch", &graph), "/a/g_1/fetch");
    }
}
