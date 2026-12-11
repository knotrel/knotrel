//! The owner hints of 421 `graph_not_owned` answers, cached
//! ([ADR 0027] decision 4, knotrel/knotrel#360).
//!
//! Without a cache, each request for a graph another node owns costs two
//! linearizable reads: the catalog entry, then the owner's registration.
//! [`OwnerCache`] keeps the hints those reads produced, and a catalog watch
//! drops a hint as soon as the entry or the owner's registration changes.
//!
//! A hint is only used when the cache can prove it is current at a
//! revision read after the request arrived:
//!
//! 1. **Confirmation.** The request first reads the control plane's current
//!    revision R, with a linearizable read that starts after the request
//!    arrived ([`OwnerCache::confirm`]). Concurrent requests share one read:
//!    a request joins the next read to start, never one already under way,
//!    so at most one confirmation is in flight per node. When this read
//!    fails, the control plane is unreachable and the answer is 503
//!    `graph_owner_unavailable`, as without a cache.
//! 2. **Caught up.** The watch must have applied every change up to R: the
//!    newest revision it applied, once nothing more was ready on the
//!    stream, is at least R. A change that drops the hint, such as the
//!    owner's lease ending (its registration is removed) or another owner
//!    or epoch in the entry, has a revision at most R if it happened before
//!    the confirmation, so it was applied.
//!
//! Otherwise the request reads the catalog as before, and the hint those
//! reads give is kept for the next requests unless the watch applied a
//! change of that graph, or of its owner's registration, after R
//! ([`OwnerCache::insert`]). A broken watch empties the cache, which stays
//! unused until a new watch runs.
//!
//! Only hints are cached. Every other answer (unknown graph, graph moving,
//! owner unavailable) is read from the catalog each time.
//!
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use knotrel_cluster::{
    Change, ClusterNodeId, ControlPlane, ControlPlaneError, GraphId, Revision, WatchEvent,
};
use parking_lot::Mutex;

use super::{Located, OwnerHint};

/// The most hints kept; a hint found when the cache is full is not kept.
pub(crate) const MAX_HINTS: usize = 65_536;

/// The most recent changes remembered to check a hint before keeping it.
const MAX_RECENT: usize = 4_096;

/// The owner hints of graphs other nodes own, kept current by a catalog
/// watch.
#[derive(Debug, Default)]
pub(crate) struct OwnerCache {
    state: Mutex<State>,
    /// The confirmation that requests arriving now join.
    open: Mutex<Arc<Round>>,
}

#[derive(Debug, Default)]
struct State {
    /// The newest revision up to which every change was applied; `None`
    /// while no watch runs.
    applied: Option<Revision>,
    /// Changes at or below this revision may not have been seen by the
    /// cache (before its watch started, or forgotten from `recent`).
    floor: Revision,
    hints: HashMap<GraphId, Hint>,
    /// The changes applied, newest last, that can affect a hint.
    recent: VecDeque<(Revision, Recent)>,
}

/// A cached hint.
#[derive(Clone, Debug)]
struct Hint {
    tenant: knotrel_cluster::TenantId,
    hint: OwnerHint,
}

/// A change that can affect a hint.
#[derive(Clone, Debug)]
enum Recent {
    /// A graph's catalog entry changed or was removed.
    Graph(GraphId),
    /// A node registered with this client URL (`Some`), or its
    /// registration was removed (`None`).
    Node(ClusterNodeId, Option<String>),
}

/// One shared confirmation read.
#[derive(Debug, Default)]
struct Round {
    answer: tokio::sync::OnceCell<Result<Revision, ()>>,
    /// The round before, which this one waits for so that requests arriving
    /// meanwhile share this one.
    previous: Mutex<Option<Arc<Round>>>,
}

impl OwnerCache {
    /// Whether a watch keeps the cache current, so a request may confirm.
    pub(crate) fn is_watched(&self) -> bool {
        self.state.lock().applied.is_some()
    }

    /// The control plane's current revision, read after this call began
    /// and shared with the concurrent calls.
    ///
    /// # Errors
    ///
    /// When the control plane cannot be read.
    pub(crate) async fn confirm(&self, plane: &dyn ControlPlane) -> Result<Revision, ()> {
        self.confirm_with(|| read_revision(plane)).await
    }

    /// [`Self::confirm`] with `read` as the revision read.
    ///
    /// A round stays open, so that requests arriving join it, until its own
    /// read starts: first it waits for the round before it, which may be
    /// under way. Its read therefore starts after every request it serves
    /// arrived, and at most one read is in flight.
    async fn confirm_with<F, Fut>(&self, read: F) -> Result<Revision, ()>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Revision, ()>>,
    {
        let round = Arc::clone(&*self.open.lock());
        *round
            .answer
            .get_or_init(|| async {
                let previous = round.previous.lock().take();
                if let Some(previous) = previous {
                    // Under way: wait for its answer. Abandoned by its
                    // callers: read in its place.
                    let _ = previous.answer.get_or_init(&read).await;
                }
                // This round's read starts now: requests arriving from now
                // on join the next round, which waits for this one. (When
                // this read runs again because its first caller gave up,
                // the next round is already open.)
                {
                    let mut open = self.open.lock();
                    if Arc::ptr_eq(&open, &round) {
                        *open = Arc::new(Round {
                            answer: tokio::sync::OnceCell::new(),
                            previous: Mutex::new(Some(Arc::clone(&round))),
                        });
                    }
                }
                read().await
            })
            .await
    }

    /// The location of `graph` from the cache, when the cache holds its hint
    /// and has applied every change up to `confirmed`.
    pub(crate) fn lookup(&self, graph: &GraphId, confirmed: Revision) -> Option<Located> {
        let state = self.state.lock();
        if state.applied? < confirmed {
            return None;
        }
        state.hints.get(graph).map(|hint| Located::Elsewhere {
            tenant: hint.tenant.clone(),
            hint: hint.hint.clone(),
        })
    }

    /// Keeps the hint of `located`, read from the catalog after `confirmed`,
    /// unless a change applied since `confirmed` may have made it stale.
    pub(crate) fn insert(&self, graph: &GraphId, confirmed: Revision, located: &Located) {
        let Located::Elsewhere { tenant, hint } = located else {
            return;
        };
        let mut state = self.state.lock();
        if state.applied.is_none() || state.floor > confirmed || state.hints.len() >= MAX_HINTS {
            return;
        }
        let mut owner_url = Some(&hint.url);
        let mut graph_changed = false;
        for (revision, change) in state.recent.iter().rev() {
            if *revision <= confirmed {
                break;
            }
            match change {
                Recent::Graph(changed) => graph_changed |= changed == graph,
                Recent::Node(node, url) if node.as_str() == hint.node => {
                    // The newest registration of the owner decides.
                    owner_url = owner_url.filter(|_| url.as_ref() == Some(&hint.url));
                    break;
                }
                Recent::Node(..) => {}
            }
        }
        if graph_changed || owner_url.is_none() {
            return;
        }
        state.hints.insert(
            graph.clone(),
            Hint {
                tenant: tenant.clone(),
                hint: hint.clone(),
            },
        );
    }

    /// Starts over with an empty cache: the watch now delivers every change
    /// after `start`, or (`None`) no watch runs.
    pub(crate) fn reset(&self, start: Option<Revision>) {
        let mut state = self.state.lock();
        state.hints.clear();
        state.recent.clear();
        state.applied = start;
        state.floor = start.unwrap_or(Revision::new(u64::MAX));
    }

    /// Applies one change from the watch. [`Self::applied`] records the
    /// revision once nothing more is ready.
    pub(crate) fn apply(&self, event: &WatchEvent) {
        let recent = match &event.change {
            Change::Graph(entry) => Recent::Graph(entry.value.graph.clone()),
            Change::GraphRemoved(graph) => Recent::Graph(graph.clone()),
            Change::Node(registration) => Recent::Node(
                registration.value.node.clone(),
                Some(registration.value.client_url.clone()),
            ),
            Change::NodeRemoved(node) => Recent::Node(node.clone(), None),
            _ => return,
        };
        let mut state = self.state.lock();
        match &recent {
            Recent::Graph(graph) => {
                state.hints.remove(graph);
            }
            Recent::Node(node, url) => state.hints.retain(|_, hint| {
                hint.hint.node != node.as_str() || url.as_ref() == Some(&hint.hint.url)
            }),
        }
        state.recent.push_back((event.revision, recent));
        if state.recent.len() > MAX_RECENT
            && let Some((forgotten, _)) = state.recent.pop_front()
        {
            state.floor = state.floor.max(forgotten);
        }
    }

    /// Records that every change up to `revision` was applied.
    pub(crate) fn applied(&self, revision: Revision) {
        let mut state = self.state.lock();
        if let Some(applied) = &mut state.applied {
            *applied = (*applied).max(revision);
        }
    }

    /// The newest revision up to which every change was applied.
    #[cfg(test)]
    pub(crate) fn applied_revision(&self) -> Option<Revision> {
        self.state.lock().applied
    }

    /// The number of hints kept.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.state.lock().hints.len()
    }
}

async fn read_revision(plane: &dyn ControlPlane) -> Result<Revision, ()> {
    plane.current_revision().await.map_err(drop)
}

/// Follows the whole store with `cache` until the watch breaks or `live`
/// says the node is gone: watches from the current revision, then applies
/// each change, recording the revision once nothing more is ready on the
/// stream (the changes of one revision always arrive together). Returns
/// whether the node is still live.
///
/// # Errors
///
/// The control plane's error before the watch starts.
pub(crate) async fn follow(
    plane: &dyn ControlPlane,
    cache: &OwnerCache,
    live: impl Fn() -> bool,
) -> Result<bool, ControlPlaneError> {
    let start = plane.current_revision().await?;
    let mut watcher = plane.watch(knotrel_cluster::WatchScope::All, start).await?;
    cache.reset(Some(start));
    let outcome = loop {
        let mut next = Some(watcher.next().await);
        let mut newest = None;
        let mut broken = false;
        while let Some(result) = next.take() {
            match result {
                Ok(event) => {
                    cache.apply(&event);
                    newest = Some(event.revision);
                    next = now(watcher.next());
                }
                Err(_) => broken = true,
            }
        }
        if let Some(revision) = newest {
            cache.applied(revision);
        }
        if !live() {
            break Ok(false);
        }
        if broken {
            break Ok(true);
        }
    };
    cache.reset(None);
    outcome
}

/// The output of `future` if it is ready now.
fn now<T>(future: impl Future<Output = T>) -> Option<T> {
    let mut future = std::pin::pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use knotrel_cluster::{LeaseId, NodeRegistration, TenantId, Versioned};

    fn graph(id: &str) -> GraphId {
        GraphId::new(id).unwrap()
    }

    fn elsewhere(owner: &str, url: &str) -> Located {
        Located::Elsewhere {
            tenant: TenantId::local_default(),
            hint: OwnerHint {
                node: owner.into(),
                url: url.into(),
                epoch: "1".into(),
            },
        }
    }

    fn event(revision: u64, change: Change) -> WatchEvent {
        WatchEvent {
            revision: Revision::new(revision),
            change,
        }
    }

    fn registered(node: &str, url: &str) -> Change {
        Change::Node(Versioned {
            value: NodeRegistration {
                node: ClusterNodeId::new(node).unwrap(),
                lease: LeaseId::new(1),
                client_url: url.into(),
                internal_url: "https://internal.example:9090".into(),
                advertised: String::new(),
            },
            revision: Revision::new(1),
        })
    }

    fn removed(node: &str) -> Change {
        Change::NodeRemoved(ClusterNodeId::new(node).unwrap())
    }

    const URL: &str = "https://n1.example:8080";

    /// A cache watched from revision 10 and caught up to `applied`.
    fn watched(applied: u64) -> OwnerCache {
        let cache = OwnerCache::default();
        cache.reset(Some(Revision::new(10)));
        cache.applied(Revision::new(applied));
        cache
    }

    #[test]
    fn a_hint_is_used_only_once_the_watch_reached_the_confirmation() {
        let cache = OwnerCache::default();
        let g = graph("g");
        // Not watched: nothing is kept or used.
        cache.applied(Revision::new(20));
        assert_eq!(cache.applied_revision(), None);
        cache.insert(&g, Revision::new(20), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 0);

        let cache = watched(20);
        cache.insert(&g, Revision::new(20), &elsewhere("n1", URL));
        assert_eq!(
            cache.lookup(&g, Revision::new(20)),
            Some(elsewhere("n1", URL))
        );
        assert_eq!(cache.lookup(&g, Revision::new(21)), None);
        cache.applied(Revision::new(21));
        assert_eq!(
            cache.lookup(&g, Revision::new(21)),
            Some(elsewhere("n1", URL))
        );
        // Only hints are kept.
        cache.insert(&graph("h"), Revision::new(21), &Located::Missing);
        assert_eq!(cache.len(), 1);
        // A broken watch empties the cache and stops its use.
        cache.reset(None);
        assert_eq!(cache.lookup(&g, Revision::new(0)), None);
        assert!(!cache.is_watched());
    }

    #[test]
    fn a_change_of_the_graph_or_its_owner_drops_the_hint() {
        let g = graph("g");
        let h = graph("h");
        let cache = watched(20);
        for id in [&g, &h] {
            cache.insert(id, Revision::new(20), &elsewhere("n1", URL));
        }
        cache.apply(&event(21, Change::GraphRemoved(h.clone())));
        assert_eq!(cache.len(), 1);
        // The owner registers again with the same URL: the hint stays.
        cache.apply(&event(22, registered("n1", URL)));
        cache.apply(&event(22, registered("n2", "https://other.example")));
        assert_eq!(cache.len(), 1);
        // With another URL, or its registration removed, it goes.
        cache.apply(&event(23, registered("n1", "https://moved.example")));
        assert_eq!(cache.len(), 0);
        cache.insert(
            &g,
            Revision::new(23),
            &elsewhere("n1", "https://moved.example"),
        );
        cache.apply(&event(24, removed("n1")));
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn a_hint_read_before_a_change_the_watch_applied_is_not_kept() {
        let g = graph("g");
        let cache = watched(10);
        cache.apply(&event(12, Change::GraphRemoved(g.clone())));
        cache.apply(&event(13, removed("n2")));
        cache.applied(Revision::new(13));
        // Read after 11: the graph changed at 12, after the read began.
        cache.insert(&g, Revision::new(11), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 0);
        // Read after 12: the change of another node does not matter.
        cache.insert(&g, Revision::new(12), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 1);

        let cache = watched(10);
        cache.apply(&event(12, removed("n1")));
        cache.apply(&event(13, registered("n1", URL)));
        cache.insert(&g, Revision::new(11), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 1, "the newest registration has the same URL");
        cache.apply(&event(14, registered("n1", "https://moved.example")));
        cache.insert(&g, Revision::new(11), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 0);

        // Read before the watch started, or before forgotten changes.
        let cache = watched(10);
        cache.insert(&g, Revision::new(9), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 0);
        for revision in 0..=MAX_RECENT as u64 {
            cache.apply(&event(12 + revision, Change::GraphRemoved(graph("other"))));
        }
        cache.insert(&g, Revision::new(11), &elsewhere("n1", URL));
        assert_eq!(cache.len(), 0);
        cache.insert(
            &g,
            Revision::new(12 + MAX_RECENT as u64),
            &elsewhere("n1", URL),
        );
        assert_eq!(cache.len(), 1);
    }

    /// Requests that arrive while a read is under way all share the next
    /// read (knotrel/knotrel#190: each of them used to start its own round,
    /// so 421 answers queued behind one read each).
    #[tokio::test]
    async fn requests_arriving_during_a_read_share_the_next_one() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let cache = OwnerCache::default();
        let reads = AtomicU64::new(0);
        let gate = tokio::sync::Semaphore::new(0);
        let read = || async {
            let n = reads.fetch_add(1, Ordering::SeqCst) + 1;
            gate.acquire().await.unwrap().forget();
            Ok(Revision::new(n))
        };
        let driver = async {
            // Let the first request start its read and the others arrive.
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            assert_eq!(reads.load(Ordering::SeqCst), 1);
            gate.add_permits(1);
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            // Enough for every read a faulty round structure would start, so
            // that it fails on the count below instead of waiting forever.
            gate.add_permits(8);
        };
        let (first, a, b, c, d, ()) = tokio::join!(
            cache.confirm_with(read),
            cache.confirm_with(read),
            cache.confirm_with(read),
            cache.confirm_with(read),
            cache.confirm_with(read),
            driver,
        );
        assert_eq!(first, Ok(Revision::new(1)));
        assert_eq!([a, b, c, d], [Ok(Revision::new(2)); 4]);
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    /// When a round's first caller gives up during its read, another caller
    /// of the round reads in its place, and the round that opened meanwhile
    /// stays open.
    #[tokio::test]
    async fn an_abandoned_read_is_made_again_for_the_rounds_other_callers() {
        use std::pin::Pin;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::task::Poll;

        async fn poll_once<F: Future>(future: Pin<&mut F>) -> Option<F::Output> {
            let mut future = Some(future);
            std::future::poll_fn(|cx| {
                Poll::Ready(match future.take().unwrap().poll(cx) {
                    Poll::Ready(output) => Some(output),
                    Poll::Pending => None,
                })
            })
            .await
        }

        let cache = OwnerCache::default();
        let reads = AtomicU64::new(0);
        let gate = tokio::sync::Semaphore::new(0);
        let read = || async {
            let n = reads.fetch_add(1, Ordering::SeqCst) + 1;
            gate.acquire().await.unwrap().forget();
            Ok(Revision::new(n))
        };
        let mut first = Box::pin(cache.confirm_with(read));
        let mut leader = Box::pin(cache.confirm_with(read));
        let mut follower = Box::pin(cache.confirm_with(read));
        assert_eq!(poll_once(first.as_mut()).await, None);
        // The second round: its leader waits for the first read, and the
        // follower joins it.
        assert_eq!(poll_once(leader.as_mut()).await, None);
        assert_eq!(poll_once(follower.as_mut()).await, None);
        gate.add_permits(1);
        assert_eq!(poll_once(first.as_mut()).await, Some(Ok(Revision::new(1))));
        // The leader starts the second read, then gives up.
        assert_eq!(poll_once(leader.as_mut()).await, None);
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        drop(leader);
        gate.add_permits(1);
        assert_eq!(follower.await, Ok(Revision::new(3)));
        // A later request joins the round that opened when the second read
        // started.
        gate.add_permits(1);
        assert_eq!(cache.confirm_with(read).await, Ok(Revision::new(4)));
        assert_eq!(reads.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn concurrent_confirmations_share_a_read_started_after_them() {
        let plane = knotrel_cluster::MemoryControlPlane::new();
        let client = plane.connect();
        let cache = OwnerCache::default();
        let revision = client.current_revision().await.unwrap();
        let (a, b) = tokio::join!(cache.confirm(&client), cache.confirm(&client));
        assert_eq!((a, b), (Ok(revision), Ok(revision)));
        client.set_reachable(false);
        assert_eq!(cache.confirm(&client).await, Err(()));
        client.set_reachable(true);
        assert_eq!(cache.confirm(&client).await, Ok(revision));
    }
}
