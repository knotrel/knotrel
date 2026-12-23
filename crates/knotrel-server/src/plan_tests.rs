//! Correctness of the ADR 0049 prototype: planned groups against today's
//! path, queries during a sync, failed syncs, crashes around the sync, and
//! writes that depend on earlier writes of their group.

use super::*;
use knotrel_storage::wal::{HoldId, LogRecord, MemoryLogStore, SegmentInfo, WalError};
use std::sync::{Condvar, Mutex};

const PLANNED: [EngineConfig; 2] = [EngineConfig::ClusterForest, EngineConfig::CompactBfs];

#[derive(Debug, Default)]
struct GateState {
    /// Syncs stop until this is cleared.
    closed: bool,
    /// A sync is stopped at the gate.
    waiting: bool,
    syncs: usize,
    /// The log as a crash just after the last sync would leave it.
    after_sync: Option<MemoryLogStore>,
}

/// An in-memory log whose syncs a test can hold.
#[derive(Debug)]
struct Gate {
    inner: MemoryLogStore,
    state: Mutex<GateState>,
    moved: Condvar,
}

impl Gate {
    fn over(inner: MemoryLogStore) -> Arc<Self> {
        Arc::new(Self {
            inner,
            state: Mutex::default(),
            moved: Condvar::new(),
        })
    }
    fn new() -> Arc<Self> {
        Self::over(MemoryLogStore::new(
            DEFAULT_GRAPH_ID,
            CommitPosition::ZERO,
            16,
        ))
    }
    fn close(&self) {
        self.state.lock().unwrap().closed = true;
    }
    fn open(&self) {
        self.state.lock().unwrap().closed = false;
        self.moved.notify_all();
    }
    fn syncs(&self) -> usize {
        self.state.lock().unwrap().syncs
    }
    /// Waits until a sync is stopped at the gate.
    async fn reached(&self) {
        until(|| self.state.lock().unwrap().waiting).await;
    }
    fn after_sync(&self) -> MemoryLogStore {
        self.state.lock().unwrap().after_sync.take().unwrap()
    }
}

impl LogStore for Gate {
    fn graph_id(&self) -> &str {
        self.inner.graph_id()
    }
    fn first_position(&self) -> CommitPosition {
        self.inner.first_position()
    }
    fn appended_position(&self) -> CommitPosition {
        self.inner.appended_position()
    }
    fn durable_position(&self) -> CommitPosition {
        self.inner.durable_position()
    }
    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError> {
        self.inner.append(record)
    }
    fn sync(&self) -> Result<CommitPosition, WalError> {
        let mut state = self.state.lock().unwrap();
        state.syncs += 1;
        while state.closed {
            state.waiting = true;
            state = self.moved.wait(state).unwrap();
        }
        state.waiting = false;
        let synced = self.inner.sync();
        state.after_sync = Some(self.inner.crash());
        synced
    }
    fn segments_from(&self, position: CommitPosition) -> Result<Vec<SegmentInfo>, WalError> {
        self.inner.segments_from(position)
    }
    fn read_from(
        &self,
        position: CommitPosition,
        visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
    ) -> Result<CommitPosition, WalError> {
        self.inner.read_from(position, visit)
    }
    fn place_hold(&self, position: CommitPosition) -> Result<HoldId, WalError> {
        self.inner.place_hold(position)
    }
    fn release_hold(&self, hold: HoldId) -> Result<(), WalError> {
        self.inner.release_hold(hold)
    }
    fn holds(&self) -> Vec<CommitPosition> {
        self.inner.holds()
    }
    fn remove_segments(&self, floor: CommitPosition) -> Result<usize, WalError> {
        self.inner.remove_segments(floor)
    }
}

async fn until(condition: impl Fn() -> bool) {
    let start = std::time::Instant::now();
    while !condition() {
        assert!(start.elapsed() < Duration::from_secs(30), "stuck");
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
}

/// A durable default graph on `log`, with the switches set.
fn gated(
    dir: &GraphDir,
    log: Arc<dyn LogStore>,
    engine: EngineConfig,
    limits: GraphLimits,
    (plan, wait_us): (bool, u64),
) -> Service {
    let opened = open_stores(
        DurableStores {
            graph_id: DEFAULT_GRAPH_ID.into(),
            log,
            checkpoints: Arc::new(crate::durable::checkpoint_store(&dir.snapshots()).unwrap()),
            options: options(0),
        },
        GraphSettings {
            limits,
            ..settings(engine)
        },
        16,
    )
    .unwrap();
    let service = service_of(opened, engine);
    service
        .graph
        .set_commit_switches(plan, Duration::from_micros(wait_us));
    service
}

type Request = (Vec<Operation>, Option<String>);
type Running = tokio::task::JoinHandle<Result<ExecutionResult, ServiceError>>;

fn send(service: &Service, (operations, key): Request) -> Running {
    let service = service.clone();
    tokio::spawn(async move {
        service
            .execute_keyed(&Target::Default, operations, key)
            .await
    })
}

/// Queues `requests` in order behind a sync held at the gate.
async fn queue(service: &Service, requests: Vec<Request>) -> Vec<Running> {
    let mut running = Vec::new();
    for request in requests {
        let queued = service.graph.queued_writes();
        running.push(send(service, request));
        until(|| service.graph.queued_writes() > queued).await;
    }
    running
}

fn text(result: Result<ExecutionResult, ServiceError>) -> String {
    match result {
        Ok(result) => format!(
            "{} at {}",
            json(&result.outcomes),
            result.metadata.state_version
        ),
        Err(error) => format!("{error:?}"),
    }
}

/// Runs each group of requests as one commit group and returns every answer.
async fn run_groups(service: &Service, gate: &Gate, groups: Vec<Vec<Request>>) -> Vec<String> {
    let mut answers = Vec::new();
    for (index, group) in groups.into_iter().enumerate() {
        gate.close();
        // Changes the graph, so its group of one reaches the gate.
        let first = send(
            service,
            (
                vec![Operation::AddNode {
                    node: n(1_000_000 + index as u64),
                }],
                None,
            ),
        );
        let outcome = tokio::select! {
            () = gate.reached() => None,
            // At the node limit nothing is logged and nothing is synced.
            () = until(|| first.is_finished()) => Some(()),
        };
        if outcome.is_some() {
            gate.open();
            answers.push(text(first.await.unwrap()));
            for request in group {
                answers.push(text(send(service, request).await.unwrap()));
            }
            continue;
        }
        let running = queue(service, group).await;
        gate.open();
        answers.push(text(first.await.unwrap()));
        for running in running {
            answers.push(text(running.await.unwrap()));
        }
    }
    answers
}

fn records(log: &dyn LogStore) -> Vec<LogRecord> {
    let mut records = Vec::new();
    log.read_from(CommitPosition::ZERO, &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    records
}

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % bound
    }
}

fn random_operation(random: &mut Random, kinds: u64) -> Operation {
    let (source, target) = (n(random.below(9)), n(random.below(9)));
    match random.below(kinds) {
        0 => Operation::AddNode { node: source },
        1..=5 => Operation::Link { source, target },
        6..=9 => Operation::Cut { source, target },
        10..=11 => Operation::Connected { source, target },
        12 => Operation::SetNodeActive {
            node: source,
            active: random.below(2) == 0,
        },
        13 => Operation::SetEdgeEnabled {
            source,
            target,
            enabled: random.below(2) == 0,
        },
        14 => Operation::RemoveNode { node: source },
        _ => Operation::EdgeState { source, target },
    }
}

/// Groups of dependent batches on nine nodes: repeated keys with the same
/// and with other requests, mixed and lifecycle batches between planned ones.
fn random_groups(seed: u64) -> Vec<Vec<Request>> {
    let mut random = Random(seed);
    let mut keyed: Vec<(String, u64)> = Vec::new();
    (0..4)
        .map(|_| {
            (0..=random.below(7))
                .map(|_| {
                    let body = random.below(u64::MAX);
                    let mut request = body;
                    let key = (random.below(2) == 0).then(|| {
                        if !keyed.is_empty() && random.below(2) == 0 {
                            let (key, body) =
                                keyed[random.below(keyed.len() as u64) as usize].clone();
                            // Mostly a retry, sometimes another request.
                            if random.below(4) > 0 {
                                request = body;
                            }
                            key
                        } else {
                            let key = format!("k{}", keyed.len());
                            keyed.push((key.clone(), body));
                            key
                        }
                    });
                    let mut body = Random(request);
                    // Two batches in three can be planned. A batch without a
                    // mutation would not be a write.
                    let kinds = if body.below(3) < 2 { 10 } else { 16 };
                    let mut operations = vec![Operation::Link {
                        source: n(body.below(9)),
                        target: n(body.below(9)),
                    }];
                    for _ in 0..body.below(6) {
                        operations.push(random_operation(&mut body, kinds));
                    }
                    (operations, key)
                })
                .collect()
        })
        .collect()
}

/// Planned groups answer, log and recover exactly as today's path does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn planned_groups_answer_and_log_like_the_locked_path() {
    for engine in PLANNED {
        for seed in 0..150 {
            let limits = match seed % 3 {
                0 => GraphLimits::default(),
                1 => GraphLimits {
                    max_nodes: Some(8),
                    max_edges: None,
                },
                _ => GraphLimits {
                    max_nodes: Some(11),
                    max_edges: Some(6),
                },
            };
            let mut reference = None;
            for switches in [(false, 0), (true, 0), (false, 300), (true, 300)] {
                let dir = GraphDir::new("plan-equal");
                let gate = Gate::new();
                let service = gated(&dir, Arc::clone(&gate) as _, engine, limits, switches);
                let answers = run_groups(&service, &gate, random_groups(4900 + seed)).await;
                let end = version(&service).await;
                let logged = records(&gate.inner);
                // What a crash now would recover.
                let recovered = GraphDir::new("plan-recovered");
                let again = gated(
                    &recovered,
                    Arc::new(gate.inner.crash()),
                    engine,
                    limits,
                    switches,
                );
                assert_eq!(version(&again).await, end);
                let run = (answers, end, logged);
                match &reference {
                    None => reference = Some(run),
                    Some(reference) => {
                        assert_eq!(*reference, run, "{engine:?} seed {seed} {switches:?}");
                    }
                }
            }
        }
    }
}

/// During a sync queries answer from the last durable state; when the sync
/// then fails, the write was never seen and is not acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_run_during_a_sync_and_never_see_an_unsynced_write() {
    for engine in PLANNED {
        for fails in [false, true] {
            let dir = GraphDir::new("plan-queries");
            let gate = Gate::new();
            let service = gated(
                &dir,
                Arc::clone(&gate) as _,
                engine,
                GraphLimits::default(),
                (true, 0),
            );
            for (a, b) in [(1, 2), (3, 4)] {
                let request = (vec![link(a, b)], None);
                send(&service, request).await.unwrap().unwrap();
            }
            gate.close();
            let write = send(&service, (vec![link(2, 3)], Some("w".into())));
            gate.reached().await;
            assert_eq!(gate.appended_position().get(), 3);
            for _ in 0..50 {
                assert!(!is_connected(&service, 1, 4).await);
                assert_eq!(version(&service).await, "2");
            }
            assert!(!write.is_finished());
            if fails {
                gate.inner.fail_next_sync(std::io::ErrorKind::StorageFull);
            }
            gate.open();
            let answer = write.await.unwrap();
            if fails {
                assert!(matches!(answer, Err(ServiceError::DurabilityFailed)));
                // The graph serves nothing until recovered.
                let query = service
                    .execute_operation(&Target::Default, connected(1, 4))
                    .await;
                assert!(query.is_err());
                let write = send(&service, (vec![link(8, 9)], None)).await.unwrap();
                assert!(write.is_err());
            } else {
                answer.unwrap();
                assert!(is_connected(&service, 1, 4).await);
            }
            // Recovery has every acknowledged write, and the retry of the
            // failed one is applied once.
            let recovered = GraphDir::new("plan-queries-recovered");
            let service = gated(
                &recovered,
                Arc::new(gate.inner.crash()),
                engine,
                GraphLimits::default(),
                (true, 0),
            );
            assert_eq!(is_connected(&service, 1, 4).await, !fails);
            let retry = send(&service, (vec![link(2, 3)], Some("w".into())));
            retry.await.unwrap().unwrap();
            assert_eq!(version(&service).await, "3");
        }
    }
}

/// A failed append or sync answers no write of the group as applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_group_acknowledges_none_of_its_writes() {
    for engine in PLANNED {
        for append in [false, true] {
            let dir = GraphDir::new("plan-failed-group");
            let gate = Gate::new();
            let service = gated(
                &dir,
                Arc::clone(&gate) as _,
                engine,
                GraphLimits::default(),
                (true, 0),
            );
            gate.close();
            let first = send(&service, (vec![link(1, 2)], None));
            gate.reached().await;
            let group = queue(
                &service,
                (3..8).map(|i| (vec![link(i, i + 1)], None)).collect(),
            )
            .await;
            if append {
                gate.inner.fail_next_append(std::io::ErrorKind::StorageFull);
                gate.open();
                first.await.unwrap().unwrap();
            } else {
                gate.inner.fail_next_sync(std::io::ErrorKind::StorageFull);
                gate.open();
                assert!(first.await.unwrap().is_err());
            }
            for write in group {
                assert!(write.await.unwrap().is_err());
            }
            let recovered = records(&gate.inner.crash()).len();
            assert_eq!(recovered, usize::from(append));
        }
    }
}

/// A crash after the sync and before the apply: the whole group is found on
/// restart, with its keys, although no answer was sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_between_the_sync_and_the_apply_keeps_the_group() {
    for engine in PLANNED {
        let dir = GraphDir::new("plan-crash");
        let gate = Gate::new();
        let service = gated(
            &dir,
            Arc::clone(&gate) as _,
            engine,
            GraphLimits::default(),
            (true, 0),
        );
        gate.close();
        let first = send(&service, (vec![link(1, 2)], None));
        gate.reached().await;
        // The later batches depend on the earlier ones.
        let batches: Vec<Request> = vec![
            (vec![link(2, 3)], Some("a".into())),
            (
                vec![
                    Operation::Cut {
                        source: n(2),
                        target: n(3),
                    },
                    link(3, 4),
                ],
                Some("b".into()),
            ),
            (vec![link(2, 3), link(3, 4)], Some("c".into())),
            (vec![link(2, 3)], Some("a".into())),
        ];
        let group = queue(&service, batches).await;
        gate.open();
        first.await.unwrap().unwrap();
        let mut answers = Vec::new();
        for write in group {
            answers.push(text(write.await.unwrap()));
        }
        assert_eq!(gate.syncs(), 2, "one group after the first write");
        // Taken inside the group's sync, so before its apply.
        let recovered = GraphDir::new("plan-crash-recovered");
        let service = gated(
            &recovered,
            Arc::new(gate.after_sync()),
            engine,
            GraphLimits::default(),
            (true, 0),
        );
        assert_eq!(version(&service).await, "5");
        assert!(is_connected(&service, 1, 4).await);
        let retry = send(&service, (vec![link(2, 3)], Some("a".into())));
        let retry = retry.await.unwrap().unwrap();
        assert_eq!(
            json(&retry.outcomes),
            r#"[{"result":"changed","changed":true}]"#
        );
        assert_eq!(version(&service).await, "5");
    }
}

/// Writes that queue while the group's writer waits for the exclusive lock
/// behind a reader belong to that group, as on the path without a token.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_queued_behind_a_reader_commit_in_one_group() {
    for engine in PLANNED {
        for (switches, planned) in [
            ((false, 0), false),
            ((false, 300), false),
            ((false, 300), true),
            ((true, 0), false),
            ((true, 300), false),
        ] {
            let dir = GraphDir::new("plan-behind-reader");
            let gate = Gate::new();
            let limits = GraphLimits::default();
            let service = gated(&dir, Arc::clone(&gate) as _, engine, limits, switches);
            // On its own thread: the guard must not cross an await.
            let (held_tx, held_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let reader = std::thread::spawn({
                let graph = service.graph.clone();
                move || {
                    graph
                        .read_now(|_| {
                            held_tx.send(()).unwrap();
                            release_rx.recv().unwrap();
                        })
                        .unwrap();
                }
            });
            held_rx.recv().unwrap();
            let writes: Vec<_> = (0..6)
                .map(|i| {
                    let mut operations = vec![link(2 * i, 2 * i + 1)];
                    if !planned {
                        operations.push(connected(2 * i, 2 * i + 1));
                    }
                    send(&service, (operations, None))
                })
                .collect();
            tokio::time::sleep(Duration::from_millis(100)).await;
            release_tx.send(()).unwrap();
            reader.join().unwrap();
            for write in writes {
                write.await.unwrap().unwrap();
            }
            assert_eq!(gate.syncs(), 1, "{engine:?} {switches:?} {planned}");
        }
    }
}

/// A checkpoint and a direct write that arrive during a sync: the checkpoint
/// covers the durable state only, the write waits for the group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checkpoints_and_direct_writes_during_a_sync() {
    for engine in PLANNED {
        let dir = GraphDir::new("plan-checkpoint");
        let gate = Gate::new();
        let service = gated(
            &dir,
            Arc::clone(&gate) as _,
            engine,
            GraphLimits::default(),
            (true, 0),
        );
        send(&service, (vec![link(1, 2)], None))
            .await
            .unwrap()
            .unwrap();
        gate.close();
        let write = send(&service, (vec![link(2, 3)], Some("w".into())));
        gate.reached().await;
        let direct = std::thread::spawn({
            let graph = service.graph.clone();
            move || graph.write_now(|state| state.durable_position()).unwrap()
        });
        service.checkpoint(&Target::Default).await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let early = direct.is_finished();
        // Without the pending record, the checkpoint alone has one edge.
        let unsynced = gate.inner.crash();
        assert_eq!(unsynced.durable_position().get(), 1);
        gate.open();
        assert!(!early, "a direct write waits for the token");
        write.await.unwrap().unwrap();
        assert_eq!(direct.join().unwrap(), Some(2));
        close(service).await;
        // The checkpoint, then the rest of the log.
        let again = gated(
            &dir,
            Arc::new(gate.inner.crash()),
            engine,
            GraphLimits::default(),
            (true, 0),
        );
        assert_eq!(version(&again).await, "2");
        assert!(is_connected(&again, 1, 3).await);
    }
}

/// Writers and readers at once with every switch setting: a reader never
/// sees a position the log has not synced, a writer reads its own writes,
/// and a crash at the end keeps every acknowledged write.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_readers_see_only_durable_positions() {
    for engine in PLANNED {
        for switches in [(false, 0), (true, 0), (false, 300), (true, 300)] {
            let dir = GraphDir::new("plan-stress");
            let gate = Gate::new();
            let service = gated(
                &dir,
                Arc::clone(&gate) as _,
                engine,
                GraphLimits::default(),
                switches,
            );
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let readers: Vec<_> = (0..2)
                .map(|_| {
                    let (graph, gate, stop) =
                        (service.graph.clone(), Arc::clone(&gate), Arc::clone(&stop));
                    std::thread::spawn(move || {
                        let mut last = 0;
                        while !stop.load(Ordering::Relaxed) {
                            // Durable is read after the state, under the lock.
                            let (seen, durable) = graph
                                .read_now(|state| {
                                    let seen = state.durable_position().unwrap();
                                    assert_eq!(state.version_string(), seen.to_string());
                                    (seen, gate.durable_position().get())
                                })
                                .unwrap();
                            assert!(seen <= durable && seen >= last);
                            last = seen;
                        }
                    })
                })
                .collect();
            let writers: Vec<_> = (0..6u64)
                .map(|writer| {
                    let service = service.clone();
                    tokio::spawn(async move {
                        let base = writer * 1_000;
                        for i in 0..150 {
                            let key = Some(format!("{writer}-{i}"));
                            let request = (vec![link(base + i, base + i + 1)], key);
                            send(&service, request).await.unwrap().unwrap();
                            assert!(is_connected(&service, base, base + i + 1).await);
                        }
                    })
                })
                .collect();
            for writer in writers {
                writer.await.unwrap();
            }
            stop.store(true, Ordering::Relaxed);
            for reader in readers {
                reader.join().unwrap();
            }
            let log = gate.inner.crash();
            assert_eq!(log.durable_position().get(), 900);
            let recovered = GraphDir::new("plan-stress-recovered");
            let again = gated(
                &recovered,
                Arc::new(log),
                engine,
                GraphLimits::default(),
                switches,
            );
            for writer in 0..6 {
                assert!(is_connected(&again, writer * 1_000, writer * 1_000 + 150).await);
            }
        }
    }
}

/// The growth reserved for a planned group covers what applying it adds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planned_growth_covers_the_group() {
    use knotrel_runtime::{GroupCommit, PlannedBatch};
    for engine in PLANNED {
        for seed in 0..60 {
            let dir = GraphDir::new("plan-growth");
            let gate = Gate::new();
            let service = gated(
                &dir,
                Arc::clone(&gate) as _,
                engine,
                GraphLimits::default(),
                (true, 0),
            );
            let mut random = Random(seed);
            let mut state = service.graph.raw_write();
            for round in 0..20 {
                let mut plan = state.plan_group().unwrap();
                let bytes = |state: &GraphState| {
                    state.graph.allocated_bytes()
                        + state.durable.as_ref().unwrap().window().allocated_bytes()
                };
                let before = bytes(&state);
                let mut reserved = 0;
                let mut batches = Vec::new();
                for batch in 0..=random.below(12) {
                    let operations: Vec<Operation> = (0..=random.below(40))
                        .map(|_| link(random.below(5_000), 5_000 + random.below(5_000)))
                        .collect();
                    let encoded = crate::durable::encode_operations(
                        crate::durable::RequestKind::Batch,
                        &operations,
                    );
                    let stamp = Some(knotrel_storage::wal::IdempotencyStamp {
                        request_digest: crate::durable::request_digest(&encoded),
                        key: format!("{round}-{batch}"),
                    });
                    let mut write = crate::plan::DurableWrite::new(
                        operations,
                        encoded,
                        stamp,
                        service.clone(),
                        false,
                        "test".into(),
                    );
                    reserved += write.planned_growth(&state, &mut *plan).bytes();
                    write.plan(&state, &mut *plan);
                    batches.push(write);
                }
                plan.persist().unwrap();
                for write in batches {
                    assert!(write.apply(&mut state, &mut *plan).is_some());
                }
                let grown = bytes(&state).saturating_sub(before);
                assert!(grown <= reserved, "{engine:?} {seed}: {grown} > {reserved}");
            }
        }
    }
}
