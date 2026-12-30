//! Planned commit groups of a durable graph (ADR 0049): batches of
//! `add_node`, `link` and `cut` are planned under the shared lock, synced with
//! no graph lock, and only then applied under the exclusive lock. The protocol
//! is `knotrel_runtime`'s (`commit.rs`); this is the durable graph's part.
//!
//! Every other write runs under the exclusive lock
//! ([`GraphState::apply_durable`]): a lifecycle command, or a batch with both
//! a mutation and a query, whose answer depends on the engine.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use knotrel_core::{BatchPlanner, Plannable};
use knotrel_runtime::{DurabilityError, GroupPlan, Growth, LogAppender, PlannedBatch, Waiting};
use knotrel_storage::wal::{CommitPosition, IdempotencyLookup, IdempotencyStamp, LogRecord};

use crate::api::{Operation, Outcome};
use crate::durable::{changes, decode_outcomes, encode_outcomes, outcomes_bound};
use crate::graph::Topology;
use crate::service::{DurableAnswer, GraphState, Service, batch_ops, publish_graph_counts};

/// Planner tables larger than this are freed after their group.
const SPARE_BYTES: u64 = 1 << 20;

/// The operations after which a group takes no further batch: it bounds the
/// plan's memory and the time that the exclusive lock is held.
const GROUP_OPERATIONS: usize = 65_536;

/// A graph's planner between two groups, so that each group does not allocate
/// its own tables on the thread that runs it. Counted in the graph's
/// accounted bytes.
#[derive(Default)]
pub(crate) struct SparePlanner(Mutex<BatchPlanner>);

impl SparePlanner {
    fn take(&self) -> BatchPlanner {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn put(&mut self, mut planner: BatchPlanner) {
        if planner.allocated_bytes() <= SPARE_BYTES {
            planner.clear();
            *self.0.get_mut().unwrap_or_else(PoisonError::into_inner) = planner;
        }
    }

    pub(crate) fn allocated_bytes(&self) -> u64 {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .allocated_bytes()
    }
}

/// The plan of one group.
pub(crate) struct DurablePlan {
    planner: BatchPlanner,
    appender: LogAppender,
    /// The position after the last planned record.
    position: CommitPosition,
    /// The epoch of its records.
    epoch: u64,
    records: Vec<LogRecord>,
    /// The record of each key planned in this group.
    keys: HashMap<String, usize>,
    /// Keys whose window entry was counted for the memory budget.
    counted_keys: usize,
    operations: usize,
}

impl DurablePlan {
    /// `None` if the graph is not durable or its log has failed.
    pub(crate) fn new(state: &GraphState) -> Option<Self> {
        #[cfg(test)]
        if state.never_plans {
            return None;
        }
        let log = state.durable.as_ref().filter(|log| !log.is_failed())?;
        Some(Self {
            planner: state.spare_planner.take(),
            appender: log.appender(),
            position: log.position(),
            epoch: log.record_epoch(),
            records: Vec::new(),
            keys: HashMap::new(),
            counted_keys: 0,
            operations: 0,
        })
    }

    /// What `stamp`'s key already answers: a key of this group first, then
    /// one in the window. `None` for a new key.
    fn lookup(&self, state: &GraphState, stamp: &IdempotencyStamp) -> Option<Decision> {
        let (outcomes, position) = if let Some(&index) = self.keys.get(&stamp.key) {
            let record = &self.records[index];
            let same = record
                .idempotency
                .as_ref()
                .is_some_and(|logged| logged.request_digest == stamp.request_digest);
            if !same {
                return Some(Decision::KeyReused);
            }
            (record.outcomes.as_slice(), record.after)
        } else {
            let log = state.durable.as_ref().expect("a durable graph has a log");
            match log.lookup(&stamp.key, &stamp.request_digest) {
                IdempotencyLookup::Absent => return None,
                IdempotencyLookup::Conflict(_) => return Some(Decision::KeyReused),
                IdempotencyLookup::Replay(entry) => (entry.outcomes.as_slice(), entry.position),
            }
        };
        // Undecodable outcomes are a conflict, as in `apply_durable`.
        Some(
            decode_outcomes(outcomes).map_or(Decision::KeyReused, |outcomes| {
                Decision::Replay(outcomes, position)
            }),
        )
    }
}

impl GroupPlan<GraphState> for DurablePlan {
    fn persist(&mut self) -> Result<(), DurabilityError> {
        self.appender.persist(&self.records)
    }

    fn replicate(&mut self, waiting: &mut Waiting<'_>) -> Result<(), DurabilityError> {
        if self.records.is_empty() {
            return Ok(());
        }
        self.appender.replicate(waiting)
    }

    fn is_replicated(&self) -> bool {
        self.appender.is_replicated()
    }

    fn unconfirmed(&self) -> DurabilityError {
        DurabilityError::unconfirmed()
    }

    fn is_full(&self) -> bool {
        self.operations >= GROUP_OPERATIONS
    }

    fn finish(&mut self, state: &mut GraphState) {
        state.spare_planner.put(std::mem::take(&mut self.planner));
    }

    fn diverged(&self) -> DurabilityError {
        DurabilityError::diverged()
    }
}

/// What the plan decided for one batch.
enum Decision {
    /// Apply it, expecting the planned outcomes; the index of its record if
    /// it changes the graph.
    Apply(Option<usize>),
    /// A retry of a committed or planned request: its outcomes and the
    /// position it committed at.
    Replay(Vec<Outcome>, CommitPosition),
    /// The key belongs to another request.
    KeyReused,
}

/// Plans one mutation on `graph` after those already in `planner`.
fn predict(planner: &mut BatchPlanner, graph: &impl Plannable, operation: &Operation) -> Outcome {
    match *operation {
        Operation::AddNode { node } => planner.add_node(graph, node.0),
        Operation::Link { source, target } => planner.link(graph, source.0, target.0),
        Operation::Cut { source, target } => planner.cut(graph, source.0, target.0),
        _ => unreachable!("only add_node, link and cut are planned"),
    }
    .map_or_else(Outcome::from, |changed| Outcome::Changed { changed })
}

/// One write request on a durable graph.
pub(crate) struct DurableWrite {
    operations: Vec<Operation>,
    encoded: Vec<u8>,
    stamp: Option<IdempotencyStamp>,
    service: Service,
    /// Whether the graph publishes the default graph's gauges.
    gauges: bool,
    instance_id: Arc<str>,
    /// The planned outcomes, then the real ones. Allocated by the request's
    /// own thread: one writer runs the batches of a whole group, and the
    /// allocator keeps the free pages of the largest group each thread ran.
    answers: Vec<Outcome>,
    decision: Option<Decision>,
}

impl DurableWrite {
    pub(crate) fn new(
        operations: Vec<Operation>,
        encoded: Vec<u8>,
        stamp: Option<IdempotencyStamp>,
        service: Service,
        gauges: bool,
        instance_id: Arc<str>,
    ) -> Self {
        Self {
            answers: Vec::with_capacity(operations.len()),
            operations,
            encoded,
            stamp,
            service,
            gauges,
            instance_id,
            decision: None,
        }
    }

    /// The bytes of the key and of the digest.
    fn stamp_bytes(&self) -> Option<(u64, u64)> {
        self.stamp
            .as_ref()
            .map(|stamp| (stamp.key.len() as u64, stamp.request_digest.len() as u64))
    }
}

/// The plan of this state's groups.
fn own(plan: &mut dyn Any) -> &mut DurablePlan {
    plan.downcast_mut().expect("a group has its state's plan")
}

impl PlannedBatch<GraphState> for DurableWrite {
    type Answer = DurableAnswer;

    fn plannable(&self) -> bool {
        self.operations.iter().all(|operation| {
            matches!(
                operation,
                Operation::AddNode { .. } | Operation::Link { .. } | Operation::Cut { .. }
            )
        })
    }

    fn growth(&self, state: &GraphState) -> Growth {
        let ops = batch_ops(&self.operations);
        state.durable_growth(&ops, self.stamp_bytes(), self.operations.len())
    }

    fn run(self, state: &mut GraphState) -> DurableAnswer {
        let telemetry = self.service.durable_telemetry(self.gauges);
        let answer = state.apply_durable(
            self.operations,
            self.encoded,
            self.stamp,
            self.answers,
            telemetry,
            &self.instance_id,
        );
        publish_graph_counts(telemetry, state);
        answer
    }

    fn planned_growth(&self, state: &GraphState, plan: &mut dyn Any) -> Growth {
        let plan = own(plan);
        let growth = state
            .graph
            .planned_growth(&mut plan.planner, &batch_ops(&self.operations));
        let window = match (self.stamp_bytes(), &state.durable) {
            (Some((key, digest)), Some(log)) => {
                let pending = plan.counted_keys;
                plan.counted_keys += 1;
                let outcomes = outcomes_bound(self.operations.len());
                log.window()
                    .insert_bound_after(pending, key, digest, outcomes)
            }
            _ => 0,
        };
        Growth::new(growth.bytes().saturating_add(window), growth.may_exceed())
    }

    fn plan(&mut self, state: &GraphState, plan: &mut dyn Any) {
        let plan = own(plan);
        if let Some(stamp) = &self.stamp
            && let Some(decision) = plan.lookup(state, stamp)
        {
            self.decision = Some(decision);
            return;
        }
        plan.operations += self.operations.len();
        let planner = &mut plan.planner;
        let operations = self.operations.iter();
        match state.graph.topology() {
            Topology::Plain(graph) => self
                .answers
                .extend(operations.map(|operation| predict(planner, graph, operation))),
            Topology::Lifecycle(graph) => self
                .answers
                .extend(operations.map(|operation| predict(planner, graph, operation))),
        }
        let changed = changes(&self.answers);
        let record = (changed > 0).then(|| {
            let index = plan.records.len();
            let before = plan.position;
            plan.position = CommitPosition::new(before.get() + changed);
            if let Some(stamp) = &self.stamp {
                plan.keys.insert(stamp.key.clone(), index);
            }
            plan.records.push(LogRecord {
                before,
                after: plan.position,
                operations: std::mem::take(&mut self.encoded),
                idempotency: self.stamp.take(),
                outcomes: encode_outcomes(&self.answers),
                epoch: plan.epoch,
            });
            index
        });
        self.decision = Some(Decision::Apply(record));
    }

    fn apply(self, state: &mut GraphState, plan: &mut dyn Any) -> Option<DurableAnswer> {
        let plan = own(plan);
        let telemetry = self.service.durable_telemetry(self.gauges);
        let answer = match self.decision.expect("a planned batch has its decision") {
            Decision::KeyReused => DurableAnswer::KeyReused,
            Decision::Replay(outcomes, position) => {
                state.replayed(outcomes, position, &self.instance_id)
            }
            Decision::Apply(record) => {
                let mut outcomes = self.answers;
                if !state.apply_expecting(self.operations, &mut outcomes, telemetry) {
                    return None;
                }
                if let Some(index) = record {
                    state.durable.as_mut()?.adopt(&plan.records[index]).ok()?;
                }
                state.applied(outcomes, &self.instance_id)
            }
        };
        publish_graph_counts(telemetry, state);
        Some(answer)
    }
}
