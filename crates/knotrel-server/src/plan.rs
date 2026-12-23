//! Research prototype (ADR 0049, not accepted): durable batches of
//! `add_node`, `link` and `cut` planned under the shared lock, synced with no
//! graph lock and applied under the exclusive lock.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use knotrel_core::{BatchOp, PlanBase, PlanOverlay};
use knotrel_runtime::{DurabilityError, GroupPlan, Growth, LogAppender, PlannedBatch};
use knotrel_storage::wal::{CommitPosition, IdempotencyLookup, IdempotencyStamp, LogRecord};

use crate::api::{Operation, Outcome};
use crate::durable::{changes, decode_outcomes, encode_outcomes, outcomes_bound};
use crate::graph::Topology;
use crate::service::{DurableAnswer, GraphState, Service};

/// Where a graph keeps its overlay tables between groups, so that every
/// thread that runs a group does not grow, free and keep its own.
pub(crate) type SpareOverlay = Arc<Mutex<PlanOverlay>>;

/// Larger overlay tables are freed after their group.
const SPARE_BYTES: usize = 4 << 20;

/// The planned group of a durable graph.
pub(crate) struct DurablePlan {
    overlay: PlanOverlay,
    spare: SpareOverlay,
    appender: LogAppender,
    /// The position after the last planned record.
    position: CommitPosition,
    records: Vec<LogRecord>,
    /// The record of each key planned in this group.
    keys: HashMap<String, usize>,
    /// The operations and keys counted by the growth of earlier batches;
    /// empty without memory budgets.
    grown: Vec<BatchOp>,
    grown_keys: usize,
}

impl Drop for DurablePlan {
    fn drop(&mut self) {
        if self.overlay.allocated_bytes() <= SPARE_BYTES {
            self.overlay.clear();
            *self.spare.lock().unwrap_or_else(PoisonError::into_inner) =
                std::mem::take(&mut self.overlay);
        }
    }
}

impl DurablePlan {
    /// `None` for a graph whose groups always commit under the lock: not
    /// durable, failed, or on an engine the planner does not know.
    pub(crate) fn new(state: &GraphState) -> Option<Self> {
        let log = state.durable.as_ref().filter(|log| !log.is_failed())?;
        let plannable = match state.graph.topology() {
            Topology::Plain(graph) => graph.plannable(),
            Topology::Lifecycle(graph) => graph.plannable(),
        };
        plannable.then(|| Self {
            overlay: std::mem::take(
                &mut *state
                    .spare_overlay
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
            ),
            spare: Arc::clone(&state.spare_overlay),
            appender: log.appender(),
            position: log.position(),
            records: Vec::new(),
            keys: HashMap::new(),
            grown: Vec::new(),
            grown_keys: 0,
        })
    }

    /// The stored outcomes of `stamp`'s key, `Some(None)` for a conflict,
    /// `None` for a new key. Keys of this group are looked up first.
    fn lookup(&self, state: &GraphState, stamp: &IdempotencyStamp) -> Option<Option<Vec<Outcome>>> {
        let stored = if let Some(&index) = self.keys.get(&stamp.key) {
            let record = &self.records[index];
            let same = record
                .idempotency
                .as_ref()
                .is_some_and(|logged| logged.request_digest == stamp.request_digest);
            same.then_some(record.outcomes.as_slice())
        } else {
            let log = state.durable.as_ref().expect("a durable graph has a log");
            match log.lookup(&stamp.key, &stamp.request_digest) {
                IdempotencyLookup::Absent => return None,
                IdempotencyLookup::Replay(entry) => Some(entry.outcomes.as_slice()),
                IdempotencyLookup::Conflict(_) => None,
            }
        };
        // Undecodable outcomes are a conflict, as in `apply_durable`.
        Some(stored.and_then(|outcomes| decode_outcomes(outcomes).ok()))
    }
}

/// Predicts one mutation on `graph` after the operations in `overlay`.
fn predict(overlay: &mut PlanOverlay, graph: &impl PlanBase, operation: &Operation) -> Outcome {
    match *operation {
        Operation::AddNode { node } => overlay.add_node(graph, node.0),
        Operation::Link { source, target } => overlay.link(graph, source.0, target.0),
        Operation::Cut { source, target } => overlay.cut(graph, source.0, target.0),
        _ => unreachable!("only add_node, link and cut are planned"),
    }
    .map_or_else(Outcome::from, |changed| Outcome::Changed { changed })
}

impl GroupPlan<GraphState> for DurablePlan {
    fn persist(&mut self) -> Result<(), DurabilityError> {
        self.appender.persist(&self.records)
    }

    fn diverged(&self) -> DurabilityError {
        DurabilityError::diverged()
    }

    fn allocated_bytes(&self) -> usize {
        self.overlay.allocated_bytes()
            + self
                .records
                .iter()
                .map(|record| record.operations.capacity() + record.outcomes.capacity())
                .sum::<usize>()
    }
}

/// What the planner decided for one batch.
enum Decision {
    /// Apply it, expecting the outcomes in `answers`; the index of its
    /// record, if it changes the graph.
    Apply(Option<usize>),
    /// A retry of a committed or planned request.
    Replay(Vec<Outcome>),
    /// The key belongs to another request.
    KeyReused,
}

/// One durable write request.
pub(crate) struct DurableWrite {
    pub(crate) operations: Vec<Operation>,
    pub(crate) encoded: Vec<u8>,
    pub(crate) stamp: Option<IdempotencyStamp>,
    pub(crate) service: Service,
    /// Whether the graph publishes the default graph's gauges.
    pub(crate) gauges: bool,
    pub(crate) instance_id: Arc<str>,
    /// The outcomes, allocated by the request's own thread.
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
        let ops = crate::service::batch_ops(&self.operations);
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
        crate::service::publish_graph_counts(telemetry, state);
        answer
    }

    /// The growth of all the group's operations so far, minus what earlier
    /// batches reserved: tables that grow once for the group are counted.
    fn planned_growth(&self, state: &GraphState, plan: &mut dyn Any) -> Growth {
        let plan = own(plan);
        let before = state.graph.growth_bound(&plan.grown).bytes();
        plan.grown
            .extend(crate::service::batch_ops(&self.operations));
        let after = state.graph.growth_bound(&plan.grown);
        let window = match (self.stamp_bytes(), &state.durable) {
            (Some((key, digest)), Some(log)) => {
                let pending = plan.grown_keys;
                plan.grown_keys += 1;
                let outcomes = outcomes_bound(self.operations.len());
                log.window()
                    .insert_bound_after(pending, key, digest, outcomes)
            }
            _ => 0,
        };
        Growth::new(
            after.bytes().saturating_sub(before).saturating_add(window),
            after.may_exceed(),
        )
    }

    fn plan(&mut self, state: &GraphState, plan: &mut dyn Any) {
        let plan = own(plan);
        if let Some(stamp) = &self.stamp
            && let Some(stored) = plan.lookup(state, stamp)
        {
            self.decision = Some(stored.map_or(Decision::KeyReused, Decision::Replay));
            return;
        }
        let overlay = &mut plan.overlay;
        let operations = self.operations.iter();
        match state.graph.topology() {
            Topology::Plain(graph) => self
                .answers
                .extend(operations.map(|operation| predict(overlay, graph, operation))),
            Topology::Lifecycle(graph) => self
                .answers
                .extend(operations.map(|operation| predict(overlay, graph, operation))),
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
            Decision::Replay(outcomes) => state.replayed(outcomes, &self.instance_id),
            Decision::Apply(record) => {
                let mut outcomes = self.answers;
                if !state.apply_expecting(self.operations, &mut outcomes, telemetry) {
                    return None;
                }
                let log = state.durable.as_mut()?;
                if let Some(index) = record {
                    log.adopt(&plan.records[index]).ok()?;
                }
                state.applied(outcomes, &self.instance_id)
            }
        };
        crate::service::publish_graph_counts(telemetry, state);
        Some(answer)
    }
}
