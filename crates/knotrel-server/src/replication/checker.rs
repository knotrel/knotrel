//! Checks what clients saw of one graph (ADR 0038, Verification).
//!
//! A history is **linearizable** if its operations can be put in one order
//! that respects real time (an operation that ended before another began
//! comes first) and in which each answer is the one a single copy would have
//! given. That covers lost acknowledged writes, reads that go back, writes
//! that were visible and then lost, and writes applied twice.
//!
//! The search is that of Wing and Gong (1993), with the memory of visited
//! (operations done, state) pairs of Lowe (2017). Exponential in the number
//! of overlapping operations in the worst case; histories stay small, and two
//! cuts that lose no order keep unknown outcomes cheap:
//!
//! - writes are never undone, so a state that a later read does not start
//!   with leads nowhere;
//! - an unknown write is taken only when it adds its key: otherwise it changes
//!   nothing and can be left out.

use std::collections::{BTreeSet, HashSet};

/// What a client asked, with the answer if one arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Call {
    /// A write under an idempotency key. The answer is the position after
    /// it, the same for every retry of the key.
    Write { key: u32, answer: Option<usize> },
    /// A read of the whole graph: the keys of its writes, in order.
    Read { answer: Vec<u32> },
    /// A read of the whole graph that does not tell the order of its writes.
    ReadSet { answer: BTreeSet<u32> },
}

/// One operation of a client.
#[derive(Debug, Clone)]
pub(super) struct Operation {
    pub(super) call: Call,
    pub(super) began: u64,
    /// When the answer arrived; `None` if none did, so the outcome is
    /// unknown: it may have happened at any time since, or never.
    pub(super) ended: Option<u64>,
}

/// Whether `history`, of up to 128 operations, is linearizable.
pub(super) fn linearizable(history: &[Operation]) -> bool {
    assert!(history.len() <= 128);
    let answered = |n: &usize| history[*n].ended.is_some();
    let all = (0..history.len())
        .filter(answered)
        .fold(0_u128, |set, n| set | 1 << n);
    let mut visited = HashSet::new();
    // The answered operations done, and the state after them.
    let mut open = vec![(0_u128, Vec::new())];
    while let Some((done, state)) = open.pop() {
        if done == all {
            return true;
        }
        if !visited.insert((done, state.clone())) {
            continue;
        }
        let left = || (0..history.len()).filter(|n| all & !done & (1 << n) != 0);
        // What began after another operation ended has to wait for it.
        let first_end = left().filter_map(|n| history[n].ended).min();
        let possible = |state: &[u32]| {
            left().all(|n| match &history[n].call {
                Call::Read { answer } => answer.starts_with(state),
                Call::ReadSet { answer } => state.iter().all(|key| answer.contains(key)),
                Call::Write { .. } => true,
            })
        };
        for (n, operation) in history.iter().enumerate() {
            let now = first_end.is_none_or(|end| operation.began <= end);
            if done & (1 << n) != 0 || !now {
                continue;
            }
            let Some(next) = apply(&state, &operation.call) else {
                continue;
            };
            let grown = next.len() > state.len();
            if (!grown && operation.ended.is_none()) || (grown && !possible(&next)) {
                continue;
            }
            open.push((done | (all & 1 << n), next));
        }
    }
    false
}

/// The state after `call`, or `None` if a single copy in `state` would have
/// answered something else.
fn apply(state: &[u32], call: &Call) -> Option<Vec<u32>> {
    match call {
        Call::Read { answer } => (answer == state).then(|| state.to_vec()),
        Call::ReadSet { answer } => {
            let same = answer.len() == state.len() && state.iter().all(|key| answer.contains(key));
            same.then(|| state.to_vec())
        }
        Call::Write { key, answer } => {
            let mut next = state.to_vec();
            let position = match state.iter().position(|other| other == key) {
                Some(before) => before + 1,
                None => {
                    next.push(*key);
                    next.len()
                }
            };
            answer.is_none_or(|a| a == position).then_some(next)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(key: u32, answer: usize, began: u64, ended: u64) -> Operation {
        let answer = Some(answer);
        Operation {
            call: Call::Write { key, answer },
            began,
            ended: Some(ended),
        }
    }

    fn unknown(key: u32, began: u64) -> Operation {
        Operation {
            call: Call::Write { key, answer: None },
            began,
            ended: None,
        }
    }

    fn read(answer: &[u32], began: u64, ended: u64) -> Operation {
        Operation {
            call: Call::Read {
                answer: answer.to_vec(),
            },
            began,
            ended: Some(ended),
        }
    }

    fn read_set(answer: &[u32], began: u64, ended: u64) -> Operation {
        Operation {
            call: Call::ReadSet {
                answer: answer.iter().copied().collect(),
            },
            began,
            ended: Some(ended),
        }
    }

    #[test]
    fn possible_histories_are_accepted() {
        for history in [
            vec![],
            vec![write(1, 1, 0, 1), read(&[1], 2, 3)],
            // Overlapping: either order.
            vec![write(1, 2, 0, 5), write(2, 1, 0, 5), read(&[2], 1, 2)],
            // An unknown write that happened, late, and one that did not.
            vec![unknown(1, 0), read(&[], 1, 2), read(&[1], 3, 4)],
            vec![unknown(1, 0), read(&[], 5, 6)],
            // The order of the writes is in their answers only.
            vec![
                write(2, 1, 0, 5),
                write(1, 2, 0, 5),
                read_set(&[1, 2], 6, 7),
            ],
            // A retry gets the first outcome.
            vec![unknown(1, 0), write(2, 2, 2, 3), write(1, 1, 4, 5)],
        ] {
            assert!(linearizable(&history), "{history:?}");
        }
    }

    #[test]
    fn impossible_histories_are_refused() {
        for history in [
            // An acknowledged write is lost.
            vec![write(1, 1, 0, 1), read(&[], 2, 3)],
            // A write is visible, then lost.
            vec![unknown(1, 0), read(&[1], 1, 2), read(&[], 3, 4)],
            // It is visible, then replaced.
            vec![unknown(1, 0), read(&[1], 1, 2), write(2, 1, 3, 4)],
            // Applied twice.
            vec![write(1, 1, 0, 1), write(1, 2, 2, 3)],
            vec![unknown(1, 0), read(&[1, 1], 2, 3)],
            // The same with reads that do not tell the order.
            vec![write(1, 1, 0, 1), read_set(&[], 2, 3)],
            vec![unknown(1, 0), read_set(&[1], 1, 2), read_set(&[], 3, 4)],
            // Visible before it was asked for.
            vec![read(&[1], 0, 1), write(1, 1, 2, 3)],
        ] {
            assert!(!linearizable(&history), "{history:?}");
        }
    }
}
