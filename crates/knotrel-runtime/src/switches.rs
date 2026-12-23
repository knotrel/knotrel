//! The two switches of the ADR 0049 research prototype, both off by default,
//! and its group counters. Not a product setting: the variables have no
//! `KNOTREL_` prefix, so the server's settings do not know them.
//!
//! - `RESEARCH_PLAN_SYNC_APPLY=1`: plan, sync, then apply.
//! - `RESEARCH_GROUP_WAIT_US=<n>`: the most a writer waits for a fuller group.
//! - `RESEARCH_PROBE=1`: per-second group counters on standard error.
//! - `RESEARCH_ABORT_AFTER_SYNC=<n>`: abort the process between the sync and
//!   the apply of the `n`-th planned group (crash tests).

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn number(name: &str) -> u64 {
    std::env::var(name).map_or(0, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a number"))
    })
}

static PLAN: LazyLock<bool> = LazyLock::new(|| number("RESEARCH_PLAN_SYNC_APPLY") != 0);
static WAIT_US: LazyLock<u64> = LazyLock::new(|| number("RESEARCH_GROUP_WAIT_US"));
static PROBE: LazyLock<bool> = LazyLock::new(|| number("RESEARCH_PROBE") != 0);
static ABORT_AFTER: LazyLock<u64> = LazyLock::new(|| number("RESEARCH_ABORT_AFTER_SYNC"));

/// The switches of one graph.
pub(crate) struct Switches {
    plan: AtomicBool,
    wait_us: AtomicU64,
}

impl Switches {
    pub(crate) fn from_env() -> Self {
        Self {
            plan: AtomicBool::new(*PLAN),
            wait_us: AtomicU64::new(*WAIT_US),
        }
    }

    pub(crate) fn set(&self, plan: bool, wait: Duration) {
        self.plan.store(plan, Ordering::Release);
        let wait = u64::try_from(wait.as_micros()).unwrap_or(u64::MAX);
        self.wait_us.store(wait, Ordering::Release);
    }

    /// Whether groups are planned, synced and then applied.
    pub(crate) fn plan(&self) -> bool {
        self.plan.load(Ordering::Acquire)
    }

    /// The most a writer waits for a fuller group; `None` when off.
    pub(crate) fn wait(&self) -> Option<Duration> {
        let wait = self.wait_us.load(Ordering::Acquire);
        (wait > 0).then(|| Duration::from_micros(wait))
    }
}

/// Aborts at the configured planned group, between its sync and its apply.
pub(crate) fn after_sync() {
    static GROUPS: AtomicU64 = AtomicU64::new(0);
    if *ABORT_AFTER > 0 && GROUPS.fetch_add(1, Ordering::Relaxed) + 1 == *ABORT_AFTER {
        std::process::abort();
    }
}

/// What one group did, for the per-second counters.
#[derive(Default)]
pub(crate) struct Sample {
    pub(crate) writes: usize,
    pub(crate) waited: Duration,
    pub(crate) plan: Duration,
    pub(crate) sync: Duration,
    /// The exclusive graph lock was held.
    pub(crate) exclusive: Duration,
    /// From taking the token (or the lock) to giving it back.
    pub(crate) whole: Duration,
    pub(crate) plan_bytes: usize,
}

/// Whether the counters are on.
pub(crate) fn probing() -> bool {
    *PROBE
}

#[derive(Default)]
struct Second {
    second: u64,
    sizes: [u64; 6],
    /// Waited, plan, sync, exclusive, whole.
    nanos: [u128; 5],
    plan_bytes: usize,
}

/// Adds `sample` to the current second, printing the previous one.
pub(crate) fn record(sample: &Sample) {
    static SECOND: parking_lot::Mutex<Option<Second>> = parking_lot::Mutex::new(None);
    if !probing() || sample.writes == 0 {
        return;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let mut slot = SECOND.lock();
    let second = slot.get_or_insert_with(Second::default);
    if second.second != now {
        if second.second != 0 {
            eprintln!(
                "PROBE {} {:?} {:?} {}",
                second.second, second.sizes, second.nanos, second.plan_bytes
            );
        }
        *second = Second {
            second: now,
            ..Second::default()
        };
    }
    second.sizes[sample.writes.min(6) - 1] += 1;
    for (total, part) in second.nanos.iter_mut().zip([
        sample.waited,
        sample.plan,
        sample.sync,
        sample.exclusive,
        sample.whole,
    ]) {
        *total += part.as_nanos();
    }
    second.plan_bytes = second.plan_bytes.max(sample.plan_bytes);
}
