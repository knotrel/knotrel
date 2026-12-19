//! The timing of an exclusion on control-plane layout 2 (#409, gate
//! document section 9.1).
//!
//! The operator tool excludes node x in three steps:
//!
//! a. it revokes x's write role;
//! b. it revokes x's lease;
//! c. once both revocations are known applied, it waits
//!    [`EXCLUSION_WAIT`] before it counts the exclusion complete.
//!
//! The node stops serving as soon as it detects the revocation of step a,
//! and in any case when its own lease deadline passes. That deadline is set
//! at most one [`EXCLUSION_LEASE_TTL`] of the node's clock after a renewal
//! was sent, so a node whose clock runs at least at rate 1 − ρ
//! ([`EXCLUSION_DRIFT_PPM`]) has stopped by the end of the wait of step c.
//!
//! All of it is experimental, like cluster mode.

use std::time::Duration;

/// The lease time-to-live the exclusion wait assumes: the node lease of a
/// Knotrel server, 10 seconds.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// assert_eq!(knotrel_cluster::EXCLUSION_LEASE_TTL, Duration::from_secs(10));
/// ```
pub const EXCLUSION_LEASE_TTL: Duration = Duration::from_secs(10);

/// The clock-rate drift ρ the exclusion wait tolerates, in parts per
/// million: 1 %, as the #409 model gate checked it.
///
/// # Examples
///
/// ```
/// assert_eq!(knotrel_cluster::EXCLUSION_DRIFT_PPM, 10_000);
/// ```
pub const EXCLUSION_DRIFT_PPM: u32 = 10_000;

/// How long after both revocations of an exclusion are known applied the
/// operator tool waits before it counts the exclusion complete (gate
/// section 9.1, step c): TTL × (1 + ρ) = 10,100 ms.
///
/// The excluded node's last local deadline was set at most one TTL of its
/// own clock ahead, which a clock running at least at rate 1 − ρ reaches
/// within this wait. Only then may an adoption, a promotion or a key
/// revocation that depends on the exclusion go ahead.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// assert_eq!(knotrel_cluster::EXCLUSION_WAIT, Duration::from_millis(10_100));
/// ```
pub const EXCLUSION_WAIT: Duration = Duration::from_millis(
    EXCLUSION_LEASE_TTL.as_millis() as u64 * (1_000_000 + EXCLUSION_DRIFT_PPM as u64) / 1_000_000,
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_exclusion_wait_is_one_ttl_plus_the_drift_margin() {
        assert_eq!(EXCLUSION_LEASE_TTL, Duration::from_secs(10));
        assert_eq!(EXCLUSION_DRIFT_PPM, 10_000);
        assert_eq!(EXCLUSION_WAIT, Duration::from_millis(10_100));
        // The wait covers one TTL measured by a clock slow by ρ, exactly.
        let ttl = EXCLUSION_LEASE_TTL.as_micros();
        let wait = EXCLUSION_WAIT.as_micros();
        assert_eq!(
            wait * 1_000_000,
            ttl * (1_000_000 + u128::from(EXCLUSION_DRIFT_PPM))
        );
    }
}
