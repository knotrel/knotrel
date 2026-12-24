//! Signed transfer steps on control-plane layout 2
//! ([ADR 0052](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0052-signed-transfer-steps-on-layout-2.md),
//! proposed).
//!
//! On layout 2 a move's source writes its migration record, and the
//! destination asks it to write each step over the source's internal
//! listener. The destination signs each request with its node signing key
//! ([`ControlPlane::sign_transfer_step`](crate::ControlPlane::sign_transfer_step)),
//! and the source checks the signature against the destination's active
//! key record before it reads or writes anything for the step
//! ([`ControlPlane::verify_transfer_step`](crate::ControlPlane::verify_transfer_step)).
//!
//! # What is signed
//!
//! The canonical encoding of [`TransferStepStatement`], with the layout
//! identifier of `admin/layout` and the key identifier, under the domain
//! `knotrel/v1/transfer-step`. That domain differs from the handover
//! receipts' (`knotrel/v1/handover-receipt`), and both encodings start with
//! it, so a signature made for one never verifies as the other.

use std::fmt;

use crate::error::ControlPlaneError;
use crate::ids::{ClusterNodeId, Epoch, GraphId, Revision};
use crate::token::TransferToken;

/// The domain that starts every signed transfer step.
pub(crate) const TRANSFER_STEP_DOMAIN: &str = "knotrel/v1/transfer-step";

/// The longest key identifier a signature may name, in bytes. A node's key
/// identifier is 32 hexadecimal characters.
const MAX_KID: usize = 64;

/// An Ed25519 signature's length, in bytes.
const SIGNATURE_LEN: usize = 64;

/// A step the source writes for its destination on layout 2.
///
/// ```
/// use knotrel_cluster::TransferStep;
///
/// assert_eq!(TransferStep::Commit.as_str(), "commit");
/// assert_eq!("abort".parse::<TransferStep>(), Ok(TransferStep::Abort));
/// assert!("cutover".parse::<TransferStep>().is_err());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransferStep {
    /// Opens the migration record for the destination.
    Begin,
    /// Commits the move after the cutover.
    Commit,
    /// Aborts the move.
    Abort,
    /// Removes the record of a move that ended.
    Clear,
}

impl TransferStep {
    /// The step's name, as in its route.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Begin => "begin",
            Self::Commit => "commit",
            Self::Abort => "abort",
            Self::Clear => "clear",
        }
    }
}

impl fmt::Display for TransferStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TransferStep {
    type Err = ControlPlaneError;

    /// Parses a step's name.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] for any other text.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "begin" => Ok(Self::Begin),
            "commit" => Ok(Self::Commit),
            "abort" => Ok(Self::Abort),
            "clear" => Ok(Self::Clear),
            other => Err(ControlPlaneError::Invalid(format!(
                "not a transfer step: {other}"
            ))),
        }
    }
}

/// What a destination signs for one step: the step, the move it belongs
/// to, a digest of its transfer token and a revision: for
/// [`TransferStep::Begin`], that of the pending move request it answers, so
/// a captured `begin` never answers a later request of the same move; for
/// the other steps, the record revision they expect. The signing plane adds
/// the layout identifier and the key identifier.
///
/// The token itself is never kept: only its SHA-256, so the statement can
/// be logged or shown.
///
/// ```
/// use knotrel_cluster::{
///     ClusterNodeId, Epoch, GraphId, Revision, TransferStep, TransferStepStatement,
///     TransferToken,
/// };
///
/// let token = TransferToken::generate()?;
/// let statement = TransferStepStatement::new(
///     TransferStep::Commit,
///     GraphId::new("g")?,
///     Epoch::new(3),
///     ClusterNodeId::new("n1")?,
///     ClusterNodeId::new("n2")?,
///     &token,
///     Some(Revision::new(42)),
/// );
/// assert!(!format!("{statement:?}").contains(&token.expose_hex()));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferStepStatement {
    /// The step.
    pub step: TransferStep,
    /// The graph that moves.
    pub graph: GraphId,
    /// The move's epoch.
    pub epoch: Epoch,
    /// The move's source, which writes the step.
    pub source: ClusterNodeId,
    /// The move's destination, which signs the step.
    pub destination: ClusterNodeId,
    /// The SHA-256 of the transfer token's 32 bytes.
    pub token_digest: [u8; 32],
    /// For [`TransferStep::Begin`], the revision of the pending move
    /// request it answers (the request's revision stays the same while it
    /// is pending, and a new request has a new one); for the other steps,
    /// the record revision they expect. `None` is signed as 0, which no
    /// etcd revision is.
    pub expected_revision: Option<Revision>,
}

impl TransferStepStatement {
    /// The statement of `step` for the move of `graph` at `epoch` from
    /// `source` to `destination` with transfer token `token`, naming
    /// `expected_revision` (see the field).
    #[must_use]
    pub fn new(
        step: TransferStep,
        graph: GraphId,
        epoch: Epoch,
        source: ClusterNodeId,
        destination: ClusterNodeId,
        token: &TransferToken,
        expected_revision: Option<Revision>,
    ) -> Self {
        Self {
            step,
            graph,
            epoch,
            source,
            destination,
            token_digest: token.digest(),
            expected_revision,
        }
    }

    /// The bytes that are signed: fields in order, none optional, integers
    /// as unsigned 64-bit big-endian, text as a 32-bit big-endian length
    /// and its UTF-8 bytes, the token digest as its 32 bytes. An absent
    /// expected revision is encoded as 0, which no etcd revision is.
    pub(crate) fn canonical(&self, layout_id: u64, kid: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(192);
        put_text(&mut out, TRANSFER_STEP_DOMAIN);
        put_text(&mut out, self.step.as_str());
        out.extend_from_slice(&layout_id.to_be_bytes());
        put_text(&mut out, self.graph.as_str());
        out.extend_from_slice(&self.epoch.get().to_be_bytes());
        put_text(&mut out, self.source.as_str());
        put_text(&mut out, self.destination.as_str());
        out.extend_from_slice(&self.token_digest);
        let revision = self.expected_revision.map_or(0, Revision::get);
        out.extend_from_slice(&revision.to_be_bytes());
        put_text(&mut out, kid);
        out
    }
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    let len = u32::try_from(text.len()).expect("statement fields are bounded");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

/// A destination's signature of a [`TransferStepStatement`]: the
/// identifier of the key it used and the Ed25519 signature.
///
/// On the wire the signature is hexadecimal ([`Self::signature_hex`],
/// [`Self::from_hex`]).
///
/// ```
/// use knotrel_cluster::TransferStepSignature;
///
/// let hex = "ab".repeat(64);
/// let signature = TransferStepSignature::from_hex("0123456789abcdef0123456789abcdef", &hex)?;
/// assert_eq!(signature.signature_hex(), hex);
/// assert!(TransferStepSignature::from_hex("k", "abc").is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferStepSignature {
    /// The key identifier, as registered at `admin/keys/<node>/<kid>`.
    pub kid: String,
    /// The 64-byte Ed25519 signature.
    pub signature: Vec<u8>,
}

impl TransferStepSignature {
    /// A signature from its key identifier and its hexadecimal text.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if the key identifier is empty, longer
    /// than 64 bytes or not lowercase hexadecimal, or the signature is not
    /// 128 lowercase hexadecimal characters.
    pub fn from_hex(kid: &str, signature: &str) -> Result<Self, ControlPlaneError> {
        let hex = |text: &str| {
            text.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        if kid.is_empty() || kid.len() > MAX_KID || !hex(kid) {
            return Err(ControlPlaneError::Invalid(
                "a transfer step's key identifier is not a key identifier".to_owned(),
            ));
        }
        if signature.len() != SIGNATURE_LEN * 2 || !hex(signature) {
            return Err(ControlPlaneError::Invalid(
                "a transfer step's signature is not 64 bytes of hexadecimal".to_owned(),
            ));
        }
        let bytes = signature
            .as_bytes()
            .chunks(2)
            .map(|pair| {
                let digit = |byte: u8| match byte {
                    b'0'..=b'9' => byte - b'0',
                    _ => byte - b'a' + 10,
                };
                (digit(pair[0]) << 4) | digit(pair[1])
            })
            .collect();
        Ok(Self {
            kid: kid.to_owned(),
            signature: bytes,
        })
    }

    /// The signature as lowercase hexadecimal.
    #[must_use]
    pub fn signature_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut text = String::with_capacity(self.signature.len() * 2);
        for byte in &self.signature {
            text.push(char::from(HEX[usize::from(byte >> 4)]));
            text.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn statement(step: TransferStep) -> TransferStepStatement {
        TransferStepStatement {
            step,
            graph: GraphId::new("g").unwrap(),
            epoch: Epoch::new(3),
            source: ClusterNodeId::new("n1").unwrap(),
            destination: ClusterNodeId::new("n2").unwrap(),
            token_digest: [7; 32],
            expected_revision: Some(Revision::new(9)),
        }
    }

    #[test]
    fn every_field_changes_the_signed_bytes() {
        let base = statement(TransferStep::Commit);
        let bytes = base.canonical(5, "kid");
        let mut variants = vec![
            statement(TransferStep::Abort).canonical(5, "kid"),
            base.canonical(6, "kid"),
            base.canonical(5, "kie"),
        ];
        let mut other = base.clone();
        other.graph = GraphId::new("h").unwrap();
        variants.push(other.canonical(5, "kid"));
        let mut other = base.clone();
        other.epoch = Epoch::new(4);
        variants.push(other.canonical(5, "kid"));
        let mut other = base.clone();
        other.source = ClusterNodeId::new("n3").unwrap();
        variants.push(other.canonical(5, "kid"));
        let mut other = base.clone();
        other.destination = ClusterNodeId::new("n3").unwrap();
        variants.push(other.canonical(5, "kid"));
        let mut other = base.clone();
        other.token_digest = [8; 32];
        variants.push(other.canonical(5, "kid"));
        let mut other = base.clone();
        other.expected_revision = None;
        variants.push(other.canonical(5, "kid"));
        for variant in variants {
            assert_ne!(variant, bytes);
        }
    }

    #[test]
    fn the_domain_differs_from_the_receipts() {
        let bytes = statement(TransferStep::Begin).canonical(1, "k");
        let receipt = crate::layout2::values::RECEIPT_DOMAIN;
        assert_ne!(TRANSFER_STEP_DOMAIN, receipt);
        assert!(bytes[4..].starts_with(TRANSFER_STEP_DOMAIN.as_bytes()));
        assert!(!bytes[4..].starts_with(receipt.as_bytes()));
    }

    #[test]
    fn malformed_signatures_are_refused() {
        let good = "0".repeat(128);
        assert!(TransferStepSignature::from_hex("ab", &good).is_ok());
        for (kid, signature) in [
            ("", good.as_str()),
            ("AB", good.as_str()),
            (&*"a".repeat(65), good.as_str()),
            ("ab", &good[..126]),
            ("ab", &*"G".repeat(128)),
        ] {
            assert!(
                TransferStepSignature::from_hex(kid, signature).is_err(),
                "{kid} {signature}"
            );
        }
    }
}
