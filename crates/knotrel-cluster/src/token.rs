//! Transfer tokens of migrations.

use std::fmt;

use crate::error::ControlPlaneError;

const HEX: &[u8; 16] = b"0123456789abcdef";

/// The random token of one migration
/// ([ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)
/// decision 2).
///
/// 32 bytes from the operating system's random source, written as 64
/// lowercase hexadecimal digits. The control plane stores it where only
/// cluster nodes can read it, and the destination presents it on every
/// transfer request. It adds a check to the channel's protection and does not
/// replace it.
///
/// `Debug` never prints the token, and [`matches`](Self::matches) compares in
/// time independent of where the texts differ.
///
/// ```
/// use knotrel_cluster::TransferToken;
///
/// let token = TransferToken::generate()?;
/// let sent = token.expose_hex();
/// assert_eq!(sent.len(), 64);
/// assert!(token.matches(&sent));
/// assert!(!token.matches("00"));
/// assert!(!format!("{token:?}").contains(&sent));
/// assert_eq!(TransferToken::from_hex(&sent)?, token);
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct TransferToken([u8; TransferToken::LEN]);

impl TransferToken {
    /// Length of a token, in bytes.
    pub const LEN: usize = 32;

    /// Generates a token from the operating system's random source.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if the random source fails.
    pub fn generate() -> Result<Self, ControlPlaneError> {
        let mut bytes = [0_u8; Self::LEN];
        getrandom::fill(&mut bytes)
            .map_err(|_| ControlPlaneError::Invalid("random source failed".to_owned()))?;
        Ok(Self(bytes))
    }

    /// Parses a token written by [`expose_hex`](Self::expose_hex).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] unless `text` is 64 lowercase
    /// hexadecimal digits.
    pub fn from_hex(text: &str) -> Result<Self, ControlPlaneError> {
        let bytes = text.as_bytes();
        if bytes.len() != Self::LEN * 2 {
            return Err(ControlPlaneError::Invalid(
                "transfer token must be 64 hex digits".to_owned(),
            ));
        }
        let mut out = [0_u8; Self::LEN];
        for (index, [high, low]) in bytes.as_chunks::<2>().0.iter().enumerate() {
            let (Some(high), Some(low)) = (nibble(*high), nibble(*low)) else {
                return Err(ControlPlaneError::Invalid(
                    "transfer token must be lowercase hex digits".to_owned(),
                ));
            };
            out[index] = (high << 4) | low;
        }
        Ok(Self(out))
    }

    /// The token as 64 lowercase hexadecimal digits, to send on a transfer
    /// request or store in the control plane. Never log it.
    #[must_use]
    pub fn expose_hex(&self) -> String {
        let mut text = String::with_capacity(Self::LEN * 2);
        for byte in self.0 {
            text.push(char::from(HEX[usize::from(byte >> 4)]));
            text.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        text
    }

    /// The SHA-256 of the token's 32 bytes, as a signed transfer step names
    /// it (ADR 0052).
    pub(crate) fn digest(&self) -> [u8; 32] {
        let digest = ring::digest::digest(&ring::digest::SHA256, &self.0);
        let mut out = [0; 32];
        out.copy_from_slice(digest.as_ref());
        out
    }

    /// Whether `presented` is this token's text.
    ///
    /// For inputs of the expected length, the time taken does not depend on
    /// where the texts differ; a text of another length is refused at once,
    /// which reveals only the (public) length.
    #[must_use]
    pub fn matches(&self, presented: &str) -> bool {
        let expected = self.expose_hex();
        let (expected, presented) = (expected.as_bytes(), presented.as_bytes());
        if expected.len() != presented.len() {
            return false;
        }
        let difference = expected
            .iter()
            .zip(presented)
            .fold(0_u8, |acc, (a, b)| acc | (a ^ b));
        std::hint::black_box(difference) == 0
    }
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

impl fmt::Debug for TransferToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TransferToken(<redacted>)")
    }
}
