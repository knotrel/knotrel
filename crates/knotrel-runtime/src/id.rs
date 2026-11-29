//! Tenant and graph identifiers.

use std::fmt;
use std::sync::Arc;

/// Why a tenant or graph identifier was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum IdError {
    /// The identifier is empty.
    Empty,
    /// The identifier is longer than its maximum length in bytes.
    TooLong,
    /// The identifier contains a control character.
    ControlCharacter,
    /// A graph identifier is neither `default` nor `g_` followed by a
    /// lowercase, hyphenated UUID v4.
    InvalidGraphId,
    /// The operating system's random source failed while generating a graph
    /// identifier.
    Entropy,
}

impl fmt::Display for IdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "identifier is empty",
            Self::TooLong => "identifier is too long",
            Self::ControlCharacter => "identifier contains a control character",
            Self::InvalidGraphId => "graph identifier has an invalid format",
            Self::Entropy => "random source unavailable for graph identifier",
        })
    }
}

impl std::error::Error for IdError {}

/// The tenant that owns a graph.
///
/// Every graph belongs to exactly one tenant, and every registry lookup names
/// the tenant: looking a graph up with another tenant is indistinguishable
/// from looking up a graph that does not exist.
///
/// [`TenantId::local_default`] is the internal tenant that owns the default
/// graph of the single-graph routes. It is a distinct value, not a name, so no
/// named tenant (for example one called `default`) can be confused with it.
///
/// # Examples
///
/// ```
/// use knotrel_runtime::TenantId;
///
/// let acme = TenantId::new("acme")?;
/// assert_eq!(acme.name(), Some("acme"));
/// assert_ne!(acme, TenantId::local_default());
/// assert!(TenantId::new("").is_err());
/// # Ok::<(), knotrel_runtime::IdError>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TenantId(TenantRepr);

#[derive(Clone, PartialEq, Eq, Hash)]
enum TenantRepr {
    LocalDefault,
    Named(Arc<str>),
}

impl TenantId {
    /// Maximum length of a tenant name, in bytes.
    pub const MAX_LEN: usize = 256;

    /// The internal tenant that owns the default graph.
    pub fn local_default() -> Self {
        Self(TenantRepr::LocalDefault)
    }

    /// A named tenant.
    ///
    /// # Errors
    ///
    /// [`IdError::Empty`], [`IdError::TooLong`] (more than
    /// [`Self::MAX_LEN`] bytes) or [`IdError::ControlCharacter`].
    pub fn new(name: impl Into<String>) -> Result<Self, IdError> {
        let name = name.into();
        if name.is_empty() {
            return Err(IdError::Empty);
        }
        if name.len() > Self::MAX_LEN {
            return Err(IdError::TooLong);
        }
        if name.chars().any(char::is_control) {
            return Err(IdError::ControlCharacter);
        }
        Ok(Self(TenantRepr::Named(name.into())))
    }

    /// Whether this is [`Self::local_default`].
    pub fn is_local_default(&self) -> bool {
        matches!(self.0, TenantRepr::LocalDefault)
    }

    /// The tenant's name, or `None` for [`Self::local_default`].
    pub fn name(&self) -> Option<&str> {
        match &self.0 {
            TenantRepr::LocalDefault => None,
            TenantRepr::Named(name) => Some(name),
        }
    }
}

impl fmt::Debug for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            TenantRepr::LocalDefault => f.write_str("TenantId(<local default>)"),
            TenantRepr::Named(name) => f.debug_tuple("TenantId").field(name).finish(),
        }
    }
}

/// The opaque, immutable identifier of a graph.
///
/// The registry generates it ([`GraphId::generate`]): `g_` followed by a
/// lowercase, hyphenated UUID v4 (decision Q6 of ADR 0015), for example
/// `g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90`. The default graph has the
/// reserved identifier `default`, which is also the `graph_id` of the
/// existing import request. Identifiers are never reused within a process.
/// Callers must not parse or order them.
///
/// # Examples
///
/// ```
/// use knotrel_runtime::GraphId;
///
/// let id = GraphId::generate()?;
/// assert!(id.as_str().starts_with("g_"));
/// assert_eq!(GraphId::parse(id.as_str())?, id);
/// assert!(GraphId::default_graph().is_default());
/// assert!(GraphId::parse("g_not-a-uuid").is_err());
/// # Ok::<(), knotrel_runtime::IdError>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct GraphId(Arc<str>);

impl GraphId {
    /// The reserved identifier of the default graph.
    pub const DEFAULT: &'static str = "default";

    /// Length of a generated identifier: `g_` plus 36 UUID characters.
    const GENERATED_LEN: usize = 2 + 36;

    /// The identifier of the default graph, [`Self::DEFAULT`].
    pub fn default_graph() -> Self {
        Self(Arc::from(Self::DEFAULT))
    }

    /// Generates a fresh identifier from 122 random bits of the operating
    /// system's random source.
    ///
    /// # Errors
    ///
    /// [`IdError::Entropy`] if the random source fails.
    pub fn generate() -> Result<Self, IdError> {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes).map_err(|_| IdError::Entropy)?;
        // RFC 9562, section 5.4: version 4 and the RFC variant.
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let mut text = String::with_capacity(Self::GENERATED_LEN);
        text.push_str("g_");
        for (index, byte) in bytes.iter().enumerate() {
            if matches!(index, 4 | 6 | 8 | 10) {
                text.push('-');
            }
            text.push(char::from(HEX[usize::from(byte >> 4)]));
            text.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        Ok(Self(text.into()))
    }

    /// Parses an identifier received from a client.
    ///
    /// Accepts [`Self::DEFAULT`] and the generated format only.
    ///
    /// # Errors
    ///
    /// [`IdError::InvalidGraphId`] for anything else.
    pub fn parse(text: &str) -> Result<Self, IdError> {
        if text == Self::DEFAULT || is_generated_format(text) {
            Ok(Self(text.into()))
        } else {
            Err(IdError::InvalidGraphId)
        }
    }

    /// The identifier as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether this is the default graph's identifier.
    pub fn is_default(&self) -> bool {
        &*self.0 == Self::DEFAULT
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// `g_xxxxxxxx-xxxx-4xxx-[89ab]xxx-xxxxxxxxxxxx` with lowercase hex digits.
fn is_generated_format(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() != GraphId::GENERATED_LEN || !text.starts_with("g_") {
        return false;
    }
    let uuid = &bytes[2..];
    uuid.iter().enumerate().all(|(index, &byte)| match index {
        8 | 13 | 18 | 23 => byte == b'-',
        14 => byte == b'4',
        19 => matches!(byte, b'8' | b'9' | b'a' | b'b'),
        _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
    })
}

impl fmt::Debug for GraphId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("GraphId").field(&&*self.0).finish()
    }
}

impl fmt::Display for GraphId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_ids_are_distinct_and_well_formed() {
        let ids: std::collections::HashSet<_> =
            (0..1000).map(|_| GraphId::generate().unwrap()).collect();
        assert_eq!(ids.len(), 1000);
        for id in ids {
            assert!(is_generated_format(id.as_str()), "{id}");
            assert!(!id.is_default());
        }
    }

    #[test]
    fn parse_rejects_near_misses() {
        let good = "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90";
        assert!(GraphId::parse(good).is_ok());
        for bad in [
            "",
            "Default",
            "g_0B9F3C52-7A41-4E8D-9C6F-2D1E5A7B8C90",
            "g_0b9f3c52-7a41-1e8d-9c6f-2d1e5a7b8c90",
            "g_0b9f3c52-7a41-4e8d-7c6f-2d1e5a7b8c90",
            "g_0b9f3c527a414e8d9c6f2d1e5a7b8c90",
            "x_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90",
            "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c9",
        ] {
            assert_eq!(GraphId::parse(bad), Err(IdError::InvalidGraphId), "{bad}");
        }
    }

    #[test]
    fn tenant_names_are_bounded() {
        assert_eq!(TenantId::new(""), Err(IdError::Empty));
        assert_eq!(
            TenantId::new("a".repeat(TenantId::MAX_LEN + 1)),
            Err(IdError::TooLong)
        );
        assert_eq!(TenantId::new("a\nb"), Err(IdError::ControlCharacter));
        assert!(TenantId::new("a".repeat(TenantId::MAX_LEN)).is_ok());
        assert!(TenantId::local_default().is_local_default());
        assert_eq!(TenantId::local_default().name(), None);
        assert_ne!(TenantId::new("default").unwrap(), TenantId::local_default());
    }
}
