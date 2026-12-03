//! The descriptive record of a graph: who sees it as what, not what it holds.

use std::collections::BTreeMap;
use std::fmt;

/// The descriptive record of one graph: creation time, record revision,
/// resolved engine and mode tokens, optional name, description and
/// environment, and bounded string metadata.
///
/// The record is not graph content: it never affects connectivity, admission
/// or authorization. Every value is validated against the bounds below when
/// the record is built or changed, so a record held by the runtime is always
/// within them. The bounds fit the snapshot format of `knotrel-storage`
/// (at most 32 metadata pairs of keys ≤ 64 bytes and values ≤ 256 bytes):
/// the 16 user entries and the reserved descriptive fields always fit.
///
/// The `revision` starts at 1 and increases by one with every change that
/// alters the record ([`Self::apply`]); a patch that changes nothing keeps
/// it. It is the revision of the record only, unrelated to the graph's
/// [`StateVersion`](crate::StateVersion).
///
/// Metadata must not hold secrets: it is returned to every principal that
/// may read the graph.
///
/// # Examples
///
/// ```
/// use knotrel_runtime::{GraphRecord, RecordPatch};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut patch = RecordPatch {
///     name: Some(Some("billing".into())),
///     ..RecordPatch::default()
/// };
/// patch.metadata.insert("team".into(), Some("payments".into()));
/// let mut record = GraphRecord::new(1_764_000_000)
///     .with_engine("compact-bfs")?
///     .with_patch(&patch)?;
/// assert_eq!(record.revision(), 1);
/// assert_eq!(record.name(), Some("billing"));
///
/// let rename = RecordPatch {
///     name: Some(Some("ledger".into())),
///     ..RecordPatch::default()
/// };
/// assert!(record.apply(&rename)?);
/// assert_eq!(record.revision(), 2);
/// assert!(!record.apply(&rename)?); // nothing changed, same revision
/// assert_eq!(record.revision(), 2);
///
/// let mut reserved = RecordPatch::default();
/// reserved.metadata.insert("knotrel.owner".into(), Some("x".into()));
/// assert!(record.apply(&reserved).is_err());
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphRecord {
    created_at: u64,
    revision: u64,
    engine: Option<String>,
    mode: Option<String>,
    persistence: Option<String>,
    name: Option<String>,
    description: Option<String>,
    environment: Option<String>,
    metadata: BTreeMap<String, String>,
}

impl GraphRecord {
    /// Maximum number of metadata entries.
    pub const MAX_METADATA_ENTRIES: usize = 16;
    /// Maximum length of a metadata key, in bytes.
    pub const MAX_METADATA_KEY_BYTES: usize = 64;
    /// Maximum length of a metadata value, in bytes.
    pub const MAX_METADATA_VALUE_BYTES: usize = 256;
    /// Maximum total length of all metadata keys and values, in bytes.
    pub const MAX_METADATA_BYTES: usize = 4096;
    /// Maximum length of the name, in bytes.
    pub const MAX_NAME_BYTES: usize = 128;
    /// Maximum length of the description, in bytes.
    pub const MAX_DESCRIPTION_BYTES: usize = 256;
    /// Maximum length of the environment, in bytes.
    pub const MAX_ENVIRONMENT_BYTES: usize = 32;
    /// Maximum length of an engine or mode token, in bytes.
    pub const MAX_TOKEN_BYTES: usize = 32;
    /// Metadata keys with this prefix are reserved for Knotrel and refused.
    pub const RESERVED_PREFIX: &'static str = "knotrel.";

    /// An empty record created at `created_at` (seconds since the Unix
    /// epoch), revision 1, with no engine, mode or descriptive fields.
    pub fn new(created_at: u64) -> Self {
        Self {
            created_at,
            revision: 1,
            engine: None,
            mode: None,
            persistence: None,
            name: None,
            description: None,
            environment: None,
            metadata: BTreeMap::new(),
        }
    }

    /// Sets the engine token (`[a-z0-9_-]`, 1–32 bytes), such as `compact-bfs`.
    ///
    /// # Errors
    ///
    /// [`RecordError::Token`] if the token breaks that grammar.
    pub fn with_engine(mut self, engine: impl Into<String>) -> Result<Self, RecordError> {
        self.engine = Some(token(engine.into())?);
        Ok(self)
    }

    /// Sets the mode token (`[a-z0-9_-]`, 1–32 bytes), such as `standalone`.
    ///
    /// # Errors
    ///
    /// [`RecordError::Token`] if the token breaks that grammar.
    pub fn with_mode(mut self, mode: impl Into<String>) -> Result<Self, RecordError> {
        self.mode = Some(token(mode.into())?);
        Ok(self)
    }

    /// Sets the record revision, for a record restored from the persistent
    /// catalog at its recorded revision. New records start at revision 1.
    ///
    /// ```
    /// use knotrel_runtime::GraphRecord;
    /// use std::num::NonZeroU64;
    ///
    /// let record = GraphRecord::new(0).with_revision(NonZeroU64::new(7).unwrap());
    /// assert_eq!(record.revision(), 7);
    /// ```
    pub fn with_revision(mut self, revision: std::num::NonZeroU64) -> Self {
        self.revision = revision.get();
        self
    }

    /// Sets the persistence token (`[a-z0-9_-]`, 1–32 bytes): `none`,
    /// `snapshot` or `wal`. Unset means `none`.
    ///
    /// # Errors
    ///
    /// [`RecordError::Token`] if the token breaks that grammar.
    pub fn with_persistence(mut self, persistence: impl Into<String>) -> Result<Self, RecordError> {
        self.persistence = Some(token(persistence.into())?);
        Ok(self)
    }

    /// Sets the mode and persistence tokens of a catalogued kind, which
    /// are constants that satisfy the token grammar.
    pub(crate) fn with_kind_tokens(
        mut self,
        mode: &'static str,
        persistence: &'static str,
    ) -> Self {
        debug_assert!(token(mode.to_owned()).is_ok() && token(persistence.to_owned()).is_ok());
        self.mode = Some(mode.to_owned());
        self.persistence = Some(persistence.to_owned());
        self
    }

    /// Applies `patch` as the record's initial descriptive fields, keeping
    /// the revision. Use [`Self::apply`] for later changes.
    ///
    /// # Errors
    ///
    /// The [`RecordError`] of the first field that breaks its bound; the
    /// record is consumed either way.
    pub fn with_patch(self, patch: &RecordPatch) -> Result<Self, RecordError> {
        self.merged(patch)
    }

    /// Applies `patch`; returns whether the record changed. A change
    /// increments the revision. On error the record is left unchanged.
    ///
    /// # Errors
    ///
    /// The [`RecordError`] of the first field that breaks its bound, or
    /// [`RecordError::RevisionExhausted`] if the revision is `u64::MAX`.
    pub fn apply(&mut self, patch: &RecordPatch) -> Result<bool, RecordError> {
        let mut next = self.merged(patch)?;
        if next == *self {
            return Ok(false);
        }
        next.revision = self
            .revision
            .checked_add(1)
            .ok_or(RecordError::RevisionExhausted)?;
        *self = next;
        Ok(true)
    }

    /// Creation time in seconds since the Unix epoch.
    pub fn created_at(&self) -> u64 {
        self.created_at
    }

    /// The record revision, starting at 1.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// The resolved engine token, if recorded.
    pub fn engine(&self) -> Option<&str> {
        self.engine.as_deref()
    }

    /// The resolved mode token, if recorded.
    pub fn mode(&self) -> Option<&str> {
        self.mode.as_deref()
    }

    /// The persistence token, if recorded.
    pub fn persistence(&self) -> Option<&str> {
        self.persistence.as_deref()
    }

    /// The name, if set.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The description, if set.
    pub fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    /// The environment label, if set. Descriptive only: it grants nothing.
    pub fn environment(&self) -> Option<&str> {
        self.environment.as_deref()
    }

    /// The metadata, in ascending key order.
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    /// The record with `patch` merged in and every bound checked. O(entries
    /// × key length) for the metadata merge and checks; at most 16 entries.
    fn merged(&self, patch: &RecordPatch) -> Result<Self, RecordError> {
        let mut next = self.clone();
        if let Some(name) = &patch.name {
            next.name = text(name.clone(), Self::MAX_NAME_BYTES, RecordError::Name)?;
        }
        if let Some(description) = &patch.description {
            next.description = text(
                description.clone(),
                Self::MAX_DESCRIPTION_BYTES,
                RecordError::Description,
            )?;
        }
        if let Some(environment) = &patch.environment {
            next.environment = match environment {
                None => None,
                Some(value) if is_environment(value) => Some(value.clone()),
                Some(_) => return Err(RecordError::Environment),
            };
        }
        if patch.clear_metadata {
            next.metadata.clear();
        }
        for (key, value) in &patch.metadata {
            if key.starts_with(Self::RESERVED_PREFIX) {
                return Err(RecordError::ReservedKey);
            }
            if !is_metadata_key(key) {
                return Err(RecordError::MetadataKey);
            }
            match value {
                None => {
                    next.metadata.remove(key);
                }
                Some(value) => {
                    if value.len() > Self::MAX_METADATA_VALUE_BYTES || has_control(value) {
                        return Err(RecordError::MetadataValue);
                    }
                    next.metadata.insert(key.clone(), value.clone());
                }
            }
        }
        if next.metadata.len() > Self::MAX_METADATA_ENTRIES {
            return Err(RecordError::TooManyEntries);
        }
        let total: usize = next
            .metadata
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        if total > Self::MAX_METADATA_BYTES {
            return Err(RecordError::MetadataTooLarge);
        }
        Ok(next)
    }
}

/// A change to the descriptive fields of a [`GraphRecord`], with JSON Merge
/// Patch semantics (RFC 7396): `None` leaves a field alone, `Some(None)`
/// removes it, `Some(Some(value))` sets it. Metadata entries map to `None`
/// to remove the key or `Some(value)` to set it. Engine, mode, creation time
/// and revision are not patchable.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordPatch {
    /// The name: UTF-8 without control characters, at most
    /// [`GraphRecord::MAX_NAME_BYTES`] bytes.
    pub name: Option<Option<String>>,
    /// The description: UTF-8 without control characters, at most
    /// [`GraphRecord::MAX_DESCRIPTION_BYTES`] bytes.
    pub description: Option<Option<String>>,
    /// The environment label: `[a-z0-9][a-z0-9-]*`, at most
    /// [`GraphRecord::MAX_ENVIRONMENT_BYTES`] bytes.
    pub environment: Option<Option<String>>,
    /// Metadata changes. Keys are `[a-z0-9][a-z0-9._-]*`, at most
    /// [`GraphRecord::MAX_METADATA_KEY_BYTES`] bytes, never starting with
    /// [`GraphRecord::RESERVED_PREFIX`]; values are UTF-8 without control
    /// characters, at most [`GraphRecord::MAX_METADATA_VALUE_BYTES`] bytes.
    pub metadata: BTreeMap<String, Option<String>>,
    /// Removes every metadata entry before [`Self::metadata`] is applied
    /// (a merge patch of `"metadata": null`).
    pub clear_metadata: bool,
}

impl RecordPatch {
    /// Whether the patch names no field at all.
    pub fn is_empty(&self) -> bool {
        self.name.is_none()
            && self.description.is_none()
            && self.environment.is_none()
            && self.metadata.is_empty()
            && !self.clear_metadata
    }
}

/// Why a [`GraphRecord`] or [`RecordPatch`] was refused. [`fmt::Display`]
/// names the rule, never the offending value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecordError {
    /// The name is too long or contains a control character.
    Name,
    /// The description is too long or contains a control character.
    Description,
    /// The environment breaks its grammar.
    Environment,
    /// A metadata key breaks its grammar or length.
    MetadataKey,
    /// A metadata key starts with the reserved prefix `knotrel.`.
    ReservedKey,
    /// A metadata value is too long or contains a control character.
    MetadataValue,
    /// More than [`GraphRecord::MAX_METADATA_ENTRIES`] entries.
    TooManyEntries,
    /// Keys and values together exceed [`GraphRecord::MAX_METADATA_BYTES`].
    MetadataTooLarge,
    /// An engine or mode token breaks its grammar.
    Token,
    /// The revision cannot be incremented further.
    RevisionExhausted,
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Name => "name must be at most 128 bytes without control characters",
            Self::Description => "description must be at most 256 bytes without control characters",
            Self::Environment => "environment must match [a-z0-9][a-z0-9-]* (at most 32 bytes)",
            Self::MetadataKey => "metadata keys must match [a-z0-9][a-z0-9._-]* (at most 64 bytes)",
            Self::ReservedKey => "metadata keys starting with 'knotrel.' are reserved",
            Self::MetadataValue => {
                "metadata values must be at most 256 bytes without control characters"
            }
            Self::TooManyEntries => "metadata holds at most 16 entries",
            Self::MetadataTooLarge => "metadata keys and values total at most 4096 bytes",
            Self::Token => "engine and mode tokens must match [a-z0-9_-] (1 to 32 bytes)",
            Self::RevisionExhausted => "the record revision is exhausted",
        })
    }
}

impl std::error::Error for RecordError {}

fn has_control(value: &str) -> bool {
    value.chars().any(char::is_control)
}

/// An optional free-text field: `None` clears, otherwise bounded and free of
/// control characters.
fn text(
    value: Option<String>,
    max: usize,
    error: RecordError,
) -> Result<Option<String>, RecordError> {
    match value {
        Some(value) if value.len() > max || has_control(&value) => Err(error),
        value => Ok(value),
    }
}

fn token(value: String) -> Result<String, RecordError> {
    let valid = !value.is_empty()
        && value.len() <= GraphRecord::MAX_TOKEN_BYTES
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if valid {
        Ok(value)
    } else {
        Err(RecordError::Token)
    }
}

fn starts_alnum(bytes: &[u8]) -> bool {
    bytes
        .first()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn is_environment(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() <= GraphRecord::MAX_ENVIRONMENT_BYTES
        && starts_alnum(bytes)
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_metadata_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    bytes.len() <= GraphRecord::MAX_METADATA_KEY_BYTES
        && starts_alnum(bytes)
        && bytes.iter().all(|&b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(key: &str, value: &str) -> RecordPatch {
        let mut patch = RecordPatch::default();
        patch.metadata.insert(key.into(), Some(value.into()));
        patch
    }

    #[test]
    fn bounds_are_enforced() {
        let record = GraphRecord::new(0);
        let long_key = "k".repeat(65);
        assert_eq!(
            record.clone().with_patch(&set(&long_key, "v")),
            Err(RecordError::MetadataKey)
        );
        assert!(
            record
                .clone()
                .with_patch(&set(&"k".repeat(64), "v"))
                .is_ok()
        );
        assert_eq!(
            record.clone().with_patch(&set("Upper", "v")),
            Err(RecordError::MetadataKey)
        );
        assert_eq!(
            record.clone().with_patch(&set("k", &"v".repeat(257))),
            Err(RecordError::MetadataValue)
        );
        assert_eq!(
            record.clone().with_patch(&set("k", "line\nbreak")),
            Err(RecordError::MetadataValue)
        );
        let mut many = RecordPatch::default();
        for index in 0..17 {
            many.metadata.insert(format!("k{index}"), Some("v".into()));
        }
        assert_eq!(
            record.clone().with_patch(&many),
            Err(RecordError::TooManyEntries)
        );
        let mut large = RecordPatch::default();
        for index in 0..16 {
            large
                .metadata
                .insert(format!("k{index:02}"), Some("v".repeat(256)));
        }
        assert_eq!(
            record.clone().with_patch(&large),
            Err(RecordError::MetadataTooLarge)
        );
        let env = RecordPatch {
            environment: Some(Some("-staging".into())),
            ..RecordPatch::default()
        };
        assert_eq!(
            record.clone().with_patch(&env),
            Err(RecordError::Environment)
        );
        let name = RecordPatch {
            name: Some(Some("n".repeat(129))),
            ..RecordPatch::default()
        };
        assert_eq!(record.clone().with_patch(&name), Err(RecordError::Name));
        let description = RecordPatch {
            description: Some(Some("tab\there".into())),
            ..RecordPatch::default()
        };
        assert_eq!(
            record.clone().with_patch(&description),
            Err(RecordError::Description)
        );
        assert_eq!(record.clone().with_engine(""), Err(RecordError::Token));
        assert_eq!(record.with_mode("Standalone"), Err(RecordError::Token));
    }

    #[test]
    fn merge_patch_sets_and_removes() {
        let mut record = GraphRecord::new(7)
            .with_mode("standalone")
            .unwrap()
            .with_patch(&set("a", "1"))
            .unwrap();
        let mut patch = set("b", "2");
        patch.metadata.insert("a".into(), None);
        patch.environment = Some(Some("prod".into()));
        assert!(record.apply(&patch).unwrap());
        assert_eq!(record.revision(), 2);
        assert_eq!(
            record.metadata().iter().collect::<Vec<_>>(),
            vec![(&"b".to_string(), &"2".to_string())]
        );
        let clear = RecordPatch {
            environment: Some(None),
            ..RecordPatch::default()
        };
        assert!(record.apply(&clear).unwrap());
        assert_eq!(record.environment(), None);
        assert_eq!(record.created_at(), 7);
        assert_eq!(record.mode(), Some("standalone"));
        assert!(RecordPatch::default().is_empty());
        assert!(!record.apply(&RecordPatch::default()).unwrap());
    }

    #[test]
    fn errors_name_rules_not_values() {
        for error in [
            RecordError::Name,
            RecordError::Description,
            RecordError::Environment,
            RecordError::MetadataKey,
            RecordError::ReservedKey,
            RecordError::MetadataValue,
            RecordError::TooManyEntries,
            RecordError::MetadataTooLarge,
            RecordError::Token,
            RecordError::RevisionExhausted,
        ] {
            assert!(!error.to_string().is_empty());
        }
    }

    #[test]
    fn exhausted_revision_is_refused() {
        let mut record = GraphRecord::new(0);
        record.revision = u64::MAX;
        assert_eq!(
            record.apply(&set("a", "1")),
            Err(RecordError::RevisionExhausted)
        );
        assert!(record.metadata().is_empty());
    }
}
