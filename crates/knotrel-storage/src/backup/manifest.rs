//! The backup manifest and its byte format, version 1.
//!
//! All integers are little-endian and fixed-width; there is no padding, so one
//! manifest always encodes to the same bytes.
//!
//! | Part | Content |
//! | --- | --- |
//! | Header (16 bytes) | magic `KNRLBKUP`, format version `u16`, flags `u16` (none defined), CRC-32C of these 12 bytes `u32` |
//! | Backup | backup ID (text), completion time `u64` (milliseconds since the Unix epoch), writer version (text) |
//! | Kind | `u8`: 1 durable graph, 2 `external/snapshot` graph |
//! | Graph record | graph ID (text), tenant ID (optional text), creation time `u64`, record revision `u64`, engine, authority, persistence, residency (texts holding tokens), name, description, environment (optional texts), metadata count `u16`, then key/value pairs (texts) in strictly ascending key order |
//! | Positions | checkpoint position `u64`, end position `u64` |
//! | Source (kind 2 only) | snapshot sequence `u64`, source ID, source epoch, source position (optional texts) |
//! | Files | count `u32`, then per file: role `u8` (1 checkpoint, 2 segment), path (text), the file's format version `u16`, length `u64`, SHA-256 (32 bytes), and for a segment its base and end position `u64` |
//! | Trailer (12 bytes) | total length `u64`, CRC-32C `u32` of every preceding byte |
//!
//! A text is a `u16` byte length followed by that many bytes of UTF-8. An
//! optional value is a presence byte (0 or 1) followed by the value when
//! present. Every undefined flag bit, unknown kind or role, and presence byte
//! other than 0 and 1 is rejected, and every length is checked against its
//! bound before anything is allocated.

use std::collections::BTreeMap;
use std::fmt;

use crate::backup::error::BackupError;
use crate::backup::sha256::{DIGEST_LEN, Sha256, sha256, to_hex};
use crate::catalog::CatalogGraph;
use crate::crc::crc32c;
use crate::image::{
    MAX_METADATA_ENTRIES, MAX_TEXT_BYTES, Violation, check_metadata_key, check_text, check_token,
};

/// The manifest format version written by this build. A reader accepts
/// exactly the versions it knows (ADR 0021, decision 7).
pub const MANIFEST_FORMAT_VERSION: u16 = 1;

/// Name of the manifest file in a backup set. It is published last; a set
/// without it is incomplete.
pub const MANIFEST_FILE: &str = "MANIFEST";

/// Path of the checkpoint (or snapshot) copy in a backup set.
pub const CHECKPOINT_FILE: &str = "checkpoint";

/// Directory of the segment copies in a backup set.
pub const SEGMENTS_DIR: &str = "segments";

/// Name of the informative digest list in `sha256sum` format.
pub const SHA256SUMS_FILE: &str = "SHA256SUMS";

/// Maximum number of files a manifest lists: one checkpoint and the
/// segments.
pub const MAX_BACKUP_FILES: usize = 65_536;

/// Maximum length in bytes of a backup ID.
pub const MAX_BACKUP_ID_BYTES: usize = 128;

/// Maximum size of an encoded manifest. A manifest with
/// [`MAX_BACKUP_FILES`] files and every text at its bound stays well below
/// it, so a reader can refuse a larger file before reading it.
pub const MAX_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;

/// Magic bytes at the start of every manifest.
const MAGIC: [u8; 8] = *b"KNRLBKUP";
/// Length of the fixed header.
const HEADER_LEN: usize = 16;
/// Length of the trailer.
const TRAILER_LEN: usize = 12;
/// Digits of the zero-padded base position in a segment's file name.
const POSITION_DIGITS: usize = 20;
/// Extension of a segment copy.
const SEGMENT_SUFFIX: &str = ".wal";

/// Authority and persistence tokens of a durable graph.
const DURABLE_TOKENS: (&str, &str) = ("knotrel", "wal");
/// Authority and persistence tokens of an `external/snapshot` graph.
const EXTERNAL_SNAPSHOT_TOKENS: (&str, &str) = ("external", "snapshot");

/// What kind of graph a backup holds (ADR 0021, decision 1, B1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BackupKind {
    /// A durable graph (`knotrel/wal`): a checkpoint at the checkpoint
    /// position and the log segments up to the end position. Restoring it
    /// rebuilds exactly the state at the end position.
    Durable,
    /// An `external/snapshot` graph: its published snapshot and no segment.
    /// The restored graph becomes ready only after the feeder's barrier.
    ExternalSnapshot,
}

impl BackupKind {
    /// The byte that encodes this kind.
    fn code(self) -> u8 {
        match self {
            Self::Durable => 1,
            Self::ExternalSnapshot => 2,
        }
    }

    /// The authority and persistence tokens a graph of this kind has.
    pub(crate) fn tokens(self) -> (&'static str, &'static str) {
        match self {
            Self::Durable => DURABLE_TOKENS,
            Self::ExternalSnapshot => EXTERNAL_SNAPSHOT_TOKENS,
        }
    }
}

/// The graph's catalog record as it was when the backup was taken.
///
/// These are the manifest's own fields, not the catalog's encoding, so a
/// manifest stays readable when the catalog format changes. A restore into a
/// new identity takes everything here except the `GraphId`, the creation
/// time and the revision (ADR 0021, decision 5).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct BackupGraphRecord {
    /// The source graph's `GraphId`, 1 to [`MAX_TEXT_BYTES`] bytes.
    pub graph_id: String,
    /// The owning tenant: `None` for the runtime's local default tenant, or a
    /// named tenant, 1 to [`MAX_TEXT_BYTES`] bytes. Only a principal of this
    /// tenant may restore the backup.
    pub tenant_id: Option<String>,
    /// Creation time of the source graph, in milliseconds since the Unix
    /// epoch.
    pub created_at_ms: u64,
    /// Record revision when the backup was taken.
    pub revision: u64,
    /// Engine token (for example `compact-bfs`).
    pub engine: String,
    /// Authority token; must match the backup's [`BackupKind`].
    pub authority: String,
    /// Persistence token; must match the backup's [`BackupKind`].
    pub persistence: String,
    /// Residency token (ADR 0020).
    pub residency: String,
    /// Optional name, at most [`MAX_TEXT_BYTES`] bytes.
    pub name: Option<String>,
    /// Optional description, at most [`MAX_TEXT_BYTES`] bytes.
    pub description: Option<String>,
    /// Optional environment, at most [`MAX_TEXT_BYTES`] bytes.
    pub environment: Option<String>,
    /// Metadata: at most [`MAX_METADATA_ENTRIES`] entries, keys of 1 to
    /// [`crate::MAX_METADATA_KEY_BYTES`] bytes, values of at most
    /// [`MAX_TEXT_BYTES`] bytes. Encoded in key order.
    pub metadata: BTreeMap<String, String>,
}

impl From<&CatalogGraph> for BackupGraphRecord {
    /// The record of a catalogued graph, for a backup of it. The lifecycle
    /// state is not kept: only an `active` graph is backed up.
    fn from(graph: &CatalogGraph) -> Self {
        Self {
            graph_id: graph.graph_id.clone(),
            tenant_id: graph.tenant_id.clone(),
            created_at_ms: graph.created_at_ms,
            revision: graph.revision,
            engine: graph.engine.clone(),
            authority: graph.authority.clone(),
            persistence: graph.persistence.clone(),
            residency: graph.residency.clone(),
            name: graph.name.clone(),
            description: graph.description.clone(),
            environment: graph.environment.clone(),
            metadata: graph.metadata.clone(),
        }
    }
}

/// What identifies the snapshot of an `external/snapshot` backup and the
/// source position it records (ADR 0021, decision 1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct SourceReference {
    /// Sequence number of the snapshot in the graph's snapshot store.
    pub snapshot_sequence: u64,
    /// Source identity recorded in the snapshot, at most [`MAX_TEXT_BYTES`]
    /// bytes.
    pub source_id: Option<String>,
    /// Source epoch recorded in the snapshot, at most [`MAX_TEXT_BYTES`]
    /// bytes.
    pub source_epoch: Option<String>,
    /// Applied source position recorded in the snapshot, at most
    /// [`MAX_TEXT_BYTES`] bytes. The feeder resumes after it.
    pub source_position: Option<String>,
}

/// A SHA-256 digest of a backup file.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Sha256Digest([u8; DIGEST_LEN]);

impl Sha256Digest {
    /// The digest of `bytes`.
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self(sha256(bytes))
    }

    /// A digest from its 32 bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; DIGEST_LEN]) -> Self {
        Self(bytes)
    }

    /// The digest's 32 bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; DIGEST_LEN] {
        &self.0
    }

    /// Lower-case hexadecimal, as `sha256sum` prints it.
    #[must_use]
    pub fn to_hex(&self) -> String {
        to_hex(&self.0)
    }
}

impl fmt::Debug for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256Digest({})", self.to_hex())
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// Incremental SHA-256 over a file being copied into a backup set.
///
/// # Example
///
/// ```
/// use knotrel_storage::backup::{FileDigester, Sha256Digest};
///
/// let mut digester = FileDigester::new();
/// digester.update(b"ab");
/// digester.update(b"c");
/// assert_eq!(digester.finish(), Sha256Digest::of(b"abc"));
/// ```
#[derive(Debug, Clone, Default)]
pub struct FileDigester(Sha256);

impl FileDigester {
    /// A digester over no bytes yet.
    #[must_use]
    pub fn new() -> Self {
        Self(Sha256::new())
    }

    /// Absorbs the next bytes of the file.
    pub fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    /// The digest of every byte absorbed.
    #[must_use]
    pub fn finish(self) -> Sha256Digest {
        Sha256Digest(self.0.finish())
    }
}

/// What a file of a backup set holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileRole {
    /// The copy of the checkpoint (durable graph) or snapshot
    /// (`external/snapshot` graph), at path [`CHECKPOINT_FILE`].
    Checkpoint,
    /// The copy of a log segment, at the path
    /// [`BackupManifest::segment_path`] gives for `base`. It holds the
    /// contiguous log records after `base` up to `end`, as
    /// [`wal::SegmentInfo`](crate::wal::SegmentInfo) does.
    Segment {
        /// The position before the segment's first record.
        base: u64,
        /// The position after its last record, greater than `base`: a
        /// segment copy holds at least one record.
        end: u64,
    },
}

impl FileRole {
    /// The `(base, end)` positions of a segment copy, `None` for the
    /// checkpoint.
    pub(crate) fn segment(self) -> Option<(u64, u64)> {
        match self {
            Self::Segment { base, end } => Some((base, end)),
            Self::Checkpoint => None,
        }
    }
}

/// One file of a backup set, as the manifest records it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BackupFile {
    /// What the file holds.
    pub role: FileRole,
    /// The file's path relative to the backup set, `/`-separated. It must
    /// be the canonical path of its role, so it never leaves the set.
    pub path: String,
    /// The format version written in the file's own header.
    pub format_version: u16,
    /// The file's length in bytes.
    pub length: u64,
    /// The SHA-256 digest of the file's bytes.
    pub sha256: Sha256Digest,
}

/// The manifest of a backup set (ADR 0021, decision 1).
///
/// It lists everything a restore needs and is published last: a backup set
/// without a published, valid manifest does not exist.
///
/// # Rules
///
/// [`validate`](Self::validate) checks, and [`encode`](Self::encode) and
/// [`decode`](Self::decode) enforce:
///
/// - the backup ID is a valid [backup ID](crate::backup::check_backup_id);
/// - every text and token is within its bound, and the record's authority and
///   persistence match the kind;
/// - exactly one checkpoint file, first, at [`CHECKPOINT_FILE`];
/// - every segment at its canonical path, with `base < end`;
/// - [`BackupKind::Durable`]: `checkpoint_position <= end_position`, the
///   first segment's base is `checkpoint_position`, each one's base is the
///   previous one's end, the last ends exactly at `end_position`,
///   and there is none when the two positions are equal; no source
///   reference;
/// - [`BackupKind::ExternalSnapshot`]: no segment, equal positions, and a
///   source reference.
///
/// # Example
///
/// ```
/// use knotrel_storage::backup::{
///     BackupFile, BackupGraphRecord, BackupKind, BackupManifest, FileRole, Sha256Digest,
/// };
///
/// let checkpoint = b"checkpoint bytes";
/// let segment = b"segment bytes";
/// let manifest = BackupManifest {
///     backup_id: "b-1".into(),
///     completed_at_ms: 1_764_633_600_000,
///     writer_version: "1.4.0".into(),
///     kind: BackupKind::Durable,
///     record: BackupGraphRecord {
///         graph_id: "g_1".into(),
///         engine: "compact-bfs".into(),
///         authority: "knotrel".into(),
///         persistence: "wal".into(),
///         residency: "resident".into(),
///         ..BackupGraphRecord::default()
///     },
///     checkpoint_position: 10,
///     end_position: 12,
///     source: None,
///     files: vec![
///         BackupFile {
///             role: FileRole::Checkpoint,
///             path: "checkpoint".into(),
///             format_version: 2,
///             length: checkpoint.len() as u64,
///             sha256: Sha256Digest::of(checkpoint),
///         },
///         BackupFile {
///             role: FileRole::Segment { base: 10, end: 12 },
///             path: BackupManifest::segment_path(10),
///             format_version: 1,
///             length: segment.len() as u64,
///             sha256: Sha256Digest::of(segment),
///         },
///     ],
/// };
/// let bytes = manifest.encode()?;
/// assert_eq!(BackupManifest::decode(&bytes)?, manifest);
/// # Ok::<(), knotrel_storage::backup::BackupError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BackupManifest {
    /// The backup's ID, also the name of its directory.
    pub backup_id: String,
    /// When the backup completed, in milliseconds since the Unix epoch.
    /// Reported as the time of the last backup (ADR 0021, decision 8).
    pub completed_at_ms: u64,
    /// Version of the Knotrel release that wrote the backup, at most
    /// [`MAX_TEXT_BYTES`] bytes (for example `1.4.0`).
    pub writer_version: String,
    /// What kind of graph the backup holds.
    pub kind: BackupKind,
    /// The graph's catalog record.
    pub record: BackupGraphRecord,
    /// The commit position C of the checkpoint copy.
    pub checkpoint_position: u64,
    /// The end position E: restoring the backup yields exactly the graph at
    /// this position.
    pub end_position: u64,
    /// For [`BackupKind::ExternalSnapshot`], what identifies the snapshot and
    /// its source position; `None` otherwise.
    pub source: Option<SourceReference>,
    /// The files of the set: the checkpoint first, then the segments in
    /// position order.
    pub files: Vec<BackupFile>,
}

impl BackupManifest {
    /// The canonical path of the copy of the segment with base position
    /// `base`: `segments/` followed by the position in 20 zero-padded digits
    /// and `.wal`.
    #[must_use]
    pub fn segment_path(base: u64) -> String {
        format!("{SEGMENTS_DIR}/{base:0POSITION_DIGITS$}{SEGMENT_SUFFIX}")
    }

    /// Checks every rule listed on the type. `O(files + size of the texts)`.
    ///
    /// # Errors
    ///
    /// [`BackupError::InvalidManifest`] naming the first rule broken.
    pub fn validate(&self) -> Result<(), BackupError> {
        self.check().map_err(BackupError::InvalidManifest)
    }

    /// Encodes the manifest. The result is deterministic.
    ///
    /// # Errors
    ///
    /// [`BackupError::InvalidManifest`] if the manifest breaks a rule; nothing
    /// is returned then.
    pub fn encode(&self) -> Result<Vec<u8>, BackupError> {
        self.validate()?;
        let mut out = Writer::default();
        out.bytes(&MAGIC);
        out.u16(MANIFEST_FORMAT_VERSION);
        out.u16(0);
        let header_crc = crc32c(&out.0);
        out.u32(header_crc);

        out.text(&self.backup_id);
        out.u64(self.completed_at_ms);
        out.text(&self.writer_version);
        out.u8(self.kind.code());

        let record = &self.record;
        out.text(&record.graph_id);
        out.opt_text(record.tenant_id.as_deref());
        out.u64(record.created_at_ms);
        out.u64(record.revision);
        out.text(&record.engine);
        out.text(&record.authority);
        out.text(&record.persistence);
        out.text(&record.residency);
        out.opt_text(record.name.as_deref());
        out.opt_text(record.description.as_deref());
        out.opt_text(record.environment.as_deref());
        // Bounded by MAX_METADATA_ENTRIES (checked by `validate`).
        out.u16(record.metadata.len() as u16);
        for (key, value) in &record.metadata {
            out.text(key);
            out.text(value);
        }

        out.u64(self.checkpoint_position);
        out.u64(self.end_position);
        if let Some(source) = &self.source {
            out.u64(source.snapshot_sequence);
            out.opt_text(source.source_id.as_deref());
            out.opt_text(source.source_epoch.as_deref());
            out.opt_text(source.source_position.as_deref());
        }

        // Bounded by MAX_BACKUP_FILES (checked by `validate`).
        out.u32(self.files.len() as u32);
        for file in &self.files {
            match file.role {
                FileRole::Checkpoint => out.u8(1),
                FileRole::Segment { .. } => out.u8(2),
            }
            out.text(&file.path);
            out.u16(file.format_version);
            out.u64(file.length);
            out.bytes(file.sha256.as_bytes());
            if let FileRole::Segment { base, end } = file.role {
                out.u64(base);
                out.u64(end);
            }
        }

        let total = (out.0.len() + TRAILER_LEN) as u64;
        out.u64(total);
        let crc = crc32c(&out.0);
        out.u32(crc);
        Ok(out.0)
    }

    /// Decodes and checks a manifest.
    ///
    /// Checks run in this order: size bound, header (magic, header checksum),
    /// version, flags, trailer (length and checksum of the whole), then the
    /// fields with their bounds, then every rule listed on the type.
    ///
    /// # Errors
    ///
    /// - [`BackupError::UnsupportedVersion`] for a version this build does not
    ///   read;
    /// - [`BackupError::CorruptManifest`] for anything else that is wrong.
    pub fn decode(bytes: &[u8]) -> Result<Self, BackupError> {
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(BackupError::corrupt("larger than the manifest size bound"));
        }
        if bytes.len() < HEADER_LEN + TRAILER_LEN {
            return Err(BackupError::corrupt("truncated"));
        }
        if bytes[..8] != MAGIC {
            return Err(BackupError::corrupt("not a backup manifest (bad magic)"));
        }
        let header_crc = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
        if crc32c(&bytes[..12]) != header_crc {
            return Err(BackupError::corrupt("header checksum mismatch"));
        }
        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if !crate::formats::Format::BackupManifest.reads(version) {
            return Err(BackupError::UnsupportedVersion {
                found: version,
                supported: MANIFEST_FORMAT_VERSION,
            });
        }
        if u16::from_le_bytes([bytes[10], bytes[11]]) != 0 {
            return Err(BackupError::corrupt("unknown header flags"));
        }
        let body_end = bytes.len() - TRAILER_LEN;
        let mut length = [0; 8];
        length.copy_from_slice(&bytes[body_end..body_end + 8]);
        if u64::from_le_bytes(length) != bytes.len() as u64 {
            return Err(BackupError::corrupt("length mismatch"));
        }
        let mut crc = [0; 4];
        crc.copy_from_slice(&bytes[body_end + 8..]);
        if crc32c(&bytes[..body_end + 8]) != u32::from_le_bytes(crc) {
            return Err(BackupError::corrupt("checksum mismatch"));
        }

        let mut input = Reader {
            bytes: &bytes[HEADER_LEN..body_end],
        };
        let backup_id = input.text("backup ID")?;
        let completed_at_ms = input.u64()?;
        let writer_version = input.text("writer version")?;
        let kind = match input.u8()? {
            1 => BackupKind::Durable,
            2 => BackupKind::ExternalSnapshot,
            _ => return Err(BackupError::corrupt("unknown backup kind")),
        };

        let graph_id = input.text("graph ID")?;
        let tenant_id = input.opt_text("tenant ID")?;
        let created_at_ms = input.u64()?;
        let revision = input.u64()?;
        let engine = input.text("engine")?;
        let authority = input.text("authority")?;
        let persistence = input.text("persistence")?;
        let residency = input.text("residency")?;
        let name = input.opt_text("name")?;
        let description = input.opt_text("description")?;
        let environment = input.opt_text("environment")?;
        let entries = usize::from(input.u16()?);
        if entries > MAX_METADATA_ENTRIES {
            return Err(BackupError::corrupt("too many metadata entries"));
        }
        let mut metadata = BTreeMap::new();
        let mut previous: Option<String> = None;
        for _ in 0..entries {
            let key = input.text("metadata key")?;
            let value = input.text("metadata value")?;
            if previous.as_ref().is_some_and(|p| *p >= key) {
                return Err(BackupError::corrupt("metadata keys out of order"));
            }
            previous = Some(key.clone());
            metadata.insert(key, value);
        }
        let record = BackupGraphRecord {
            graph_id,
            tenant_id,
            created_at_ms,
            revision,
            engine,
            authority,
            persistence,
            residency,
            name,
            description,
            environment,
            metadata,
        };

        let checkpoint_position = input.u64()?;
        let end_position = input.u64()?;
        let source = match kind {
            BackupKind::Durable => None,
            BackupKind::ExternalSnapshot => Some(SourceReference {
                snapshot_sequence: input.u64()?,
                source_id: input.opt_text("source ID")?,
                source_epoch: input.opt_text("source epoch")?,
                source_position: input.opt_text("source position")?,
            }),
        };

        let count = input.u32()? as usize;
        if count > MAX_BACKUP_FILES {
            return Err(BackupError::corrupt("too many files"));
        }
        // Each file takes at least 45 bytes, so a corrupt count cannot make
        // this reserve more than the manifest holds.
        let mut files = Vec::with_capacity(count.min(input.bytes.len() / 45));
        for _ in 0..count {
            let role_code = input.u8()?;
            let path = input.text("file path")?;
            let format_version = input.u16()?;
            let length = input.u64()?;
            let mut digest = [0; DIGEST_LEN];
            digest.copy_from_slice(input.take(DIGEST_LEN)?);
            let role = match role_code {
                1 => FileRole::Checkpoint,
                2 => FileRole::Segment {
                    base: input.u64()?,
                    end: input.u64()?,
                },
                _ => return Err(BackupError::corrupt("unknown file role")),
            };
            files.push(BackupFile {
                role,
                path,
                format_version,
                length,
                sha256: Sha256Digest(digest),
            });
        }
        if !input.bytes.is_empty() {
            return Err(BackupError::corrupt("trailing bytes before the trailer"));
        }

        let manifest = Self {
            backup_id,
            completed_at_ms,
            writer_version,
            kind,
            record,
            checkpoint_position,
            end_position,
            source,
            files,
        };
        manifest.check().map_err(BackupError::CorruptManifest)?;
        Ok(manifest)
    }

    /// The `sha256sum` listing of the set's files, one `<hex>  <path>` line
    /// per file in manifest order. Written next to the manifest so a copy can
    /// be checked with `sha256sum -c` without Knotrel; informative only, the
    /// manifest stays the authority.
    #[must_use]
    pub fn sha256sums(&self) -> String {
        let mut text = String::new();
        for file in &self.files {
            text.push_str(&file.sha256.to_hex());
            text.push_str("  ");
            text.push_str(&file.path);
            text.push('\n');
        }
        text
    }

    /// The rules of the type, with a reason for the first one broken.
    fn check(&self) -> Result<(), String> {
        let violation = |v: Violation| match v {
            Violation::TooLong(field) => format!("{field} exceeds its bound"),
            Violation::Syntax(field) => format!("{field} has invalid syntax"),
        };
        crate::backup::check_backup_id(&self.backup_id)
            .map_err(|_| "invalid backup ID".to_owned())?;
        check_text("writer version", &self.writer_version).map_err(violation)?;
        let record = &self.record;
        if record.graph_id.is_empty() {
            return Err("graph ID is empty".into());
        }
        check_text("graph ID", &record.graph_id).map_err(violation)?;
        if let Some(tenant) = &record.tenant_id {
            if tenant.is_empty() {
                return Err("tenant ID is empty".into());
            }
            check_text("tenant ID", tenant).map_err(violation)?;
        }
        check_token("engine", &record.engine).map_err(violation)?;
        check_token("authority", &record.authority).map_err(violation)?;
        check_token("persistence", &record.persistence).map_err(violation)?;
        check_token("residency", &record.residency).map_err(violation)?;
        for (field, value) in [
            ("name", &record.name),
            ("description", &record.description),
            ("environment", &record.environment),
        ] {
            if let Some(value) = value {
                check_text(field, value).map_err(violation)?;
            }
        }
        if record.metadata.len() > MAX_METADATA_ENTRIES {
            return Err("too many metadata entries".into());
        }
        for (key, value) in &record.metadata {
            check_metadata_key(key).map_err(violation)?;
            check_text("metadata value", value).map_err(violation)?;
        }
        if (record.authority.as_str(), record.persistence.as_str()) != self.kind.tokens() {
            return Err("authority and persistence do not match the backup kind".into());
        }

        if self.files.len() > MAX_BACKUP_FILES {
            return Err("too many files".into());
        }
        let Some((first_file, segments)) = self.files.split_first() else {
            return Err("no checkpoint file".into());
        };
        if first_file.role != FileRole::Checkpoint || first_file.path != CHECKPOINT_FILE {
            return Err("the first file is not the checkpoint".into());
        }

        match self.kind {
            BackupKind::Durable => {
                if self.source.is_some() {
                    return Err("a durable backup has no source reference".into());
                }
                if self.checkpoint_position > self.end_position {
                    return Err("checkpoint position is after the end position".into());
                }
                let mut expected = self.checkpoint_position;
                for file in segments {
                    let FileRole::Segment { base, end } = file.role else {
                        return Err("more than one checkpoint file".into());
                    };
                    if file.path != Self::segment_path(base) {
                        return Err("segment path is not canonical".into());
                    }
                    if base >= end {
                        return Err("segment does not end after its base".into());
                    }
                    if base != expected {
                        return Err("segments are not contiguous".into());
                    }
                    expected = end;
                }
                if expected != self.end_position {
                    return Err("segments do not end at the end position".into());
                }
            }
            BackupKind::ExternalSnapshot => {
                if self.source.is_none() {
                    return Err("an external/snapshot backup needs a source reference".into());
                }
                if !segments.is_empty() {
                    return Err("an external/snapshot backup has no segments".into());
                }
                if self.checkpoint_position != self.end_position {
                    return Err("an external/snapshot backup ends at its snapshot".into());
                }
            }
        }
        if let Some(source) = &self.source {
            for (field, value) in [
                ("source ID", &source.source_id),
                ("source epoch", &source.source_epoch),
                ("source position", &source.source_position),
            ] {
                if let Some(value) = value {
                    check_text(field, value).map_err(violation)?;
                }
            }
        }
        Ok(())
    }
}

/// Little-endian encoder into a byte vector.
#[derive(Default)]
struct Writer(Vec<u8>);

impl Writer {
    fn bytes(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }

    fn u8(&mut self, value: u8) {
        self.0.push(value);
    }

    fn u16(&mut self, value: u16) {
        self.bytes(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.bytes(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes(&value.to_le_bytes());
    }

    /// A text; its length was checked against a bound below `u16::MAX`.
    fn text(&mut self, value: &str) {
        self.u16(value.len() as u16);
        self.bytes(value.as_bytes());
    }

    fn opt_text(&mut self, value: Option<&str>) {
        match value {
            None => self.u8(0),
            Some(value) => {
                self.u8(1);
                self.text(value);
            }
        }
    }
}

/// Little-endian decoder over the manifest body.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], BackupError> {
        if self.bytes.len() < len {
            return Err(BackupError::corrupt("truncated"));
        }
        let (head, rest) = self.bytes.split_at(len);
        self.bytes = rest;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8, BackupError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, BackupError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Result<u32, BackupError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, BackupError> {
        let mut b = [0; 8];
        b.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(b))
    }

    /// A text of at most [`MAX_TEXT_BYTES`] bytes (checked before it is
    /// copied).
    fn text(&mut self, field: &str) -> Result<String, BackupError> {
        let len = usize::from(self.u16()?);
        if len > MAX_TEXT_BYTES {
            return Err(BackupError::corrupt(format!("{field} exceeds its bound")));
        }
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| BackupError::corrupt(format!("{field} is not UTF-8")))
    }

    fn opt_text(&mut self, field: &str) -> Result<Option<String>, BackupError> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.text(field).map(Some),
            _ => Err(BackupError::corrupt("invalid presence byte")),
        }
    }
}
