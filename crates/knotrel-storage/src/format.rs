//! The snapshot byte format, versions 1 and 2.
//!
//! All integers are little-endian and fixed-width; there is no padding and no
//! timestamp, so one logical image always encodes to the same bytes.
//! Version 1 is the plain snapshot (written by 1.3 and still written for
//! plain snapshots); version 2 is a checkpoint, which adds a checkpoint
//! section after the progress. Every reader accepts both.
//!
//! | Part | Content |
//! | --- | --- |
//! | Header (16 bytes) | magic `KNRLSNAP`, format version `u16`, flags `u16` (none defined), CRC-32C of these 12 bytes `u32` |
//! | Identity | store key (`u16` length + bytes), tenant ID (optional text; absent for the local default tenant), graph ID (text), metadata count `u16`, then key/value pairs (texts) in strictly ascending key order |
//! | Configuration | engine, authority, persistence (texts holding tokens), `max_nodes` and `max_edges` (optional `u64`), configuration flags `u8` (bit 0: topology lifecycle) |
//! | Progress | generation `u64`, revision (text, canonical decimal), source ID, source epoch, source position (optional texts), delivery sequence `u64` |
//! | Checkpoint (version 2 only) | commit position `u64`, window capacity `u32` (at least 1), entry count `u32` (at most the capacity), then per entry in strictly ascending commit position: key (text, 1 to 256 bytes), request digest (`u16` length + 1 to 64 bytes), commit position `u64` (at most the checkpoint's), outcomes (`u32` length + bytes, at most 16 MiB); keys distinct |
//! | Counts | node count `u64`, edge count `u64` |
//! | Nodes | per node: ID `u64`, flags `u8` (bit 0: active); IDs strictly ascending |
//! | Edges | per edge: low `u64`, high `u64`, flags `u8` (bit 0: enabled); `low < high`, pairs strictly ascending, endpoints among the nodes |
//! | Trailer (12 bytes) | total file length `u64`, CRC-32C `u32` of every preceding byte |
//!
//! An optional value is a presence byte (0 or 1) followed by the value when
//! present. Every undefined flag bit and every presence or boolean byte other
//! than 0 and 1 is rejected.

use std::io::{self, Read, Write};

use crate::checkpoint::{CHECKPOINT_FORMAT_VERSION, CheckpointState};
use crate::crc::{Crc32c, crc32c};
use crate::error::{CorruptKind, IoOp, Limit, StoreError};
use crate::formats::Format;
use crate::id_set::IdSet;
use crate::image::{
    EdgeRecord, GraphConfig, GraphIdentity, ImageHeader, ImageSink, ImageSource,
    MAX_METADATA_ENTRIES, MAX_METADATA_KEY_BYTES, MAX_TEXT_BYTES, MAX_TOKEN_BYTES, NodeRecord,
    SourceProgress, Violation, check_decimal, check_metadata_key, check_token, validate_header,
};
use crate::wal::{
    CommitPosition, IdempotencyWindow, MAX_IDEMPOTENCY_KEY_BYTES, MAX_OUTCOMES_BYTES,
    MAX_REQUEST_DIGEST_BYTES, WindowEntry,
};

/// The format version of a plain snapshot, written by [`encode`]. A reader
/// accepts exactly the versions it knows (this one and
/// [`CHECKPOINT_FORMAT_VERSION`]); migration is forward-only.
pub const FORMAT_VERSION: u16 = 1;

/// Magic bytes at the start of every snapshot.
pub(crate) const MAGIC: [u8; 8] = *b"KNRLSNAP";
/// Length of the fixed header.
pub(crate) const HEADER_LEN: u64 = 16;
/// Length of the trailer.
pub(crate) const TRAILER_LEN: u64 = 12;
/// Length of one node record.
const NODE_RECORD_LEN: u64 = 9;
/// Length of one edge record.
const EDGE_RECORD_LEN: u64 = 17;
/// Node flag: active.
const NODE_ACTIVE: u8 = 1;
/// Edge flag: enabled.
const EDGE_ENABLED: u8 = 1;
/// Configuration flag: topology lifecycle.
const CONFIG_TOPOLOGY_LIFECYCLE: u8 = 1;
/// Smallest encoded window entry: 1-byte key, 1-byte digest, position, empty
/// outcomes.
const MIN_WINDOW_ENTRY_LEN: u64 = 2 + 1 + 2 + 1 + 8 + 4;

/// Limits a restore enforces on the counts a snapshot declares, before any
/// node or edge reaches the sink.
///
/// Independently of these limits, declared counts must match the file length
/// exactly, so a corrupt count can never make a sink reserve more than the
/// file holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ImageLimits {
    /// Maximum number of nodes, `None` for no limit.
    pub max_nodes: Option<u64>,
    /// Maximum number of edges, `None` for no limit.
    pub max_edges: Option<u64>,
}

/// Writes snapshot bytes while computing their checksum and length.
struct Encoder<W> {
    writer: W,
    crc: Crc32c,
    len: u64,
}

impl<W: Write> Encoder<W> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        self.writer
            .write_all(bytes)
            .map_err(|e| StoreError::io(IoOp::Write, &e))?;
        self.crc.update(bytes);
        self.len += bytes.len() as u64;
        Ok(())
    }

    fn put_u8(&mut self, value: u8) -> Result<(), StoreError> {
        self.put(&[value])
    }

    fn put_u16(&mut self, value: u16) -> Result<(), StoreError> {
        self.put(&value.to_le_bytes())
    }

    fn put_u64(&mut self, value: u64) -> Result<(), StoreError> {
        self.put(&value.to_le_bytes())
    }

    /// Writes a length-prefixed byte string. Every field is bounded by at most
    /// [`MAX_TEXT_BYTES`] (or [`MAX_IDEMPOTENCY_KEY_BYTES`]), checked by
    /// `validate_header` and `validate_checkpoint`, so the length fits.
    fn put_bytes(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        debug_assert!(bytes.len() <= MAX_TEXT_BYTES.max(MAX_IDEMPOTENCY_KEY_BYTES));
        self.put_u16(bytes.len() as u16)?;
        self.put(bytes)
    }

    fn put_opt_text(&mut self, value: Option<&str>) -> Result<(), StoreError> {
        match value {
            None => self.put_u8(0),
            Some(text) => {
                self.put_u8(1)?;
                self.put_bytes(text.as_bytes())
            }
        }
    }

    fn put_opt_u64(&mut self, value: Option<u64>) -> Result<(), StoreError> {
        match value {
            None => self.put_u8(0),
            Some(number) => {
                self.put_u8(1)?;
                self.put_u64(number)
            }
        }
    }
}

/// Encodes the image produced by `source` into `writer` and returns the
/// number of bytes written.
///
/// The bytes are a pure function of the logical image. Memory: the header
/// plus one `u64` per node, kept to check edge endpoints; nodes and edges are
/// streamed. Time: `O(V + E log V)` for `V` nodes and `E` edges.
///
/// `writer` is flushed at the end but not synced; durable publication is the
/// store's job ([`LocalStore`](crate::LocalStore)).
///
/// # Errors
///
/// - [`StoreError::InvalidImage`] if the source breaks a format rule;
/// - [`StoreError::Cancelled`] or [`StoreError::Rejected`] if the source stops;
/// - [`StoreError::Io`] with [`IoOp::Write`] if writing fails.
///
/// After an error the bytes written so far are not a valid snapshot.
pub fn encode<W: Write>(source: &mut dyn ImageSource, writer: W) -> Result<u64, StoreError> {
    encode_with(source, None, writer)
}

/// Encodes a plain snapshot (format version 1) or, with `checkpoint`, a
/// checkpoint (format version 2).
pub(crate) fn encode_with<W: Write>(
    source: &mut dyn ImageSource,
    checkpoint: Option<&CheckpointState>,
    writer: W,
) -> Result<u64, StoreError> {
    let header = source.header()?;
    validate_header(&header).map_err(Violation::into_invalid_image)?;
    if let Some(state) = checkpoint {
        validate_checkpoint(state)?;
    }
    let version = if checkpoint.is_some() {
        CHECKPOINT_FORMAT_VERSION
    } else {
        FORMAT_VERSION
    };
    let mut out = Encoder {
        writer,
        crc: Crc32c::new(),
        len: 0,
    };

    let mut fixed = [0u8; 12];
    fixed[..8].copy_from_slice(&MAGIC);
    fixed[8..10].copy_from_slice(&version.to_le_bytes());
    fixed[10..12].copy_from_slice(&0u16.to_le_bytes());
    out.put(&fixed)?;
    out.put(&crc32c(&fixed).to_le_bytes())?;

    let identity = &header.identity;
    out.put_bytes(&identity.store_key)?;
    out.put_opt_text(identity.tenant_id.as_deref())?;
    out.put_bytes(identity.graph_id.as_bytes())?;
    // Bounded by MAX_METADATA_ENTRIES, checked by validate_header.
    out.put_u16(identity.metadata.len() as u16)?;
    for (key, value) in &identity.metadata {
        out.put_bytes(key.as_bytes())?;
        out.put_bytes(value.as_bytes())?;
    }

    let config = &header.config;
    out.put_bytes(config.engine.as_bytes())?;
    out.put_bytes(config.authority.as_bytes())?;
    out.put_bytes(config.persistence.as_bytes())?;
    out.put_opt_u64(config.max_nodes)?;
    out.put_opt_u64(config.max_edges)?;
    out.put_u8(if config.topology_lifecycle {
        CONFIG_TOPOLOGY_LIFECYCLE
    } else {
        0
    })?;

    let progress = &header.progress;
    out.put_u64(progress.generation)?;
    out.put_bytes(progress.revision.as_bytes())?;
    out.put_opt_text(progress.source_id.as_deref())?;
    out.put_opt_text(progress.source_epoch.as_deref())?;
    out.put_opt_text(progress.source_position.as_deref())?;
    out.put_u64(progress.delivery_sequence)?;

    if let Some(state) = checkpoint {
        out.put_u64(state.position.get())?;
        // Both bounded by validate_checkpoint.
        out.put(&(state.window.capacity() as u32).to_le_bytes())?;
        out.put(&(state.window.len() as u32).to_le_bytes())?;
        for entry in state.window.iter() {
            out.put_bytes(entry.key.as_bytes())?;
            out.put_bytes(&entry.request_digest)?;
            out.put_u64(entry.position.get())?;
            out.put(&(entry.outcomes.len() as u32).to_le_bytes())?;
            out.put(&entry.outcomes)?;
        }
    }

    out.put_u64(header.node_count)?;
    out.put_u64(header.edge_count)?;

    let mut ids: Vec<u64> = Vec::new();
    for _ in 0..header.node_count {
        let Some(node) = source.next_node()? else {
            return Err(StoreError::InvalidImage(
                "fewer nodes than node_count".into(),
            ));
        };
        if ids.last().is_some_and(|&last| node.id <= last) {
            return Err(StoreError::InvalidImage(
                "nodes not strictly ascending".into(),
            ));
        }
        ids.push(node.id);
        let mut record = [0u8; NODE_RECORD_LEN as usize];
        record[..8].copy_from_slice(&node.id.to_le_bytes());
        record[8] = if node.active { NODE_ACTIVE } else { 0 };
        out.put(&record)?;
    }
    if source.next_node()?.is_some() {
        return Err(StoreError::InvalidImage(
            "more nodes than node_count".into(),
        ));
    }

    let known = IdSet::new(ids);
    let mut previous: Option<(u64, u64)> = None;
    for _ in 0..header.edge_count {
        let Some(edge) = source.next_edge()? else {
            return Err(StoreError::InvalidImage(
                "fewer edges than edge_count".into(),
            ));
        };
        if edge.low >= edge.high {
            return Err(StoreError::InvalidImage("edge not canonical".into()));
        }
        if previous.is_some_and(|last| (edge.low, edge.high) <= last) {
            return Err(StoreError::InvalidImage(
                "edges not strictly ascending".into(),
            ));
        }
        previous = Some((edge.low, edge.high));
        if !known.contains(edge.low) || !known.contains(edge.high) {
            return Err(StoreError::InvalidImage(
                "edge endpoint is not a node".into(),
            ));
        }
        let mut record = [0u8; EDGE_RECORD_LEN as usize];
        record[..8].copy_from_slice(&edge.low.to_le_bytes());
        record[8..16].copy_from_slice(&edge.high.to_le_bytes());
        record[16] = if edge.enabled { EDGE_ENABLED } else { 0 };
        out.put(&record)?;
    }
    if source.next_edge()?.is_some() {
        return Err(StoreError::InvalidImage(
            "more edges than edge_count".into(),
        ));
    }

    let total = out.len + TRAILER_LEN;
    out.put_u64(total)?;
    let checksum = out.crc.value();
    out.put(&checksum.to_le_bytes())?;
    out.writer
        .flush()
        .map_err(|e| StoreError::io(IoOp::Write, &e))?;
    Ok(out.len)
}

/// Checks a checkpoint state before encoding: the window fits the format and
/// no entry is after the checkpoint's position. Key, digest and outcome
/// bounds and the commit order hold by construction of the window.
fn validate_checkpoint(state: &CheckpointState) -> Result<(), StoreError> {
    if u32::try_from(state.window.capacity()).is_err() {
        return Err(StoreError::InvalidImage(
            "idempotency window capacity exceeds the format".into(),
        ));
    }
    if state
        .window
        .iter()
        .any(|entry| entry.position > state.position)
    {
        return Err(StoreError::InvalidImage(
            "idempotency window entry after the checkpoint position".into(),
        ));
    }
    Ok(())
}

/// Reads snapshot bytes, bounded by the declared file length, while computing
/// their checksum.
struct Decoder<R> {
    reader: R,
    crc: Crc32c,
    pos: u64,
    len: u64,
}

impl<R: Read> Decoder<R> {
    /// Reads exactly `buf.len()` bytes; never reads past the file length.
    fn take(&mut self, buf: &mut [u8]) -> Result<(), StoreError> {
        let end = self.pos.checked_add(buf.len() as u64);
        if end.is_none_or(|end| end > self.len) {
            return Err(StoreError::Corrupt(CorruptKind::Truncated));
        }
        self.reader.read_exact(buf).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                StoreError::Corrupt(CorruptKind::Truncated)
            } else {
                StoreError::io(IoOp::Read, &e)
            }
        })?;
        self.crc.update(buf);
        self.pos += buf.len() as u64;
        Ok(())
    }

    fn u8(&mut self) -> Result<u8, StoreError> {
        let mut buf = [0u8; 1];
        self.take(&mut buf)?;
        Ok(buf[0])
    }

    fn u16(&mut self) -> Result<u16, StoreError> {
        let mut buf = [0u8; 2];
        self.take(&mut buf)?;
        Ok(u16::from_le_bytes(buf))
    }

    fn u64(&mut self) -> Result<u64, StoreError> {
        let mut buf = [0u8; 8];
        self.take(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }

    fn u32(&mut self) -> Result<u32, StoreError> {
        let mut buf = [0u8; 4];
        self.take(&mut buf)?;
        Ok(u32::from_le_bytes(buf))
    }

    /// Reads a byte string with a `u32` length of at most `bound` bytes; the
    /// length is checked against the bound and the file before allocating.
    fn long_bytes(&mut self, bound: usize) -> Result<Vec<u8>, StoreError> {
        let len = self.u32()? as usize;
        if len > bound {
            return Err(StoreError::Corrupt(CorruptKind::FieldTooLong));
        }
        if self.pos + len as u64 > self.len {
            return Err(StoreError::Corrupt(CorruptKind::Truncated));
        }
        let mut buf = vec![0u8; len];
        self.take(&mut buf)?;
        Ok(buf)
    }

    /// Reads the checkpoint section of a version 2 file.
    fn checkpoint(&mut self) -> Result<CheckpointState, StoreError> {
        let position = CommitPosition::new(self.u64()?);
        let capacity = self.u32()?;
        let count = self.u32()?;
        if capacity == 0 || count > capacity {
            return Err(StoreError::Corrupt(CorruptKind::InvalidValue));
        }
        let remaining = self.len - self.pos;
        if u64::from(count) * MIN_WINDOW_ENTRY_LEN > remaining {
            return Err(StoreError::Corrupt(CorruptKind::LengthMismatch));
        }
        let mut window = IdempotencyWindow::with_capacity(capacity as usize);
        for _ in 0..count {
            let key = self.text(MAX_IDEMPOTENCY_KEY_BYTES)?;
            let request_digest = self.bytes(MAX_REQUEST_DIGEST_BYTES)?;
            let entry_position = CommitPosition::new(self.u64()?);
            let outcomes = self.long_bytes(MAX_OUTCOMES_BYTES)?;
            if entry_position > position {
                return Err(StoreError::Corrupt(CorruptKind::OutOfOrder));
            }
            window
                .insert(WindowEntry {
                    key,
                    request_digest,
                    position: entry_position,
                    outcomes,
                })
                // Empty fields, a duplicate key or a position out of order.
                .map_err(|_| StoreError::Corrupt(CorruptKind::OutOfOrder))?;
        }
        Ok(CheckpointState { position, window })
    }

    fn presence(&mut self) -> Result<bool, StoreError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(StoreError::Corrupt(CorruptKind::InvalidValue)),
        }
    }

    /// Reads a length-prefixed byte string of at most `bound` bytes; the
    /// length is checked before allocating.
    fn bytes(&mut self, bound: usize) -> Result<Vec<u8>, StoreError> {
        let len = usize::from(self.u16()?);
        if len > bound {
            return Err(StoreError::Corrupt(CorruptKind::FieldTooLong));
        }
        if self.pos + len as u64 > self.len {
            return Err(StoreError::Corrupt(CorruptKind::Truncated));
        }
        let mut buf = vec![0u8; len];
        self.take(&mut buf)?;
        Ok(buf)
    }

    fn text(&mut self, bound: usize) -> Result<String, StoreError> {
        String::from_utf8(self.bytes(bound)?)
            .map_err(|_| StoreError::Corrupt(CorruptKind::InvalidText))
    }

    fn opt_text(&mut self) -> Result<Option<String>, StoreError> {
        if self.presence()? {
            self.text(MAX_TEXT_BYTES).map(Some)
        } else {
            Ok(None)
        }
    }

    fn opt_u64(&mut self) -> Result<Option<u64>, StoreError> {
        if self.presence()? {
            self.u64().map(Some)
        } else {
            Ok(None)
        }
    }

    fn token(&mut self) -> Result<String, StoreError> {
        let token = self.text(MAX_TOKEN_BYTES)?;
        check_token("token", &token).map_err(|_| StoreError::Corrupt(CorruptKind::InvalidText))?;
        Ok(token)
    }
}

/// The little-endian `u64` in the first 8 bytes of `bytes`.
fn le_u64(bytes: &[u8]) -> u64 {
    let mut array = [0u8; 8];
    array.copy_from_slice(&bytes[..8]);
    u64::from_le_bytes(array)
}

/// Checks the 16-byte header: magic, header checksum, version, flags, and
/// returns the version.
fn check_fixed_header(fixed: &[u8; HEADER_LEN as usize]) -> Result<u16, StoreError> {
    if fixed[..8] != MAGIC {
        return Err(StoreError::Corrupt(CorruptKind::BadMagic));
    }
    let stored = u32::from_le_bytes([fixed[12], fixed[13], fixed[14], fixed[15]]);
    if crc32c(&fixed[..12]) != stored {
        return Err(StoreError::Corrupt(CorruptKind::HeaderChecksum));
    }
    let version = u16::from_le_bytes([fixed[8], fixed[9]]);
    if !Format::Snapshot.reads(version) && !Format::Checkpoint.reads(version) {
        return Err(StoreError::UnsupportedVersion { found: version });
    }
    if u16::from_le_bytes([fixed[10], fixed[11]]) != 0 {
        return Err(StoreError::Corrupt(CorruptKind::UnknownFlags));
    }
    Ok(version)
}

/// Decodes a snapshot of `file_len` bytes from `reader` into `sink` and
/// returns its header. Accepts both format versions; the checkpoint section
/// of a version 2 file is verified and then ignored (see
/// [`decode_checkpoint`](crate::checkpoint::decode_checkpoint)).
///
/// Validation order: the fixed header first (magic, header checksum, version,
/// flags), so foreign or newer files fail before any body byte is read; then
/// every bounded field with its length checked before allocating; then the
/// declared counts against the exact remaining file length and `limits`,
/// before [`ImageSink::begin`]; then every record (order, canonical form,
/// known endpoints); last the trailer length and checksum, before
/// [`ImageSink::finish`]. The sink therefore never sees `finish` for corrupt
/// bytes, but may have received records before the error and must then be
/// discarded.
///
/// Memory: the header plus one `u64` per node read so far (to check edge
/// endpoints), never more than the file holds. Time: `O(V + E log V)`.
/// Bytes after `file_len` are not read.
///
/// # Errors
///
/// - [`StoreError::Corrupt`] for invalid bytes;
/// - [`StoreError::UnsupportedVersion`] for an unknown format version;
/// - [`StoreError::LimitExceeded`] if a count exceeds `limits`;
/// - [`StoreError::Cancelled`] or [`StoreError::Rejected`] if the sink stops;
/// - [`StoreError::Io`] with [`IoOp::Read`] if reading fails.
pub fn decode<R: Read>(
    reader: R,
    file_len: u64,
    limits: &ImageLimits,
    sink: &mut dyn ImageSink,
) -> Result<ImageHeader, StoreError> {
    decode_with(reader, file_len, limits, sink, &mut |_, _| Ok(())).map(|(header, _)| header)
}

/// A check run on the header and the checkpoint section before the sink
/// receives anything.
pub(crate) type PreCheck<'a> =
    dyn FnMut(&ImageHeader, Option<&CheckpointState>) -> Result<(), StoreError> + 'a;

/// [`decode`] that also returns the checkpoint section, if any, and runs
/// `check` before [`ImageSink::begin`].
pub(crate) fn decode_with<R: Read>(
    reader: R,
    file_len: u64,
    limits: &ImageLimits,
    sink: &mut dyn ImageSink,
    check: &mut PreCheck<'_>,
) -> Result<(ImageHeader, Option<CheckpointState>), StoreError> {
    let mut input = Decoder {
        reader,
        crc: Crc32c::new(),
        pos: 0,
        len: file_len,
    };
    let mut fixed = [0u8; HEADER_LEN as usize];
    input.take(&mut fixed)?;
    let version = check_fixed_header(&fixed)?;

    let store_key = input.bytes(MAX_TEXT_BYTES)?;
    let tenant_id = input.opt_text()?;
    let graph_id = input.text(MAX_TEXT_BYTES)?;
    let entries = usize::from(input.u16()?);
    if entries > MAX_METADATA_ENTRIES {
        return Err(StoreError::Corrupt(CorruptKind::FieldTooLong));
    }
    let mut metadata = std::collections::BTreeMap::new();
    let mut previous_key: Option<String> = None;
    for _ in 0..entries {
        let key = input.text(MAX_METADATA_KEY_BYTES)?;
        check_metadata_key(&key).map_err(|_| StoreError::Corrupt(CorruptKind::InvalidText))?;
        if previous_key.as_ref().is_some_and(|last| key <= *last) {
            return Err(StoreError::Corrupt(CorruptKind::OutOfOrder));
        }
        let value = input.text(MAX_TEXT_BYTES)?;
        previous_key = Some(key.clone());
        metadata.insert(key, value);
    }

    let engine = input.token()?;
    let authority = input.token()?;
    let persistence = input.token()?;
    let max_nodes = input.opt_u64()?;
    let max_edges = input.opt_u64()?;
    let config_flags = input.u8()?;
    if config_flags & !CONFIG_TOPOLOGY_LIFECYCLE != 0 {
        return Err(StoreError::Corrupt(CorruptKind::UnknownFlags));
    }

    let generation = input.u64()?;
    let revision = input.text(MAX_TEXT_BYTES)?;
    check_decimal("revision", &revision)
        .map_err(|_| StoreError::Corrupt(CorruptKind::InvalidText))?;
    let source_id = input.opt_text()?;
    let source_epoch = input.opt_text()?;
    let source_position = input.opt_text()?;
    let delivery_sequence = input.u64()?;

    let checkpoint = if version == CHECKPOINT_FORMAT_VERSION {
        Some(input.checkpoint()?)
    } else {
        None
    };

    let node_count = input.u64()?;
    let edge_count = input.u64()?;
    let needed = node_count
        .checked_mul(NODE_RECORD_LEN)
        .and_then(|nodes| {
            edge_count
                .checked_mul(EDGE_RECORD_LEN)
                .and_then(|edges| nodes.checked_add(edges))
        })
        .and_then(|records| records.checked_add(TRAILER_LEN));
    if needed != file_len.checked_sub(input.pos) {
        return Err(StoreError::Corrupt(CorruptKind::LengthMismatch));
    }
    for (what, limit, found) in [
        (Limit::Nodes, limits.max_nodes, node_count),
        (Limit::Edges, limits.max_edges, edge_count),
    ] {
        if let Some(limit) = limit.filter(|&limit| found > limit) {
            return Err(StoreError::LimitExceeded { what, limit, found });
        }
    }

    let header = ImageHeader {
        identity: GraphIdentity {
            store_key,
            tenant_id,
            graph_id,
            metadata,
        },
        config: GraphConfig {
            engine,
            authority,
            persistence,
            max_nodes,
            max_edges,
            topology_lifecycle: config_flags & CONFIG_TOPOLOGY_LIFECYCLE != 0,
        },
        progress: SourceProgress {
            generation,
            revision,
            source_id,
            source_epoch,
            source_position,
            delivery_sequence,
        },
        node_count,
        edge_count,
    };
    check(&header, checkpoint.as_ref())?;
    sink.begin(&header)?;

    // Grows only with records actually read, never from the declared count.
    let mut ids: Vec<u64> = Vec::new();
    for _ in 0..node_count {
        let mut record = [0u8; NODE_RECORD_LEN as usize];
        input.take(&mut record)?;
        let id = le_u64(&record[..8]);
        let flags = record[8];
        if flags & !NODE_ACTIVE != 0 {
            return Err(StoreError::Corrupt(CorruptKind::UnknownFlags));
        }
        if ids.last().is_some_and(|&last| id <= last) {
            return Err(StoreError::Corrupt(CorruptKind::OutOfOrder));
        }
        ids.push(id);
        sink.node(NodeRecord {
            id,
            active: flags & NODE_ACTIVE != 0,
        })?;
    }

    let known = IdSet::new(ids);
    let mut previous: Option<(u64, u64)> = None;
    for _ in 0..edge_count {
        let mut record = [0u8; EDGE_RECORD_LEN as usize];
        input.take(&mut record)?;
        let low = le_u64(&record[..8]);
        let high = le_u64(&record[8..16]);
        let flags = record[16];
        if flags & !EDGE_ENABLED != 0 {
            return Err(StoreError::Corrupt(CorruptKind::UnknownFlags));
        }
        if low >= high {
            return Err(StoreError::Corrupt(CorruptKind::NonCanonicalEdge));
        }
        if previous.is_some_and(|last| (low, high) <= last) {
            return Err(StoreError::Corrupt(CorruptKind::OutOfOrder));
        }
        previous = Some((low, high));
        if !known.contains(low) || !known.contains(high) {
            return Err(StoreError::Corrupt(CorruptKind::UnknownEndpoint));
        }
        sink.edge(EdgeRecord {
            low,
            high,
            enabled: flags & EDGE_ENABLED != 0,
        })?;
    }

    let declared_len = input.u64()?;
    let computed = input.crc.value();
    let mut stored = [0u8; 4];
    input.take(&mut stored)?;
    if declared_len != file_len {
        return Err(StoreError::Corrupt(CorruptKind::LengthMismatch));
    }
    if u32::from_le_bytes(stored) != computed {
        return Err(StoreError::Corrupt(CorruptKind::Checksum));
    }
    sink.finish()?;
    Ok((header, checkpoint))
}

/// A sink that discards records: verifies a snapshot without restoring it.
#[derive(Debug, Default)]
pub(crate) struct VerifySink;

impl ImageSink for VerifySink {
    fn begin(&mut self, _header: &ImageHeader) -> Result<(), crate::ImageError> {
        Ok(())
    }

    fn node(&mut self, _node: NodeRecord) -> Result<(), crate::ImageError> {
        Ok(())
    }

    fn edge(&mut self, _edge: EdgeRecord) -> Result<(), crate::ImageError> {
        Ok(())
    }

    fn finish(&mut self) -> Result<(), crate::ImageError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::image::LogicalImage;

    fn sample() -> Vec<u8> {
        let config = GraphConfig {
            engine: "compact-bfs".into(),
            authority: "external".into(),
            persistence: "snapshot".into(),
            ..GraphConfig::default()
        };
        let nodes = [1, 2, 3].map(|id| NodeRecord { id, active: true });
        let edges = EdgeRecord::new(1, 2, true);
        let image = LogicalImage::new(
            GraphIdentity::default(),
            config,
            SourceProgress::default(),
            nodes,
            edges,
        )
        .expect("valid image");
        let mut bytes = Vec::new();
        encode(&mut image.source(), &mut bytes).expect("encode");
        bytes
    }

    fn decode_bytes(bytes: &[u8]) -> Result<ImageHeader, StoreError> {
        decode(
            bytes,
            bytes.len() as u64,
            &ImageLimits::default(),
            &mut VerifySink,
        )
    }

    /// Rewrites the fixed header with a valid header checksum.
    fn patch_header(bytes: &mut [u8], version: u16, flags: u16) {
        bytes[8..10].copy_from_slice(&version.to_le_bytes());
        bytes[10..12].copy_from_slice(&flags.to_le_bytes());
        let crc = crc32c(&bytes[..12]);
        bytes[12..16].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn unknown_version_is_rejected_before_the_body() {
        let mut bytes = sample();
        patch_header(&mut bytes, 3, 0);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::UnsupportedVersion { found: 3 })
        );
        // Even with nothing after the header.
        assert_eq!(
            decode_bytes(&bytes[..HEADER_LEN as usize]),
            Err(StoreError::UnsupportedVersion { found: 3 })
        );
    }

    #[test]
    fn unknown_header_flags_are_rejected() {
        let mut bytes = sample();
        patch_header(&mut bytes, FORMAT_VERSION, 1);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::Corrupt(CorruptKind::UnknownFlags))
        );
    }

    /// Re-seals the trailer checksum after a deliberate body change, so the
    /// structural check (not the checksum) must catch it.
    fn reseal(bytes: &mut [u8]) {
        let end = bytes.len() - 4;
        let crc = crc32c(&bytes[..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn unknown_record_flags_are_rejected_even_with_a_valid_checksum() {
        let mut bytes = sample();
        let trailer = bytes.len() - TRAILER_LEN as usize;
        // Last edge flag byte, then last node flag byte.
        bytes[trailer - 1] = 0b10;
        reseal(&mut bytes);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::Corrupt(CorruptKind::UnknownFlags))
        );
        let mut bytes = sample();
        let node_flag = trailer - EDGE_RECORD_LEN as usize - 1;
        bytes[node_flag] = 0x80;
        reseal(&mut bytes);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::Corrupt(CorruptKind::UnknownFlags))
        );
    }

    #[test]
    fn structural_rules_hold_even_with_a_valid_checksum() {
        let trailer = sample().len() - TRAILER_LEN as usize;
        let edge = trailer - EDGE_RECORD_LEN as usize;
        // Swap the endpoints: not canonical.
        let mut bytes = sample();
        let (low, high) = (
            bytes[edge..edge + 8].to_vec(),
            bytes[edge + 8..edge + 16].to_vec(),
        );
        bytes[edge..edge + 8].copy_from_slice(&high);
        bytes[edge + 8..edge + 16].copy_from_slice(&low);
        reseal(&mut bytes);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::Corrupt(CorruptKind::NonCanonicalEdge))
        );
        // Endpoint 9 is not a node.
        let mut bytes = sample();
        bytes[edge + 8..edge + 16].copy_from_slice(&9u64.to_le_bytes());
        reseal(&mut bytes);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::Corrupt(CorruptKind::UnknownEndpoint))
        );
        // Node 3 becomes 2: duplicate, so out of order.
        let mut bytes = sample();
        let third = edge - NODE_RECORD_LEN as usize;
        bytes[third..third + 8].copy_from_slice(&2u64.to_le_bytes());
        reseal(&mut bytes);
        assert_eq!(
            decode_bytes(&bytes),
            Err(StoreError::Corrupt(CorruptKind::OutOfOrder))
        );
    }

    #[test]
    fn sample_decodes() {
        let header = decode_bytes(&sample()).expect("valid");
        assert_eq!((header.node_count, header.edge_count), (3, 1));
    }

    fn checkpoint_bytes(capacity: usize) -> (Vec<u8>, CheckpointState) {
        let config = GraphConfig {
            engine: "compact-bfs".into(),
            authority: "knotrel".into(),
            persistence: "wal".into(),
            ..GraphConfig::default()
        };
        let nodes = [1, 2].map(|id| NodeRecord { id, active: true });
        let image = LogicalImage::new(
            GraphIdentity::default(),
            config,
            SourceProgress::default(),
            nodes,
            None,
        )
        .expect("valid image");
        let mut window = IdempotencyWindow::with_capacity(capacity);
        for n in 1..=2u8 {
            window
                .insert(WindowEntry {
                    key: format!("kk{n}"),
                    request_digest: vec![7; 3],
                    position: CommitPosition::new(u64::from(n)),
                    outcomes: format!("out{n}").into_bytes(),
                })
                .expect("valid entry");
        }
        let state = CheckpointState {
            position: CommitPosition::new(5),
            window,
        };
        let mut bytes = Vec::new();
        crate::checkpoint::encode_checkpoint(&state, &mut image.source(), &mut bytes)
            .expect("encode");
        (bytes, state)
    }

    fn decode_state(bytes: &[u8]) -> Result<Option<CheckpointState>, StoreError> {
        crate::checkpoint::decode_checkpoint(
            bytes,
            bytes.len() as u64,
            &ImageLimits::default(),
            &mut VerifySink,
        )
        .map(|(_, state)| state)
    }

    /// The checkpoint section is bounded and checked even with a valid file
    /// checksum.
    #[test]
    fn checkpoint_sections_are_validated() {
        let (bytes, state) = checkpoint_bytes(4);
        assert_eq!(decode_state(&bytes), Ok(Some(state)));
        assert_eq!(decode_state(&sample()), Ok(None));
        let key = bytes
            .windows(5)
            .position(|w| w == b"\x03\x00kk1")
            .expect("first key");
        let (capacity, count) = (key - 8, key - 4);
        let outcomes = key + 5 + 5 + 8;
        let second_key = outcomes + 4 + 4 + 2;
        type Patch = Box<dyn Fn(&mut Vec<u8>)>;
        let put = |at: usize, value: u32| -> Patch {
            Box::new(move |b: &mut Vec<u8>| b[at..at + 4].copy_from_slice(&value.to_le_bytes()))
        };
        let cases: Vec<(Patch, CorruptKind)> = vec![
            (put(capacity, 0), CorruptKind::InvalidValue),
            (put(count, 5), CorruptKind::InvalidValue),
            (
                Box::new(move |b: &mut Vec<u8>| {
                    b[capacity..capacity + 4].copy_from_slice(&u32::MAX.to_le_bytes());
                    b[count..count + 4].copy_from_slice(&u32::MAX.to_le_bytes());
                }),
                CorruptKind::LengthMismatch,
            ),
            (put(outcomes, u32::MAX), CorruptKind::FieldTooLong),
            (put(outcomes, 1 << 20), CorruptKind::Truncated),
            (
                Box::new(move |b: &mut Vec<u8>| b[second_key + 2] = b'1'),
                CorruptKind::OutOfOrder,
            ),
            (
                Box::new(move |b: &mut Vec<u8>| {
                    b[key + 10..key + 18].copy_from_slice(&9u64.to_le_bytes());
                }),
                CorruptKind::OutOfOrder,
            ),
        ];
        for (index, (patch, kind)) in cases.into_iter().enumerate() {
            let mut damaged = bytes.clone();
            patch(&mut damaged);
            reseal(&mut damaged);
            assert_eq!(
                decode_state(&damaged),
                Err(StoreError::Corrupt(kind)),
                "case {index}"
            );
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_window_too_large_for_the_format_is_refused() {
        let state = CheckpointState {
            position: CommitPosition::new(1),
            window: IdempotencyWindow::with_capacity(usize::MAX),
        };
        let mut out = Vec::new();
        let image = LogicalImage::new(
            GraphIdentity::default(),
            GraphConfig {
                engine: "compact-bfs".into(),
                authority: "knotrel".into(),
                persistence: "wal".into(),
                ..GraphConfig::default()
            },
            SourceProgress::default(),
            [NodeRecord {
                id: 1,
                active: true,
            }],
            None,
        )
        .expect("valid image");
        assert!(matches!(
            crate::checkpoint::encode_checkpoint(&state, &mut image.source(), &mut out),
            Err(StoreError::InvalidImage(_))
        ));
    }
}
