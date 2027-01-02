//! The log segment byte format, versions 1 and 2.
//!
//! All integers are little-endian and fixed-width.
//!
//! | Part | Content |
//! | --- | --- |
//! | Header | magic `KNRLWAL\0`, format version `u16`, flags `u16` (none defined), base position `u64`, graph ID (`u16` length + 1 to 256 bytes of UTF-8), CRC-32C `u32` of every preceding header byte |
//! | Epoch, version 2 only | epoch `u64` of the record that ends at the base position (0 if it has none), CRC-32C `u32` of these eight bytes |
//! | Records | frames, one after the other, up to the end of the file |
//!
//! The epoch has a checksum of its own, after the part both versions share,
//! so a release that reads version 1 only still reports version 2 as
//! unsupported, not as damaged.
//!
//! A frame is a 16-byte frame header, body length `u32`, position after
//! `u64` and CRC-32C `u32` of the body length, the position and the body,
//! followed by the body:
//!
//! | Body field | Content |
//! | --- | --- |
//! | before | position before `u64` |
//! | flags | `u8`, bit 0: an idempotency stamp follows; bit 1, version 2 only: an epoch follows; other bits rejected |
//! | epoch | `u64`, greater than 0, if flagged |
//! | stamp | key (`u16` length + bytes) and request digest (`u16` length + bytes), if flagged |
//! | operations | `u32` length + bytes |
//! | outcomes | `u32` length + bytes |
//! | outcomes digest | CRC-32C `u32` of the outcomes |
//!
//! A frame header is read whole, then the body length is checked against
//! the bytes left in the file and against the store's record bound before
//! the body is allocated. A body larger than the bound is checksummed in
//! fixed-size pieces, so a bound lowered after a record was written reports
//! that record as too large instead of mistaking it for a torn tail.

use std::io::{self, Read};

use crate::crc::{Crc32c, crc32c};
use crate::error::{CorruptKind, IoOp};
use crate::image::MAX_TEXT_BYTES;

use super::{CommitPosition, IdempotencyStamp, LogRecord, WalError};

/// The log segment format version of a log without epochs.
pub const SEGMENT_FORMAT_VERSION: u16 = 1;
/// The log segment format version of a log whose records carry epochs
/// (ADR 0038 decision 3, ADR 0056 decision 6). New in 1.9.0. Written only
/// from the first record with an epoch on.
pub const EPOCH_SEGMENT_FORMAT_VERSION: u16 = 2;

/// Magic bytes at the start of every segment.
const MAGIC: [u8; 8] = *b"KNRLWAL\0";
/// Length of the header before the graph ID: magic, version, flags, base.
const FIXED_HEADER_LEN: usize = 8 + 2 + 2 + 8;
/// Length of a frame header.
pub(crate) const FRAME_HEADER_LEN: u64 = 16;
/// Body flag: an idempotency stamp follows.
const STAMP: u8 = 1;
/// Body flag: an epoch follows (version 2).
const EPOCH: u8 = 2;
/// Piece size used to checksum a body larger than the record bound.
const SKIP_CHUNK: usize = 64 * 1024;

/// The encoded segment header: in version 2 with the epoch at `base`, if
/// given, otherwise in version 1.
pub(crate) fn encode_header(base: CommitPosition, graph_id: &str, epoch: Option<u64>) -> Vec<u8> {
    let version = match epoch {
        None => SEGMENT_FORMAT_VERSION,
        Some(_) => EPOCH_SEGMENT_FORMAT_VERSION,
    };
    let mut out = Vec::with_capacity(FIXED_HEADER_LEN + 2 + graph_id.len() + 4 + 12);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&base.get().to_le_bytes());
    // Bounded by MAX_TEXT_BYTES, checked when the store is opened.
    out.extend_from_slice(&(graph_id.len() as u16).to_le_bytes());
    out.extend_from_slice(graph_id.as_bytes());
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    if let Some(epoch) = epoch {
        let epoch = epoch.to_le_bytes();
        out.extend_from_slice(&epoch);
        out.extend_from_slice(&crc32c(&epoch).to_le_bytes());
    }
    out
}

/// The length of the body of `record`.
pub(crate) fn body_len(record: &LogRecord) -> u64 {
    let stamp = record.idempotency.as_ref().map_or(0, |stamp| {
        2 + stamp.key.len() as u64 + 2 + stamp.request_digest.len() as u64
    });
    let epoch = if record.epoch > 0 { 8 } else { 0 };
    8 + 1
        + epoch
        + stamp
        + 4
        + record.operations.len() as u64
        + 4
        + record.outcomes.len() as u64
        + 4
}

/// The encoded frame of `record`, which must be valid and have a body of at
/// most `u32::MAX` bytes (both checked by the store before encoding).
pub(crate) fn encode_record(record: &LogRecord) -> Vec<u8> {
    let body = body_len(record);
    let mut out = Vec::with_capacity((FRAME_HEADER_LEN + body) as usize);
    out.extend_from_slice(&(body as u32).to_le_bytes());
    out.extend_from_slice(&record.after.get().to_le_bytes());
    out.extend_from_slice(&[0; 4]); // checksum, filled in below
    out.extend_from_slice(&record.before.get().to_le_bytes());
    let stamped = if record.idempotency.is_some() {
        STAMP
    } else {
        0
    };
    let tagged = if record.epoch > 0 { EPOCH } else { 0 };
    out.push(stamped | tagged);
    if record.epoch > 0 {
        out.extend_from_slice(&record.epoch.to_le_bytes());
    }
    if let Some(stamp) = &record.idempotency {
        // Both bounded by LogRecord::validate.
        out.extend_from_slice(&(stamp.key.len() as u16).to_le_bytes());
        out.extend_from_slice(stamp.key.as_bytes());
        out.extend_from_slice(&(stamp.request_digest.len() as u16).to_le_bytes());
        out.extend_from_slice(&stamp.request_digest);
    }
    out.extend_from_slice(&(record.operations.len() as u32).to_le_bytes());
    out.extend_from_slice(&record.operations);
    out.extend_from_slice(&(record.outcomes.len() as u32).to_le_bytes());
    out.extend_from_slice(&record.outcomes);
    out.extend_from_slice(&record.outcomes_digest().to_le_bytes());
    let mut crc = Crc32c::new();
    crc.update(&out[..12]);
    crc.update(&out[16..]);
    out[12..16].copy_from_slice(&crc.value().to_le_bytes());
    out
}

/// What [`SegmentReader::next`] found.
#[derive(Debug)]
pub(crate) enum Next {
    /// The end of the readable bytes, exactly at a frame boundary.
    End,
    /// A valid record, starting at `offset`.
    Record {
        /// The record.
        record: LogRecord,
        /// Its byte offset in the segment.
        offset: u64,
    },
    /// An incomplete frame or a frame whose checksum fails, at `offset`: the
    /// torn tail if this is the last segment, corruption otherwise.
    Torn {
        /// The byte offset of the invalid frame.
        offset: u64,
        /// Why it is invalid.
        kind: CorruptKind,
    },
}

/// Reads one segment, never past `len` bytes.
pub(crate) struct SegmentReader<R> {
    reader: R,
    pos: u64,
    len: u64,
    segment: CommitPosition,
    /// The epoch in the header, in version 2; set by [`Self::header`].
    epoch: Option<u64>,
    /// Whether the records may carry epochs: version 2.
    epochs: bool,
}

impl<R: Read> SegmentReader<R> {
    /// Reads the first `len` bytes of the segment named by `segment`.
    pub(crate) fn new(reader: R, len: u64, segment: CommitPosition) -> Self {
        Self {
            reader,
            pos: 0,
            len,
            segment,
            epoch: None,
            epochs: false,
        }
    }

    /// Reads on from byte `offset`, where `reader` stands and a frame starts,
    /// in a segment whose header was checked before; `epochs` if it is of
    /// version 2.
    pub(crate) fn resume(
        reader: R,
        offset: u64,
        len: u64,
        segment: CommitPosition,
        epochs: bool,
    ) -> Self {
        Self {
            reader,
            pos: offset,
            len,
            segment,
            epoch: None,
            epochs,
        }
    }

    /// The epoch at the segment's base, once the header was read; `None` in
    /// version 1.
    pub(crate) fn base_epoch(&self) -> Option<u64> {
        self.epoch
    }

    /// The offset of the next byte to read.
    pub(crate) fn position(&self) -> u64 {
        self.pos
    }

    fn corrupt(&self, offset: u64, kind: CorruptKind) -> WalError {
        WalError::Corrupt {
            segment: self.segment,
            offset,
            kind,
        }
    }

    /// Reads exactly `buf.len()` bytes, which the caller checked are within
    /// `len`.
    fn take(&mut self, buf: &mut [u8]) -> Result<(), WalError> {
        self.reader.read_exact(buf).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                // The file is shorter than when it was listed.
                self.corrupt(self.pos, CorruptKind::Truncated)
            } else {
                WalError::io(IoOp::Read, &e)
            }
        })?;
        self.pos += buf.len() as u64;
        Ok(())
    }

    fn left(&self) -> u64 {
        self.len - self.pos
    }

    /// Reads and checks the header, and returns the segment's base position.
    ///
    /// Order: magic, then the header checksum (so a foreign or damaged file
    /// fails before its fields are trusted), then version, flags and graph
    /// ID.
    pub(crate) fn header(&mut self, expected_graph_id: &str) -> Result<CommitPosition, WalError> {
        let mut fixed = [0u8; FIXED_HEADER_LEN + 2];
        if self.left() < fixed.len() as u64 {
            return Err(self.corrupt(0, CorruptKind::Truncated));
        }
        self.take(&mut fixed)?;
        if fixed[..8] != MAGIC {
            return Err(self.corrupt(0, CorruptKind::BadMagic));
        }
        let id_len = usize::from(u16::from_le_bytes([fixed[20], fixed[21]]));
        if id_len == 0 || id_len > MAX_TEXT_BYTES {
            return Err(self.corrupt(0, CorruptKind::FieldTooLong));
        }
        if self.left() < id_len as u64 + 4 {
            return Err(self.corrupt(0, CorruptKind::Truncated));
        }
        let mut id = vec![0u8; id_len];
        self.take(&mut id)?;
        let mut stored = [0u8; 4];
        self.take(&mut stored)?;
        let mut crc = Crc32c::new();
        crc.update(&fixed);
        crc.update(&id);
        if crc.value() != u32::from_le_bytes(stored) {
            return Err(self.corrupt(0, CorruptKind::HeaderChecksum));
        }
        let version = u16::from_le_bytes([fixed[8], fixed[9]]);
        if !crate::formats::Format::LogSegment.reads(version) {
            return Err(WalError::UnsupportedVersion {
                segment: self.segment,
                found: version,
            });
        }
        if u16::from_le_bytes([fixed[10], fixed[11]]) != 0 {
            return Err(self.corrupt(0, CorruptKind::UnknownFlags));
        }
        let graph_id =
            String::from_utf8(id).map_err(|_| self.corrupt(0, CorruptKind::InvalidText))?;
        if graph_id != expected_graph_id {
            return Err(WalError::GraphMismatch {
                expected: expected_graph_id.to_owned(),
                found: graph_id,
            });
        }
        if version == EPOCH_SEGMENT_FORMAT_VERSION {
            if self.left() < 12 {
                return Err(self.corrupt(0, CorruptKind::Truncated));
            }
            let mut epoch = [0u8; 8];
            self.take(&mut epoch)?;
            let mut stored = [0u8; 4];
            self.take(&mut stored)?;
            if crc32c(&epoch) != u32::from_le_bytes(stored) {
                return Err(self.corrupt(0, CorruptKind::HeaderChecksum));
            }
            self.epoch = Some(u64::from_le_bytes(epoch));
            self.epochs = true;
        }
        let mut base = [0u8; 8];
        base.copy_from_slice(&fixed[12..20]);
        Ok(CommitPosition::new(u64::from_le_bytes(base)))
    }

    /// Reads the next frame. Bodies of at most `max_body` bytes are
    /// allocated; larger ones are checksummed in pieces and reported as
    /// [`WalError::RecordTooLarge`] if their checksum holds.
    pub(crate) fn next(&mut self, max_body: u64) -> Result<Next, WalError> {
        let offset = self.pos;
        if self.left() == 0 {
            return Ok(Next::End);
        }
        if self.left() < FRAME_HEADER_LEN {
            return Ok(Next::Torn {
                offset,
                kind: CorruptKind::Truncated,
            });
        }
        let mut frame = [0u8; FRAME_HEADER_LEN as usize];
        self.take(&mut frame)?;
        let body_len = u64::from(u32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]));
        let mut after = [0u8; 8];
        after.copy_from_slice(&frame[4..12]);
        let after = CommitPosition::new(u64::from_le_bytes(after));
        let stored = u32::from_le_bytes([frame[12], frame[13], frame[14], frame[15]]);
        if body_len > self.left() {
            return Ok(Next::Torn {
                offset,
                kind: CorruptKind::Truncated,
            });
        }
        let mut crc = Crc32c::new();
        crc.update(&frame[..12]);
        if body_len > max_body {
            let mut chunk = vec![0u8; SKIP_CHUNK];
            let mut left = body_len;
            while left > 0 {
                let n = left.min(SKIP_CHUNK as u64) as usize;
                self.take(&mut chunk[..n])?;
                crc.update(&chunk[..n]);
                left -= n as u64;
            }
            if crc.value() != stored {
                return Ok(Next::Torn {
                    offset,
                    kind: CorruptKind::Checksum,
                });
            }
            return Err(WalError::RecordTooLarge {
                limit: max_body,
                found: body_len,
            });
        }
        let mut body = vec![0u8; body_len as usize];
        self.take(&mut body)?;
        crc.update(&body);
        if crc.value() != stored {
            return Ok(Next::Torn {
                offset,
                kind: CorruptKind::Checksum,
            });
        }
        // The checksum holds, so any defect below was written as such:
        // corruption, never a torn tail.
        let record =
            parse_body(&body, after, self.epochs).map_err(|kind| self.corrupt(offset, kind))?;
        Ok(Next::Record { record, offset })
    }
}

/// A bounded cursor over a record body.
struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], CorruptKind> {
        if n > self.bytes.len() {
            return Err(CorruptKind::LengthMismatch);
        }
        let (head, tail) = self.bytes.split_at(n);
        self.bytes = tail;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8, CorruptKind> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, CorruptKind> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Result<u32, CorruptKind> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, CorruptKind> {
        let mut array = [0u8; 8];
        array.copy_from_slice(self.take(8)?);
        Ok(u64::from_le_bytes(array))
    }
}

/// Parses a record body whose checksum verified; `epochs` if the segment's
/// version allows them.
fn parse_body(body: &[u8], after: CommitPosition, epochs: bool) -> Result<LogRecord, CorruptKind> {
    let mut cursor = Cursor { bytes: body };
    let before = CommitPosition::new(cursor.u64()?);
    let flags = cursor.u8()?;
    let known = if epochs { STAMP | EPOCH } else { STAMP };
    if flags & !known != 0 {
        return Err(CorruptKind::UnknownFlags);
    }
    let epoch = if flags & EPOCH != 0 {
        match cursor.u64()? {
            0 => return Err(CorruptKind::InvalidValue),
            epoch => epoch,
        }
    } else {
        0
    };
    let idempotency = if flags & STAMP != 0 {
        let len = usize::from(cursor.u16()?);
        let key = std::str::from_utf8(cursor.take(len)?)
            .map_err(|_| CorruptKind::InvalidText)?
            .to_owned();
        let len = usize::from(cursor.u16()?);
        let request_digest = cursor.take(len)?.to_vec();
        Some(IdempotencyStamp {
            key,
            request_digest,
        })
    } else {
        None
    };
    let len = cursor.u32()? as usize;
    let operations = cursor.take(len)?.to_vec();
    let len = cursor.u32()? as usize;
    let outcomes = cursor.take(len)?.to_vec();
    let digest = cursor.u32()?;
    if !cursor.bytes.is_empty() {
        return Err(CorruptKind::LengthMismatch);
    }
    let record = LogRecord {
        before,
        after,
        operations,
        idempotency,
        outcomes,
        epoch,
    };
    if record.outcomes_digest() != digest {
        return Err(CorruptKind::Checksum);
    }
    record.validate().map_err(|_| CorruptKind::InvalidValue)?;
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(stamp: bool) -> LogRecord {
        LogRecord {
            before: CommitPosition::new(41),
            after: CommitPosition::new(42),
            operations: b"operations".to_vec(),
            idempotency: stamp.then(|| IdempotencyStamp {
                key: "key".into(),
                request_digest: vec![5; 32],
            }),
            outcomes: b"outcomes".to_vec(),
            epoch: 0,
        }
    }

    fn segment(records: &[LogRecord]) -> Vec<u8> {
        let mut bytes = encode_header(CommitPosition::new(41), "g", None);
        for record in records {
            bytes.extend(encode_record(record));
        }
        bytes
    }

    fn read(bytes: &[u8], max_body: u64) -> Result<Vec<Next>, WalError> {
        let mut reader = SegmentReader::new(bytes, bytes.len() as u64, CommitPosition::new(41));
        assert_eq!(reader.header("g")?, CommitPosition::new(41));
        let mut found = Vec::new();
        loop {
            let next = reader.next(max_body)?;
            let stop = !matches!(next, Next::Record { .. });
            found.push(next);
            if stop {
                return Ok(found);
            }
        }
    }

    #[test]
    fn records_round_trip() {
        for stamp in [false, true] {
            let record = sample(stamp);
            assert_eq!(
                encode_record(&record).len() as u64,
                FRAME_HEADER_LEN + body_len(&record)
            );
            let found = read(&segment(std::slice::from_ref(&record)), u64::MAX).unwrap();
            assert!(
                matches!(&found[0], Next::Record { record: r, offset } if *r == record && *offset > 0)
            );
            assert!(matches!(found[1], Next::End));
        }
    }

    #[test]
    fn header_checks() {
        let good = segment(&[]);
        let base = CommitPosition::new(41);
        let check = |bytes: &[u8], graph: &str| {
            SegmentReader::new(bytes, bytes.len() as u64, base).header(graph)
        };
        assert_eq!(check(&good, "g"), Ok(base));
        assert!(matches!(
            check(&good, "h"),
            Err(WalError::GraphMismatch { .. })
        ));
        assert!(matches!(
            check(&good[..10], "g"),
            Err(WalError::Corrupt {
                kind: CorruptKind::Truncated,
                ..
            })
        ));
        assert!(matches!(
            check(&good[..good.len() - 1], "g"),
            Err(WalError::Corrupt {
                kind: CorruptKind::Truncated,
                ..
            })
        ));
        let mut bad = good.clone();
        bad[0] = b'X';
        assert!(matches!(
            check(&bad, "g"),
            Err(WalError::Corrupt {
                kind: CorruptKind::BadMagic,
                ..
            })
        ));
        let mut bad = good.clone();
        bad[15] ^= 1;
        assert!(matches!(
            check(&bad, "g"),
            Err(WalError::Corrupt {
                kind: CorruptKind::HeaderChecksum,
                ..
            })
        ));
        // A newer version with a valid checksum is refused as unsupported.
        let reseal = |mut bytes: Vec<u8>| {
            let end = bytes.len() - 4;
            let crc = crc32c(&bytes[..end]);
            bytes[end..].copy_from_slice(&crc.to_le_bytes());
            bytes
        };
        let mut newer = good.clone();
        newer[8] = 3;
        let refused = check(&reseal(newer), "g").unwrap_err();
        assert!(
            matches!(refused, WalError::UnsupportedVersion { found: 3, .. }),
            "{refused:?}"
        );
        assert!(
            refused
                .to_string()
                .ends_with("this release reads versions 1 and 2"),
            "{refused}"
        );
        let mut flagged = good.clone();
        flagged[10] = 1;
        assert!(matches!(
            check(&reseal(flagged), "g"),
            Err(WalError::Corrupt {
                kind: CorruptKind::UnknownFlags,
                ..
            })
        ));
        let mut long = good;
        long[20] = 0xFF;
        long[21] = 0xFF;
        assert!(matches!(
            check(&long, "g"),
            Err(WalError::Corrupt {
                kind: CorruptKind::FieldTooLong,
                ..
            })
        ));
    }

    /// Every prefix that cuts the last frame is a torn tail at the frame's
    /// start; a flipped body bit is a checksum tear.
    #[test]
    fn cut_or_damaged_frames_are_torn() {
        let first = sample(false);
        let mut second = sample(true);
        second.before = CommitPosition::new(42);
        second.after = CommitPosition::new(43);
        let full = segment(&[first.clone(), second]);
        let boundary = segment(&[first]).len();
        for cut in boundary + 1..full.len() {
            let found = read(&full[..cut], u64::MAX).unwrap();
            assert_eq!(found.len(), 2, "cut at {cut}");
            assert!(
                matches!(found[1], Next::Torn { offset, kind: CorruptKind::Truncated } if offset as usize == boundary),
                "cut at {cut}: {:?}",
                found[1]
            );
        }
        for flip in boundary..full.len() {
            let mut bytes = full.clone();
            bytes[flip] ^= 0x10;
            let found = read(&bytes, u64::MAX).unwrap();
            assert!(
                matches!(found[1], Next::Torn { offset, .. } if offset as usize == boundary),
                "flip at {flip}: {:?}",
                found[1]
            );
        }
    }

    #[test]
    fn a_record_over_the_bound_is_reported_not_torn() {
        let record = sample(true);
        let bytes = segment(std::slice::from_ref(&record));
        let limit = body_len(&record) - 1;
        assert_eq!(
            read(&bytes, limit).err(),
            Some(WalError::RecordTooLarge {
                limit,
                found: body_len(&record)
            })
        );
        // Damaged and over the bound: torn.
        let mut damaged = bytes;
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        assert!(matches!(
            read(&damaged, limit).unwrap()[0],
            Next::Torn { .. }
        ));
    }

    /// A frame whose checksum holds but whose body breaks a rule is
    /// corruption.
    #[test]
    fn structurally_invalid_bodies_are_corrupt() {
        let reseal = |frame: &mut Vec<u8>| {
            let mut crc = Crc32c::new();
            crc.update(&frame[..12]);
            crc.update(&frame[16..]);
            let value = crc.value();
            frame[12..16].copy_from_slice(&value.to_le_bytes());
        };
        let header = encode_header(CommitPosition::new(41), "g", None);
        type Mutation = fn(&mut Vec<u8>);
        let cases: [(Mutation, CorruptKind); 6] = [
            (|f| f[24] = 0x80, CorruptKind::UnknownFlags),
            (|f| f[27] = 0xFF, CorruptKind::InvalidText), // key byte
            (
                |f| {
                    // A trailing byte inside the frame's length.
                    f.push(0);
                    let len = u32::from_le_bytes([f[0], f[1], f[2], f[3]]) + 1;
                    f[..4].copy_from_slice(&len.to_le_bytes());
                },
                CorruptKind::LengthMismatch,
            ),
            (|f| *f.last_mut().unwrap() ^= 1, CorruptKind::Checksum),
            (|f| f[4] = 41, CorruptKind::InvalidValue), // after == before
            (|f| f[25] = 0xFF, CorruptKind::LengthMismatch), // key length
        ];
        for (mutate, kind) in cases {
            let mut frame = encode_record(&sample(true));
            mutate(&mut frame);
            reseal(&mut frame);
            let mut bytes = header.clone();
            bytes.extend(&frame);
            assert_eq!(
                read(&bytes, u64::MAX).err(),
                Some(WalError::Corrupt {
                    segment: CommitPosition::new(41),
                    offset: header.len() as u64,
                    kind
                }),
                "{kind:?}"
            );
        }
    }

    /// A file shorter than listed is truncated; other read errors are I/O
    /// errors.
    #[test]
    fn read_errors_are_reported() {
        struct Failing;
        impl Read for Failing {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            }
        }
        let mut reader = SegmentReader::new(Failing, 1024, CommitPosition::new(41));
        assert_eq!(
            reader.header("g").err(),
            Some(WalError::Io {
                op: IoOp::Read,
                kind: io::ErrorKind::PermissionDenied
            })
        );
        let bytes = segment(&[sample(false)]);
        let mut reader = SegmentReader::new(
            &bytes[..bytes.len() - 1],
            bytes.len() as u64,
            CommitPosition::new(41),
        );
        reader.header("g").unwrap();
        assert!(matches!(
            reader.next(u64::MAX),
            Err(WalError::Corrupt {
                kind: CorruptKind::Truncated,
                ..
            })
        ));
    }
}
