//! Reading a backup set for a restore: the record-level checks of ADR 0021,
//! decision 4, on top of the file digests.

use std::io::{self, Read};
use std::path::Path;

use crate::backup::error::BackupError;
use crate::backup::manifest::{BackupFile, BackupKind, BackupManifest, FileDigester, FileRole};
use crate::backup::set::read_manifest_with;
use crate::checkpoint::decode_checkpoint;
use crate::error::{IoOp, StoreError};
use crate::format::{ImageLimits, VerifySink};
use crate::formats::Format;
use crate::fsio::{Fs, RealFs};
use crate::image::{ImageHeader, ImageSink};
use crate::wal::segment::{Next, SegmentReader};
use crate::wal::{
    CommitPosition, DEFAULT_MAX_RECORD_BYTES, IdempotencyWindow, LogRecord, WalError,
};

/// What reading a backup set found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredBackup {
    /// The set's manifest.
    pub manifest: BackupManifest,
    /// The header of the checkpoint (or snapshot) copy: identity,
    /// configuration and progress.
    pub header: ImageHeader,
    /// For a durable backup, the idempotency window at the checkpoint
    /// position; the records read after it are to be observed on top of it.
    /// `None` for an `external/snapshot` backup.
    pub window: Option<IdempotencyWindow>,
    /// Number of log records read, from the checkpoint position up to E.
    pub records: u64,
    /// Bytes read, the manifest excluded. Reported with a restore's duration
    /// (ADR 0021, decision 8).
    pub bytes_read: u64,
}

/// Verifies a backup set completely without restoring it: the manifest, the
/// length and SHA-256 digest of every file, the checkpoint (format,
/// checksums, `GraphId`, tenant, position, and for a snapshot its source
/// position), and every log record (frame, checksum, contiguity from the
/// checkpoint position to exactly E).
///
/// A restore calls this first, so that a corrupt or incompatible backup is
/// refused before anything is written (ADR 0021, decision 4). Replaying the
/// records and comparing their outcomes is the runtime's part.
///
/// # Errors
///
/// As [`read_backup`].
pub fn verify_backup(dir: &Path, limits: &ImageLimits) -> Result<RestoredBackup, BackupError> {
    read_backup(dir, limits, &mut VerifySink, &mut |_| Ok(()))
}

/// Reads a backup set for a restore: streams the checkpoint (or snapshot)
/// into `sink` and passes every log record after it, in order, to `visit`,
/// running every check of [`verify_backup`] on the way.
///
/// The checks of a file complete only once it has been read whole, so on an
/// error the caller discards everything `sink` and `visit` received; nothing
/// is ever partially restored. Call [`verify_backup`] first to refuse a
/// corrupt backup before staging anything.
///
/// `limits` bound the counts the checkpoint declares. Log records are
/// bounded by [`DEFAULT_MAX_RECORD_BYTES`].
///
/// # Errors
///
/// - every error of [`read_manifest`](crate::backup::read_manifest);
/// - [`BackupError::MissingFile`], [`BackupError::LengthMismatch`] or
///   [`BackupError::DigestMismatch`] for a listed file;
/// - [`BackupError::CorruptContent`] if the checkpoint does not decode or
///   does not match the manifest, or a segment copy has an invalid header,
///   a torn or invalid record, a gap, or does not end at its recorded end;
/// - [`BackupError::Store`] for a limit or an error of `sink`;
/// - [`BackupError::Io`] if reading fails;
/// - any error `visit` returns, which stops the reading.
pub fn read_backup(
    dir: &Path,
    limits: &ImageLimits,
    sink: &mut dyn ImageSink,
    visit: &mut dyn FnMut(LogRecord) -> Result<(), BackupError>,
) -> Result<RestoredBackup, BackupError> {
    read_backup_with(&RealFs, dir, limits, sink, visit)
}

/// [`verify_backup`] over an injectable file system.
pub(crate) fn verify_backup_with(
    fs: &dyn Fs,
    dir: &Path,
    limits: &ImageLimits,
) -> Result<RestoredBackup, BackupError> {
    read_backup_with(fs, dir, limits, &mut VerifySink, &mut |_| Ok(()))
}

/// [`read_backup`] over an injectable file system.
pub(crate) fn read_backup_with(
    fs: &dyn Fs,
    dir: &Path,
    limits: &ImageLimits,
    sink: &mut dyn ImageSink,
    visit: &mut dyn FnMut(LogRecord) -> Result<(), BackupError>,
) -> Result<RestoredBackup, BackupError> {
    let manifest = read_manifest_with(fs, dir)?;
    check_versions(&manifest)?;
    let (checkpoint, segments) = manifest
        .files
        .split_first()
        .expect("a decoded manifest lists the checkpoint first");

    let mut input = InFile::open(fs, dir, checkpoint)?;
    let decoded = decode_checkpoint(&mut input, checkpoint.length, limits, sink);
    let (header, state) = decoded.map_err(|error| match error {
        StoreError::Io { .. } => input.take_error(),
        StoreError::Corrupt(_) | StoreError::UnsupportedVersion { .. } => input
            .file_error()
            .unwrap_or_else(|| corrupt(checkpoint, error.to_string())),
        other => BackupError::Store(other),
    })?;
    input.finish()?;
    let window = check_checkpoint(&manifest, checkpoint, &header, state)?;

    let mut expected = CommitPosition::new(manifest.checkpoint_position);
    let mut records = 0_u64;
    // A decoded manifest lists only segments after the checkpoint.
    let segments = segments
        .iter()
        .filter_map(|f| f.role.segment().map(|s| (f, s)));
    for (file, (base, end)) in segments {
        let mut input = InFile::open(fs, dir, file)?;
        let mut reader = SegmentReader::new(&mut input, file.length, CommitPosition::new(base));
        let read = read_segment(
            &mut reader,
            &manifest,
            file,
            &mut expected,
            &mut records,
            visit,
        );
        match read {
            Err(ReadError::Wal(WalError::Io { op, kind })) => {
                return Err(input.take_error_or(op, kind));
            }
            Err(ReadError::Wal(error)) => {
                return Err(input
                    .file_error()
                    .unwrap_or_else(|| corrupt(file, error.to_string())));
            }
            Err(ReadError::Backup(error @ BackupError::CorruptContent { .. })) => {
                return Err(input.file_error().unwrap_or(error));
            }
            Err(ReadError::Backup(error)) => return Err(error),
            Ok(()) => {}
        }
        input.finish()?;
        if expected.get() != end {
            return Err(corrupt(file, "the segment ends before its recorded end"));
        }
    }
    Ok(RestoredBackup {
        bytes_read: manifest.files.iter().map(|f| f.length).sum(),
        manifest,
        header,
        window,
        records,
    })
}

/// An error while reading a segment copy: from the segment reader, or from
/// the checks and `visit`.
enum ReadError {
    Wal(WalError),
    Backup(BackupError),
}

impl From<WalError> for ReadError {
    fn from(error: WalError) -> Self {
        Self::Wal(error)
    }
}

impl From<BackupError> for ReadError {
    fn from(error: BackupError) -> Self {
        Self::Backup(error)
    }
}

/// Reads one segment copy: header, then every record, checking contiguity.
fn read_segment<R: Read>(
    reader: &mut SegmentReader<R>,
    manifest: &BackupManifest,
    file: &BackupFile,
    expected: &mut CommitPosition,
    records: &mut u64,
    visit: &mut dyn FnMut(LogRecord) -> Result<(), BackupError>,
) -> Result<(), ReadError> {
    let base = reader.header(&manifest.record.graph_id)?;
    if base != *expected {
        return Err(corrupt(file, "the segment header's base is not the recorded base").into());
    }
    loop {
        match reader.next(u64::from(DEFAULT_MAX_RECORD_BYTES))? {
            Next::End => return Ok(()),
            Next::Torn { offset, kind } => {
                // A backup set has no torn tail: every record up to E was
                // durable when it was copied.
                return Err(
                    corrupt(file, format!("invalid record at offset {offset}: {kind}")).into(),
                );
            }
            Next::Record { record, offset } => {
                if record.before != *expected {
                    return Err(corrupt(
                        file,
                        format!("record at offset {offset} does not continue the log"),
                    )
                    .into());
                }
                if record.after.get() > manifest.end_position {
                    return Err(corrupt(file, "a record is after the end position").into());
                }
                *expected = record.after;
                *records += 1;
                visit(record)?;
            }
        }
    }
}

/// Checks the checkpoint's header and state against the manifest; returns
/// the idempotency window of a durable backup.
/// Refuses a set this build must not restore before any file is read: a
/// newer writer, or a file whose recorded format version it does not read
/// (ADR 0021, decision 7). The checkpoint file of a snapshot backup is a
/// plain snapshot. `O(files)`.
fn check_versions(manifest: &BackupManifest) -> Result<(), BackupError> {
    if !crate::formats::restores_backups_of(&manifest.writer_version) {
        return Err(BackupError::NewerWriter {
            writer: manifest.writer_version.clone(),
        });
    }
    for file in &manifest.files {
        let format = match (file.role, manifest.kind) {
            (FileRole::Checkpoint, BackupKind::Durable) => Format::Checkpoint,
            (FileRole::Checkpoint, _) => Format::Snapshot,
            (FileRole::Segment { .. }, _) => Format::LogSegment,
        };
        if !format.reads(file.format_version) {
            return Err(BackupError::UnsupportedFileVersion {
                path: file.path.clone(),
                found: file.format_version,
                readable: format.describe_readable(),
            });
        }
    }
    Ok(())
}

fn check_checkpoint(
    manifest: &BackupManifest,
    file: &BackupFile,
    header: &ImageHeader,
    state: Option<crate::checkpoint::CheckpointState>,
) -> Result<Option<IdempotencyWindow>, BackupError> {
    let record = &manifest.record;
    if header.identity.graph_id != record.graph_id || header.identity.tenant_id != record.tenant_id
    {
        return Err(corrupt(file, "the checkpoint belongs to another graph"));
    }
    if header.config.authority != record.authority
        || header.config.persistence != record.persistence
    {
        return Err(corrupt(
            file,
            "the checkpoint's authority or persistence differs",
        ));
    }
    match (manifest.kind, state) {
        (BackupKind::Durable, Some(state)) => {
            if state.position.get() != manifest.checkpoint_position {
                return Err(corrupt(
                    file,
                    "the checkpoint is not at the recorded position",
                ));
            }
            Ok(Some(state.window))
        }
        (BackupKind::Durable, None) => Err(corrupt(file, "a plain snapshot, not a checkpoint")),
        (BackupKind::ExternalSnapshot, None) => {
            let source = manifest
                .source
                .as_ref()
                .expect("a decoded external/snapshot manifest has a source");
            let progress = &header.progress;
            let same_position =
                progress.revision.parse::<u64>().ok() == Some(manifest.end_position);
            let same_source = progress.source_id == source.source_id
                && progress.source_epoch == source.source_epoch
                && progress.source_position == source.source_position;
            if !same_position || !same_source {
                return Err(corrupt(
                    file,
                    "the snapshot's revision or source position differs from the manifest",
                ));
            }
            Ok(None)
        }
        (BackupKind::ExternalSnapshot, Some(_)) => {
            Err(corrupt(file, "a checkpoint, not a plain snapshot"))
        }
    }
}

/// A [`BackupError::CorruptContent`] for `file`.
fn corrupt(file: &BackupFile, reason: impl Into<String>) -> BackupError {
    BackupError::CorruptContent {
        path: file.path.clone(),
        reason: reason.into(),
    }
}

/// Buffer for the rest of a file read by [`InFile::file_error`].
const READ_BUFFER: usize = 8 * 1024;

/// A listed file being read: its length checked on open, its digest
/// computed on the way and compared by [`finish`](Self::finish). The first
/// I/O error is kept so that a decoder that reports only an operation still
/// yields the real error.
struct InFile<'a> {
    file: &'a BackupFile,
    reader: Box<dyn Read + Send>,
    digest: FileDigester,
    read: u64,
    error: Option<io::Error>,
}

impl<'a> InFile<'a> {
    fn open(fs: &dyn Fs, dir: &Path, file: &'a BackupFile) -> Result<Self, BackupError> {
        let (reader, len) = match fs.open(&dir.join(&file.path)) {
            Ok(opened) => opened,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(BackupError::MissingFile {
                    path: file.path.clone(),
                });
            }
            Err(e) => return Err(BackupError::io(IoOp::Open, &e)),
        };
        if len != file.length {
            return Err(BackupError::LengthMismatch {
                path: file.path.clone(),
                expected: file.length,
                found: len,
            });
        }
        Ok(Self {
            file,
            reader,
            digest: FileDigester::new(),
            read: 0,
            error: None,
        })
    }

    /// The kept I/O error as a read error.
    fn take_error(&mut self) -> BackupError {
        self.take_error_or(IoOp::Read, io::ErrorKind::Other)
    }

    /// The kept I/O error, or one of `kind` for operation `op`.
    fn take_error_or(&mut self, op: IoOp, kind: io::ErrorKind) -> BackupError {
        let error = self.error.take().unwrap_or_else(|| kind.into());
        BackupError::io(op, &error)
    }

    /// Reads whatever is left (nothing, for a file that decoded whole), then
    /// compares the length and digest with the manifest.
    fn finish(mut self) -> Result<(), BackupError> {
        self.file_error().map_or(Ok(()), Err)
    }

    /// Reads whatever is left and returns the file-level error, if any: a
    /// read failure, or a length or digest that differs from the manifest.
    /// Called also when the contents did not decode, so that a file damaged
    /// after the backup is reported as such, and a content error remains
    /// only for files that match their manifest.
    fn file_error(&mut self) -> Option<BackupError> {
        let mut rest = [0_u8; READ_BUFFER];
        loop {
            match self.read(&mut rest) {
                Ok(0) => break,
                Ok(_) => {}
                Err(_) => return Some(self.take_error()),
            }
        }
        // The length was checked on open; a file whose length changed while
        // it was read has another digest than the manifest's.
        if std::mem::take(&mut self.digest).finish() != self.file.sha256 {
            return Some(BackupError::DigestMismatch {
                path: self.file.path.clone(),
            });
        }
        None
    }
}

impl Read for InFile<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            match self.reader.read(buf) {
                Ok(n) => {
                    self.digest.update(&buf[..n]);
                    self.read += n as u64;
                    return Ok(n);
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    let copy = io::Error::new(error.kind(), error.to_string());
                    self.error = Some(error);
                    return Err(copy);
                }
            }
        }
    }
}
