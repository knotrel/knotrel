//! The copy of a durable graph between two nodes ([ADR 0028] decision 2,
//! [ADR 0029] decision 2).
//!
//! # Source
//!
//! [`Exports`] holds, per graph, the transfer the source serves: a
//! [`TransferSource`] that pins the newest checkpoint with a truncation hold,
//! and the request it was opened for. [`Exports::open`] checks the request
//! against the control plane ([`ControlPlane::verify_transfer`]): an open
//! migration of that graph, at that epoch, to that destination, with that
//! token. Every later request must name the same graph, epoch, destination
//! and token, compared in constant time. The source drops the export as
//! soon as its move ends ([`Exports::close`]), which releases the hold: the
//! internal listener follows each export's graph in the control plane and
//! checks the request again on every change, with a check every
//! [`EXPORT_CHECK_EVERY`] as a safety net.
//!
//! # Destination
//!
//! [`CopyDriver`] fills a [`MigrationCopy`] from a [`TransferPeer`], the
//! transport to the source:
//!
//! 1. [`CopyDriver::catch_up`] opens the export, receives the checkpoint,
//!    then record chunks until a chunk is not full, which means the copy
//!    reached the source's durable position when that chunk was read. The
//!    source keeps serving writes meanwhile; the caller may call it again.
//! 2. Once the source recorded the final position P,
//!    [`CopyDriver::finish`] receives the records up to P and publishes the
//!    copy at P.
//!
//! A [gap](CopyError::is_gap) (the source no longer holds the records after
//! the copy's position) or any other failure leaves an incomplete copy: the
//! caller deletes it and copies again, or aborts the move.
//!
//! # Memory and time
//!
//! A chunk holds at most [`CHUNK_BYTES`] plus one record, so one request uses
//! O(`CHUNK_BYTES` + the largest record) memory on each side. The checkpoint
//! is sent whole: the source restores it into memory to encode it (see
//! [`TransferSource`]). Copying a log of `n` bytes after the checkpoint
//! takes O(n / `CHUNK_BYTES`) requests. Storage work runs on Tokio's
//! blocking pool, never on a runtime thread.
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use knotrel_cluster::{BoxFuture, ControlPlane, ControlPlaneError, GraphId, TransferRequest};
use knotrel_storage::checkpoint::CheckpointStore;
use knotrel_storage::transfer::{
    CopyOptions, CopyReport, MigrationCopy, RecordChunk, TransferError, TransferSource,
};
use knotrel_storage::wal::{CommitPosition, LogStore};
use parking_lot::Mutex;

/// The size at which a record chunk ends: 4 MiB, plus at most one record.
pub(crate) const CHUNK_BYTES: u64 = 4 << 20;

/// How often an open export checks that its move is still open, besides
/// the checks on every change to its graph: the safety net for a watch of
/// the control plane that broke or missed a change.
pub(crate) const EXPORT_CHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// The directory of the data directory that holds migration copies, one per
/// graph, outside `graphs/`: a copy is never opened as a graph before the
/// destination claims it ([ADR 0031] decision 2).
///
/// [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md
pub(crate) const MIGRATIONS_DIR: &str = "migrations";

/// Where the migration copy of graph `graph_id` lives in `data_dir`.
pub(crate) fn copy_dir(data_dir: &Path, graph_id: &str) -> PathBuf {
    data_dir.join(MIGRATIONS_DIR).join(graph_id)
}

/// The suffix of an intent file in [`MIGRATIONS_DIR`]. Graph identifiers
/// hold no dot, so an intent file never shares a name with a copy.
pub(crate) const INTENT_SUFFIX: &str = ".move";

/// Where the intent of a move of graph `graph_id` to this node lives in
/// `data_dir`: a file written durably before the migration record is
/// opened and removed once the move ended, so a restarted destination finds
/// every move it may have opened. It is empty, or on control-plane layout 2
/// holds the move's transfer token, which the destination presents to have
/// the source abort the move ([`super::via_source`]).
pub(crate) fn intent_file(data_dir: &Path, graph_id: &str) -> PathBuf {
    data_dir
        .join(MIGRATIONS_DIR)
        .join(format!("{graph_id}{INTENT_SUFFIX}"))
}

// ----- Source ------------------------------------------------------------------

/// Why the source refused or failed a transfer request.
#[derive(Debug)]
pub(crate) enum ExportError {
    /// No open migration matches the request: another graph, epoch,
    /// destination or token, or the move ended. Nothing was read.
    Refused,
    /// The graph has no published checkpoint yet: the source takes one, then
    /// opens the export again.
    NoCheckpoint,
    /// The records after `requested` are no longer held (the export was
    /// opened again from a newer checkpoint): the destination copies again.
    Gap {
        /// The position the destination asked for.
        requested: CommitPosition,
        /// The first position the source still holds.
        available: CommitPosition,
    },
    /// The control plane could not check the request; retry.
    ControlPlane(ControlPlaneError),
    /// The source's storage failed.
    Storage(TransferError),
    /// The blocking task stopped unexpectedly.
    Stopped,
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused => f.write_str("no open migration matches the transfer request"),
            Self::NoCheckpoint => f.write_str("the graph has no published checkpoint"),
            Self::Gap {
                requested,
                available,
            } => write!(
                f,
                "the records after {requested} are no longer held (from {available})"
            ),
            Self::ControlPlane(error) => write!(f, "cannot check the transfer request: {error}"),
            Self::Storage(error) => write!(f, "transfer storage error: {error}"),
            Self::Stopped => f.write_str("the transfer task stopped unexpectedly"),
        }
    }
}

impl From<TransferError> for ExportError {
    fn from(error: TransferError) -> Self {
        match error {
            TransferError::NoCheckpoint => Self::NoCheckpoint,
            TransferError::Gap {
                requested,
                available,
            } => Self::Gap {
                requested,
                available,
            },
            other => Self::Storage(other),
        }
    }
}

/// One graph's transfer on the source.
struct Export {
    /// The request the export was opened for, checked by the control plane.
    request: TransferRequest,
    source: Mutex<TransferSource>,
    /// Notified once the export is dropped from [`Exports`]: closed, or
    /// replaced by a newer export of the graph.
    dropped: tokio::sync::Notify,
}

impl Export {
    /// Tells the task following this export that it was dropped. The
    /// notification is kept until that task waits for it.
    fn drop_from_exports(&self) {
        self.dropped.notify_one();
    }
}

/// One opened export, for the task that follows its move
/// ([`Exports::open`]).
pub(crate) struct ExportHandle(Arc<Export>);

impl ExportHandle {
    /// Waits until the export is dropped from [`Exports`] by anything but
    /// [`Exports::close_export`] with this handle.
    pub(crate) async fn dropped(&self) {
        self.0.dropped.notified().await;
    }
}

/// The transfers this node serves as a source, at most one per graph.
pub(crate) struct Exports {
    open: Mutex<HashMap<GraphId, Arc<Export>>>,
    /// The safety-net check interval: [`EXPORT_CHECK_EVERY`], other values
    /// in tests.
    check_every: std::time::Duration,
}

impl Default for Exports {
    fn default() -> Self {
        Self::with_check_every(EXPORT_CHECK_EVERY)
    }
}

impl fmt::Debug for Exports {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The requests carry transfer tokens: list the graphs only.
        let open = self.open.lock();
        f.debug_set().entries(open.keys()).finish()
    }
}

impl Exports {
    /// No export yet, with the safety-net check every `check_every`.
    pub(crate) fn with_check_every(check_every: std::time::Duration) -> Self {
        Self {
            open: Mutex::default(),
            check_every,
        }
    }

    /// How often an open export checks its move besides the checks on every
    /// change to its graph.
    pub(crate) fn check_every(&self) -> std::time::Duration {
        self.check_every
    }

    /// Opens the transfer of `request`'s graph, whose storage identifier is
    /// `graph_id`, from its live stores: checks the request against the
    /// control plane, then pins the newest checkpoint. Replaces an earlier
    /// export of the graph (a destination that copies again), which
    /// releases its hold. Returns the checkpoint's position.
    ///
    /// # Errors
    ///
    /// [`ExportError::Refused`] if the control plane refuses the request,
    /// [`ExportError::ControlPlane`] if it cannot answer,
    /// [`ExportError::NoCheckpoint`] and [`ExportError::Storage`] from
    /// [`TransferSource::open`].
    pub(crate) async fn open(
        &self,
        cp: &dyn ControlPlane,
        request: TransferRequest,
        graph_id: &str,
        log: Arc<dyn LogStore>,
        checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
    ) -> Result<(CommitPosition, ExportHandle), ExportError> {
        match cp.verify_transfer(request.clone()).await {
            Ok(_) => {}
            Err(ControlPlaneError::Conflict(_)) => return Err(ExportError::Refused),
            Err(error) => return Err(ExportError::ControlPlane(error)),
        }
        let graph_id = graph_id.to_owned();
        let source = blocking(ExportError::Stopped, move || {
            TransferSource::open(&graph_id, checkpoints, log).map_err(ExportError::from)
        })
        .await?;
        let position = source.checkpoint().position;
        let export = Arc::new(Export {
            request,
            source: Mutex::new(source),
            dropped: tokio::sync::Notify::new(),
        });
        let replaced = self
            .open
            .lock()
            .insert(export.request.graph.clone(), Arc::clone(&export));
        if let Some(replaced) = replaced {
            replaced.drop_from_exports();
        }
        Ok((position, ExportHandle(export)))
    }

    /// Writes the pinned checkpoint, with its idempotency window, in the
    /// checkpoint file format.
    ///
    /// # Errors
    ///
    /// [`ExportError::Refused`] unless an export matches `request`;
    /// [`ExportError::Storage`] if the checkpoint cannot be written (it was
    /// removed by retention: open the export again).
    pub(crate) async fn checkpoint(
        &self,
        request: &TransferRequest,
    ) -> Result<Vec<u8>, ExportError> {
        let export = self.find(request)?;
        blocking(ExportError::Stopped, move || {
            let mut bytes = Vec::new();
            export.source.lock().write_checkpoint(&mut bytes)?;
            Ok(bytes)
        })
        .await
    }

    /// Writes the durable records after `after`, up to `up_to` if given, as
    /// one record chunk of at most `max_bytes` (capped at [`CHUNK_BYTES`])
    /// plus one record. The destination stored every record up to `after`,
    /// so the hold moves forward to it first.
    ///
    /// # Errors
    ///
    /// [`ExportError::Refused`] unless an export matches `request`;
    /// [`ExportError::Gap`] if `after` is below the hold;
    /// [`ExportError::Storage`] if a record cannot be read, `after` is past
    /// the durable position, or `up_to` is below `after`.
    pub(crate) async fn records(
        &self,
        request: &TransferRequest,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
        max_bytes: u64,
    ) -> Result<Vec<u8>, ExportError> {
        let export = self.find(request)?;
        blocking(ExportError::Stopped, move || {
            let mut source = export.source.lock();
            if after > source.held_from() {
                source.advance_hold(after)?;
            }
            let mut bytes = Vec::new();
            source.write_records(after, up_to, max_bytes.min(CHUNK_BYTES), &mut bytes)?;
            Ok(bytes)
        })
        .await
    }

    /// Drops the export of `graph`, if any, which releases its hold. Returns
    /// whether one was open.
    pub(crate) fn close(&self, graph: &GraphId) -> bool {
        let removed = self.open.lock().remove(graph);
        removed
            .inspect(|export| export.drop_from_exports())
            .is_some()
    }

    /// Drops the export of `handle` if it is still open, which releases its
    /// hold.
    pub(crate) fn close_export(&self, handle: &ExportHandle) {
        let mut open = self.open.lock();
        let graph = &handle.0.request.graph;
        if open
            .get(graph)
            .is_some_and(|export| Arc::ptr_eq(export, &handle.0))
        {
            open.remove(graph);
        }
    }

    /// Whether an export of `graph` is open, whatever its request.
    #[cfg(test)]
    pub(crate) fn exporting(&self, graph: &GraphId) -> bool {
        self.open.lock().contains_key(graph)
    }

    /// Whether an export matching every field of `request` is open.
    #[cfg(test)]
    pub(crate) fn is_open(&self, request: &TransferRequest) -> bool {
        self.find(request).is_ok()
    }

    /// The export matching every field of `request`.
    fn find(&self, request: &TransferRequest) -> Result<Arc<Export>, ExportError> {
        self.find_in(&self.open.lock(), request)
    }

    /// The export of `open` matching every field of `request`.
    fn find_in(
        &self,
        open: &HashMap<GraphId, Arc<Export>>,
        request: &TransferRequest,
    ) -> Result<Arc<Export>, ExportError> {
        let export = open.get(&request.graph).ok_or(ExportError::Refused)?;
        let opened = &export.request;
        if opened.epoch != request.epoch
            || opened.destination != request.destination
            || !same_secret(&opened.token, &request.token)
        {
            return Err(ExportError::Refused);
        }
        Ok(Arc::clone(export))
    }
}

/// Compares two secrets in time that depends only on their lengths.
fn same_secret(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0_u8, |diff, (x, y)| diff | (x ^ y))
            == 0
}

// ----- Destination ---------------------------------------------------------------

/// Why the source or the transport failed a request, as the destination sees
/// it.
#[derive(Debug)]
pub(crate) enum PeerError {
    /// The source refused the request: no open migration matches it.
    Refused,
    /// The source has no checkpoint yet; ask again later.
    NoCheckpoint,
    /// The source no longer holds the records asked for: copy again.
    Gap,
    /// The source refused to cut the graph over: it cannot move now (a
    /// `source_managed` graph not initialized, or desynchronized). The
    /// message is the source's reason.
    NotMovable(String),
    /// The transport or the source failed; retry.
    Unavailable(String),
}

impl fmt::Display for PeerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused => f.write_str("the source refused the transfer request"),
            Self::NoCheckpoint => f.write_str("the source has no checkpoint yet"),
            Self::Gap => f.write_str("the source no longer holds the records asked for"),
            Self::NotMovable(reason) => write!(f, "the graph cannot move: {reason}"),
            Self::Unavailable(reason) => write!(f, "the source cannot be reached: {reason}"),
        }
    }
}

impl From<ExportError> for PeerError {
    fn from(error: ExportError) -> Self {
        match error {
            ExportError::Refused => Self::Refused,
            ExportError::NoCheckpoint => Self::NoCheckpoint,
            ExportError::Gap { .. } => Self::Gap,
            other => Self::Unavailable(other.to_string()),
        }
    }
}

/// The transport from a destination to the source of one migration: each
/// call presents the migration's transfer request (graph, epoch,
/// destination, token) to the source's [`Exports`].
pub(crate) trait TransferPeer: Send + Sync {
    /// [`Exports::open`] on the source; returns the checkpoint's position.
    fn open(&self) -> BoxFuture<'_, Result<CommitPosition, PeerError>>;

    /// [`Exports::checkpoint`] on the source.
    fn checkpoint(&self) -> BoxFuture<'_, Result<Vec<u8>, PeerError>>;

    /// [`Exports::records`] on the source.
    fn records(
        &self,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, PeerError>>;
}

/// Why a copy could not proceed.
#[derive(Debug)]
pub(crate) enum CopyError {
    /// The source or the transport failed.
    Peer(PeerError),
    /// The copy refused what it received, or its storage failed.
    Storage(TransferError),
    /// A blocking task stopped unexpectedly; the copy is gone from memory
    /// and must be deleted from its directory.
    Stopped,
}

impl CopyError {
    /// Whether the copy must start again from a newer checkpoint: the source
    /// no longer holds the records after the copy's position.
    pub(crate) fn is_gap(&self) -> bool {
        matches!(
            self,
            Self::Peer(PeerError::Gap) | Self::Storage(TransferError::Gap { .. })
        )
    }
}

impl fmt::Display for CopyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Peer(error) => error.fmt(f),
            Self::Storage(error) => write!(f, "migration copy error: {error}"),
            Self::Stopped => f.write_str("the migration copy task stopped unexpectedly"),
        }
    }
}

impl From<PeerError> for CopyError {
    fn from(error: PeerError) -> Self {
        Self::Peer(error)
    }
}

/// Fills a migration copy from a [`TransferPeer`].
pub(crate) struct CopyDriver {
    /// `None` only after a blocking task stopped unexpectedly.
    copy: Option<MigrationCopy>,
    peer: Arc<dyn TransferPeer>,
    /// The chunk size asked for: [`CHUNK_BYTES`], smaller in tests.
    chunk_bytes: u64,
}

impl fmt::Debug for CopyDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CopyDriver")
            .field("copy", &self.copy)
            .finish_non_exhaustive()
    }
}

impl CopyDriver {
    /// Creates the copy of graph `graph_id` for migration `migration_id` in
    /// `dir`, a new directory.
    ///
    /// # Errors
    ///
    /// [`MigrationCopy::create`]'s errors, for example
    /// [`TransferError::AlreadyExists`].
    pub(crate) async fn create(
        dir: PathBuf,
        graph_id: &str,
        migration_id: &str,
        peer: Arc<dyn TransferPeer>,
    ) -> Result<Self, CopyError> {
        let (graph_id, migration_id) = (graph_id.to_owned(), migration_id.to_owned());
        let copy = blocking(CopyError::Stopped, move || {
            MigrationCopy::create(dir, &graph_id, &migration_id, CopyOptions::default())
                .map_err(CopyError::Storage)
        })
        .await?;
        Ok(Self {
            copy: Some(copy),
            peer,
            chunk_bytes: CHUNK_BYTES,
        })
    }

    /// The copy, for its directory, mark and positions.
    #[cfg(test)]
    pub(crate) fn copy(&self) -> Option<&MigrationCopy> {
        self.copy.as_ref()
    }

    /// Receives the checkpoint if the copy has none, then record chunks
    /// until one is not full. Returns the position the copy reached.
    ///
    /// # Errors
    ///
    /// The source's refusals and the copy's: see [`CopyError`].
    pub(crate) async fn catch_up(&mut self) -> Result<CommitPosition, CopyError> {
        let mut reached = match self.received()? {
            Some(position) => position,
            None => {
                self.peer.open().await?;
                let bytes = self.peer.checkpoint().await?;
                self.with_copy(move |copy| {
                    let len = bytes.len() as u64;
                    copy.receive_checkpoint(&bytes[..], len)
                })
                .await?
            }
        };
        loop {
            let chunk = self.receive(reached, None).await?;
            reached = chunk.to;
            if chunk.records == 0 || chunk.bytes < self.chunk_bytes {
                return Ok(reached);
            }
        }
    }

    /// Receives the records up to the final position `p`, then publishes the
    /// copy at `p`: synced, read back and marked published.
    ///
    /// # Errors
    ///
    /// [`TransferError::FinalPosition`] (as [`CopyError::Storage`]) if the
    /// source has no records up to `p` or the copy is past it; the source's
    /// refusals and the copy's otherwise.
    pub(crate) async fn finish(&mut self, p: CommitPosition) -> Result<CopyReport, CopyError> {
        let mut reached = match self.received()? {
            Some(position) => position,
            None => self.catch_up().await?,
        };
        while reached < p {
            let chunk = self.receive(reached, Some(p)).await?;
            if chunk.records == 0 {
                break;
            }
            reached = chunk.to;
        }
        self.with_copy(move |copy| copy.publish(p)).await
    }

    /// Receives the snapshot image `bytes` of a `source_managed` graph and
    /// publishes the copy with the final position `p`, the image's
    /// identifier on the source.
    ///
    /// # Errors
    ///
    /// [`MigrationCopy::receive_image`]'s and
    /// [`MigrationCopy::publish_image`]'s, as [`CopyError::Storage`].
    pub(crate) async fn image(&mut self, bytes: Vec<u8>, p: u64) -> Result<(), CopyError> {
        self.with_copy(move |copy| {
            copy.receive_image(&bytes[..], bytes.len() as u64)?;
            copy.publish_image(p)
        })
        .await
    }

    /// Deletes the copy's directory.
    ///
    /// # Errors
    ///
    /// [`MigrationCopy::delete`]'s errors; [`CopyError::Stopped`] if the
    /// copy is no longer in memory (delete its directory instead).
    pub(crate) async fn delete(mut self) -> Result<(), CopyError> {
        let copy = self.copy.take().ok_or(CopyError::Stopped)?;
        blocking(CopyError::Stopped, move || {
            copy.delete().map_err(CopyError::Storage)
        })
        .await
    }

    /// The position the copy received up to, `None` before the checkpoint.
    fn received(&self) -> Result<Option<CommitPosition>, CopyError> {
        Ok(self
            .copy
            .as_ref()
            .ok_or(CopyError::Stopped)?
            .received_position())
    }

    /// Asks for one chunk after `after` and appends it to the copy.
    async fn receive(
        &mut self,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
    ) -> Result<RecordChunk, CopyError> {
        let bytes = self.peer.records(after, up_to, self.chunk_bytes).await?;
        self.with_copy(move |copy| {
            let len = bytes.len() as u64;
            copy.receive_records(&bytes[..], len)
        })
        .await
    }

    /// Runs `work` on the copy on the blocking pool.
    async fn with_copy<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&mut MigrationCopy) -> Result<T, TransferError> + Send + 'static,
    ) -> Result<T, CopyError> {
        let mut copy = self.copy.take().ok_or(CopyError::Stopped)?;
        let joined = tokio::task::spawn_blocking(move || {
            let result = work(&mut copy);
            (copy, result)
        })
        .await;
        let (copy, result) = joined.ok().ok_or(CopyError::Stopped)?;
        self.copy = Some(copy);
        result.map_err(CopyError::Storage)
    }
}

/// Runs blocking storage work on Tokio's blocking pool; `stopped` is the
/// error if the task stops unexpectedly.
async fn blocking<T, E>(
    stopped: E,
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or(Err(stopped))
}

#[cfg(test)]
#[path = "transfer_tests.rs"]
mod tests;
