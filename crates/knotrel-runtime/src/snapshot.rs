//! Snapshot hooks of the synchronization state (ADR 0016).
//!
//! The runtime copies only what [`GraphSync`] owns: generation, revision,
//! source coordinates and the applied delivery sequence. Nodes and edges stay
//! with the embedder, which owns the engine.

use knotrel_storage::SourceProgress;

use crate::{GraphSync, StateVersion};

impl GraphSync {
    /// The graph's progress at this point, as recorded in a snapshot image.
    ///
    /// Read under the graph lock with the graph itself, it describes exactly
    /// the topology at the applied source position. **Experimental** (new in
    /// 1.3, ADR 0016).
    ///
    /// ```
    /// use knotrel_runtime::GraphSync;
    ///
    /// let mut sync = GraphSync::new(16);
    /// assert_eq!(sync.source_progress().generation, 0);
    /// sync.begin_generation("pg".into(), "e1".into(), "0/16".into())?;
    /// sync.increment_version();
    /// let progress = sync.source_progress();
    /// assert_eq!((progress.generation, progress.revision.as_str()), (1, "1"));
    /// assert_eq!(progress.source_position.as_deref(), Some("0/16"));
    /// assert_eq!(progress.delivery_sequence, 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn source_progress(&self) -> SourceProgress {
        SourceProgress {
            generation: self.generation(),
            revision: self.version().to_string(),
            source_id: self.source_id().map(str::to_owned),
            source_epoch: self.source_epoch().map(str::to_owned),
            source_position: self.source_position().map(str::to_owned),
            delivery_sequence: self.applied_delivery_sequence(),
        }
    }
}

/// Why a snapshot's progress cannot start a generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RestoreError {
    /// The snapshot has no generation, or no source ID, epoch or position:
    /// it does not describe a graph at a known source position.
    NoSourcePosition,
    /// The generation counter cannot advance.
    GenerationExhausted,
}

impl std::fmt::Display for RestoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoSourcePosition => "the snapshot has no source position to resume from",
            Self::GenerationExhausted => "the generation counter cannot advance",
        })
    }
}

impl std::error::Error for RestoreError {}

impl GraphSync {
    /// Publishes a new generation from a restored snapshot and returns its
    /// number. **Experimental** (new in 1.3, ADR 0016).
    ///
    /// Exactly like [`begin_generation`](Self::begin_generation) (an import)
    /// at the snapshot's source ID, epoch and applied position: the version
    /// and the applied delivery sequence restart at zero, the deduplication
    /// window is cleared and the status becomes `CatchingUp`, so the graph is
    /// never ready until a barrier proves it synchronized. The snapshot's own
    /// generation, revision and delivery sequence belong to the process that
    /// took it and are not carried over. On an error nothing changes.
    ///
    /// ```
    /// use knotrel_runtime::{GraphSync, SyncStatus};
    /// use knotrel_storage::SourceProgress;
    ///
    /// let progress = SourceProgress {
    ///     generation: 7,
    ///     revision: "42".into(),
    ///     source_id: Some("pg".into()),
    ///     source_epoch: Some("e1".into()),
    ///     source_position: Some("0/16".into()),
    ///     delivery_sequence: 9,
    /// };
    /// let mut sync = GraphSync::new(16);
    /// assert_eq!(sync.begin_restored_generation(&progress)?, 1);
    /// assert_eq!(sync.status(), SyncStatus::CatchingUp);
    /// assert_eq!(sync.source_position(), Some("0/16"));
    /// assert_eq!((sync.version().to_string().as_str(), sync.applied_delivery_sequence()), ("0", 0));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`RestoreError::NoSourcePosition`] if the snapshot has generation 0 or
    /// lacks a source ID, epoch or position; [`RestoreError::GenerationExhausted`]
    /// if the generation cannot advance.
    pub fn begin_restored_generation(
        &mut self,
        progress: &SourceProgress,
    ) -> Result<u64, RestoreError> {
        let (Some(source_id), Some(source_epoch), Some(source_position)) = (
            progress.source_id.as_ref(),
            progress.source_epoch.as_ref(),
            progress.source_position.as_ref(),
        ) else {
            return Err(RestoreError::NoSourcePosition);
        };
        if progress.generation == 0 {
            return Err(RestoreError::NoSourcePosition);
        }
        self.begin_generation(
            source_id.clone(),
            source_epoch.clone(),
            source_position.clone(),
        )
        .map_err(|_| RestoreError::GenerationExhausted)
    }
}

impl GraphSync {
    /// Resumes the generation of a graph moved here from another node, from
    /// the snapshot its previous owner took at the cutover, and returns its
    /// number. **Experimental** (new in 1.5, [ADR 0028] decision 3).
    ///
    /// Unlike [`begin_restored_generation`](Self::begin_restored_generation),
    /// the move continues the graph: the snapshot's generation, revision
    /// (state version), source ID, epoch and position, and applied delivery
    /// sequence all carry over, so the feeder resumes after them. The
    /// deduplication window starts empty and the status becomes
    /// `CatchingUp`: the graph is not ready until a barrier proves it
    /// synchronized. On an error nothing changes.
    ///
    /// ```
    /// use knotrel_runtime::{GraphSync, SyncStatus};
    /// use knotrel_storage::SourceProgress;
    ///
    /// let progress = SourceProgress {
    ///     generation: 7,
    ///     revision: "42".into(),
    ///     source_id: Some("pg".into()),
    ///     source_epoch: Some("e1".into()),
    ///     source_position: Some("0/16".into()),
    ///     delivery_sequence: 9,
    /// };
    /// let mut sync = GraphSync::new(16);
    /// assert_eq!(sync.resume_moved_generation(&progress)?, 7);
    /// assert_eq!(sync.status(), SyncStatus::CatchingUp);
    /// assert_eq!(sync.source_progress(), progress);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`RestoreError::NoSourcePosition`] if the snapshot has generation 0,
    /// lacks a source ID, epoch or position, or its revision is not a
    /// decimal.
    ///
    /// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
    pub fn resume_moved_generation(
        &mut self,
        progress: &SourceProgress,
    ) -> Result<u64, RestoreError> {
        let version = StateVersion::parse(&progress.revision);
        let (Some(source_id), Some(source_epoch), Some(source_position), Some(version), 1..) = (
            progress.source_id.clone(),
            progress.source_epoch.clone(),
            progress.source_position.clone(),
            version,
            progress.generation,
        ) else {
            return Err(RestoreError::NoSourcePosition);
        };
        let source = (source_id, source_epoch, source_position);
        self.resume(
            progress.generation,
            version,
            source,
            progress.delivery_sequence,
        );
        Ok(progress.generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_without_a_position_starts_nothing() {
        let mut sync = GraphSync::new(4);
        let mut progress = SourceProgress {
            generation: 3,
            revision: "5".into(),
            source_id: Some("pg".into()),
            source_epoch: Some("e".into()),
            source_position: None,
            delivery_sequence: 2,
        };
        assert_eq!(
            sync.begin_restored_generation(&progress),
            Err(RestoreError::NoSourcePosition)
        );
        progress.source_position = Some("p".into());
        progress.generation = 0;
        assert_eq!(
            sync.begin_restored_generation(&progress),
            Err(RestoreError::NoSourcePosition)
        );
        assert_eq!(sync.generation(), 0, "nothing changed");
        assert_eq!(sync.status(), crate::SyncStatus::Uninitialized);
        progress.generation = 3;
        assert_eq!(sync.begin_restored_generation(&progress), Ok(1));
        assert_eq!(sync.source_id(), Some("pg"));
        assert!(!RestoreError::GenerationExhausted.to_string().is_empty());
        assert!(!RestoreError::NoSourcePosition.to_string().is_empty());
    }

    #[test]
    fn a_moved_graph_resumes_only_from_a_known_position() {
        let mut sync = GraphSync::new(4);
        let mut progress = SourceProgress {
            generation: 0,
            revision: "5".into(),
            source_id: Some("pg".into()),
            source_epoch: Some("e".into()),
            source_position: Some("p".into()),
            delivery_sequence: 2,
        };
        assert_eq!(
            sync.resume_moved_generation(&progress),
            Err(RestoreError::NoSourcePosition)
        );
        progress.generation = 3;
        progress.revision = "five".into();
        assert_eq!(
            sync.resume_moved_generation(&progress),
            Err(RestoreError::NoSourcePosition)
        );
        assert_eq!(sync.generation(), 0, "nothing changed");
        progress.revision = "5".into();
        assert_eq!(sync.resume_moved_generation(&progress), Ok(3));
        assert_eq!(sync.applied_delivery_sequence(), 2);
    }
}
