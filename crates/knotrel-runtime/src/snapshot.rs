//! Snapshot hooks of the synchronization state (ADR 0016).
//!
//! The runtime copies only what [`GraphSync`] owns: generation, revision,
//! source coordinates and the applied delivery sequence. Nodes and edges stay
//! with the embedder, which owns the engine.

use knotrel_storage::SourceProgress;

use crate::GraphSync;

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
