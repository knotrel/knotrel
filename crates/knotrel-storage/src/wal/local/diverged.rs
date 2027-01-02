//! Removing the end of a replica's log that its leader does not have
//! (ADR 0038 decision 7).

use std::path::PathBuf;

use super::{
    CommitPosition, Fs, IoOp, LocalLogStore, MutexGuard, Next, RECORD_AT, Segment, SegmentReader,
    State, TEMP_SUFFIX, WalError, encode_header, encode_record, remove_if_present, segment_name,
};
use crate::error::CorruptKind;

/// What [`LocalLogStore::set_aside_after`] took out of the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetAside {
    /// The position the log now ends at.
    pub from: CommitPosition,
    /// The position it ended at.
    pub to: CommitPosition,
    /// Number of records taken out.
    pub records: u64,
    /// The file that holds them, in the log directory.
    pub file: PathBuf,
}

impl LocalLogStore {
    /// Takes the records after `position` out of the log and keeps them in a
    /// file `diverged-<from>-<to>-<epoch>.knrw` in the log directory, a log
    /// segment that is never read back into the log. `None` if the log
    /// already ends at `position`.
    ///
    /// For the log of a replica whose leader does not have those records
    /// ([`EpochHistory::agrees_until`](super::super::EpochHistory::agrees_until)
    /// gives the position). The caller makes sure that none of them was
    /// committed or applied, that no checkpoint is after `position`, and
    /// that nothing else uses the log meanwhile.
    ///
    /// The file is durable before the log changes. Then segments go, newest
    /// first, so a crash leaves a contiguous log that ends somewhere after
    /// `position`. Calling this again finishes the work, and puts what was
    /// left into a second file.
    ///
    /// Reads the segments that hold the records and writes them once:
    /// `O(bytes)`, memory for one record.
    ///
    /// # Errors
    ///
    /// - [`WalError::PositionUnavailable`] if `position` is outside the log;
    /// - [`WalError::InvalidRecord`] if no record ends at `position`, or a
    ///   truncation hold is after it;
    /// - [`WalError::Io`] or [`WalError::Corrupt`] if the records cannot be
    ///   read or the file cannot be written: the log is unchanged;
    /// - [`WalError::Io`] if the log cannot be shortened: the store is then
    ///   failed;
    /// - [`WalError::Failed`] if the store already failed.
    pub fn set_aside_after(&self, position: CommitPosition) -> Result<Option<SetAside>, WalError> {
        let mut state = self.lock_state();
        state.check_usable()?;
        let (first, last) = (state.first(), state.last().end);
        if position < first || position > last {
            return Err(WalError::PositionUnavailable {
                requested: position,
                first,
                last,
            });
        }
        if position == last {
            return Ok(None);
        }
        if state.holds.values().any(|&hold| hold > position) {
            return Err(WalError::InvalidRecord(
                "a truncation hold is after the position".into(),
            ));
        }
        self.sync_active(&mut state)?;
        // The segment that will be the last one: the newest that starts at or
        // before the position.
        let keep = state
            .segments
            .iter()
            .rposition(|segment| segment.base <= position)
            .expect("the first segment starts at or before the position");
        let epoch = state.epochs.last_epoch();
        let name = format!(
            "diverged-{:0width$}-{:0width$}-{epoch}.knrw",
            position.get(),
            last.get(),
            width = super::POSITION_DIGITS,
        );
        let (kept, records) = self.copy_after(&state, keep, position, &name)?;
        self.shorten(&mut state, keep, kept)
            .map_err(|error| state.fail(error))?;
        state.epochs.drop_after(position);
        Ok(Some(SetAside {
            from: position,
            to: last,
            records,
            file: self.dir.join(name),
        }))
    }

    /// Writes the records after `position` to the file `name`, durably.
    /// Returns what stays of the segment `keep`, and the records written.
    fn copy_after(
        &self,
        state: &MutexGuard<'_, State>,
        keep: usize,
        position: CommitPosition,
        name: &str,
    ) -> Result<(Segment, u64), WalError> {
        let target = self.dir.join(name);
        let temp = self.dir.join(format!("{name}{TEMP_SUFFIX}"));
        let fs: &dyn Fs = self.fs.as_ref();
        // Left by an earlier call that crashed.
        remove_if_present(fs, &temp).map_err(|e| WalError::io(IoOp::Remove, &e))?;
        let written = (|| {
            let mut file = fs
                .create_new(&temp)
                .map_err(|e| WalError::io(IoOp::Create, &e))?;
            let mut put = |bytes: &[u8]| {
                file.write_all(bytes)
                    .map_err(|e| WalError::io(IoOp::Write, &e))
            };
            let base_epoch = state.epochs.epoch_at(position);
            put(&encode_header(
                position,
                &self.graph_id,
                state.epochs.is_tagged().then_some(base_epoch),
            ))?;
            let mut kept = None;
            let mut records = 0;
            for segment in &state.segments[keep..] {
                let (reader, _) = fs
                    .open(&self.dir.join(segment_name(segment.base)))
                    .map_err(|e| WalError::io(IoOp::Open, &e))?;
                let mut reader = SegmentReader::new(reader, segment.size, segment.base);
                reader.header(&self.graph_id)?;
                let mut stays = Segment::empty(segment.base, reader.position(), segment.epochs);
                loop {
                    match reader.next(u64::from(self.options.max_record_bytes))? {
                        Next::End => break,
                        Next::Record { record, .. } if record.after <= position => {
                            stays.add(record.after, reader.position());
                        }
                        Next::Record { record, .. } => {
                            if record.before < position {
                                return Err(WalError::InvalidRecord(RECORD_AT.into()));
                            }
                            put(&encode_record(&record))?;
                            records += 1;
                        }
                        Next::Torn { offset, kind } => {
                            return Err(WalError::Corrupt {
                                segment: segment.base,
                                offset,
                                kind,
                            });
                        }
                    }
                }
                stays.mark_durable();
                kept.get_or_insert(stays);
            }
            file.sync().map_err(|e| WalError::io(IoOp::Sync, &e))?;
            drop(file);
            fs.rename(&temp, &target)
                .map_err(|e| WalError::io(IoOp::Rename, &e))?;
            fs.sync_dir(&self.dir)
                .map_err(|e| WalError::io(IoOp::SyncDir, &e))?;
            kept.map(|kept| (kept, records)).ok_or(WalError::Corrupt {
                segment: position,
                offset: 0,
                kind: CorruptKind::PositionGap,
            })
        })();
        if written.is_err() {
            let _ = fs.remove(&temp);
        }
        written
    }

    /// Removes the segments after `keep`, newest first, and cuts `keep` down
    /// to `kept`.
    fn shorten(&self, state: &mut State, keep: usize, kept: Segment) -> Result<(), WalError> {
        // Closed first: Windows does not remove an open file.
        state.active = None;
        while state.segments.len() > keep + 1 {
            let path = self.dir.join(segment_name(state.last().base));
            remove_if_present(self.fs.as_ref(), &path)
                .map_err(|e| WalError::io(IoOp::Remove, &e))?;
            self.fs
                .sync_dir(&self.dir)
                .map_err(|e| WalError::io(IoOp::SyncDir, &e))?;
            state.segments.pop();
        }
        let mut file = self
            .fs
            .open_append(&self.dir.join(segment_name(kept.base)))
            .map_err(|e| WalError::io(IoOp::Open, &e))?;
        file.set_len(kept.size)
            .map_err(|e| WalError::io(IoOp::Truncate, &e))?;
        file.sync().map_err(|e| WalError::io(IoOp::Sync, &e))?;
        *state.last_mut() = kept;
        state.active = Some(file);
        Ok(())
    }
}
