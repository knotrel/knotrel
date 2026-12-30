//! A replica's copy: what it receives, keeps over a restart, and gives up.

use super::super::replica::Mark;
use super::*;

/// Records up to `to`, written in `epoch`.
fn commit_in(source: &mut Source, epoch: u64, to: u64) {
    for n in source.log.appended_position().get()..to {
        let record = LogRecord { epoch, ..record(n) };
        source.log.append(&record).unwrap();
        source.window.observe(&record).unwrap();
    }
    source.log.sync().unwrap();
}

/// A leader's log with epochs 2 (to 3) and 5 (to 6), and a checkpoint at 3.
fn leader() -> Source {
    let mut source = Source::new();
    commit_in(&mut source, 2, 3);
    source.checkpoint();
    commit_in(&mut source, 5, 6);
    source
}

fn receive_from(source: &Source, dir: &Path, copy_id: u128) -> ReplicaCopy {
    let bytes = checkpoint_bytes(&mut source.open().unwrap());
    let len = bytes.len() as u64;
    ReplicaCopy::receive(dir, GRAPH, copy_id, 2, &bytes[..], len, copy_options()).unwrap()
}

/// Sends `copy` everything it does not have, as the leader's fetch route does.
fn catch_up(source: &Source, copy: &ReplicaCopy) {
    let (_, bytes) = chunk_bytes(&source.open().unwrap(), copy.end(), None, u64::MAX);
    copy.receive_records(&bytes[..], bytes.len() as u64)
        .unwrap();
}

/// Up to where the leader finds its log and the copy's to be the same.
fn agreed(source: &Source, copy: &ReplicaCopy) -> Option<CommitPosition> {
    let end = source.log.durable_position();
    let epochs = source.log.epochs();
    epochs.agrees_until(end, &copy.log().epochs(), copy.end())
}

fn log_records(log: &dyn LogStore, after: u64) -> Vec<LogRecord> {
    let mut records = Vec::new();
    log.read_from(p(after), &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    records
}

#[test]
fn a_copy_follows_its_leader_over_a_restart() {
    let source = leader();
    let dir = TestDir::new();
    let copy = receive_from(&source, &dir.0, 7);
    // The empty log already agrees with the leader's, thanks to the epoch.
    assert_eq!((copy.end(), agreed(&source, &copy)), (p(3), Some(p(3))));
    catch_up(&source, &copy);
    assert_eq!((copy.end(), agreed(&source, &copy)), (p(6), Some(p(6))));

    drop(copy);
    let copy = ReplicaCopy::open(&dir.0, GRAPH, copy_options())
        .unwrap()
        .unwrap();
    assert_eq!((copy.copy_id(), copy.end()), (7, p(6)));
    assert_eq!(log_records(&**copy.log(), 3), source.records_after(3));
    assert_eq!(copy.log().epochs().last_epoch(), 5);
    assert_eq!(copy.checkpoints().checkpoints().unwrap().len(), 1);
    // A copy is not written over, and belongs to one graph.
    let again = ReplicaCopy::receive(&dir.0, GRAPH, 8, 2, &[][..], 0, copy_options());
    assert_eq!(again.err(), Some(TransferError::AlreadyExists));
    assert!(matches!(
        ReplicaCopy::open(&dir.0, "g_other", copy_options()),
        Err(TransferError::GraphMismatch { .. })
    ));
    assert!(format!("{copy:?}").contains("ready: true"));
}

#[test]
fn a_damaged_chunk_keeps_and_syncs_the_records_before_the_damage() {
    let source = leader();
    let dir = TestDir::new();
    let copy = receive_from(&source, &dir.0, 7);
    let (_, mut bytes) = chunk_bytes(&source.open().unwrap(), p(3), None, u64::MAX);
    *bytes.last_mut().unwrap() ^= 1;
    let damaged = copy.receive_records(&bytes[..], bytes.len() as u64);
    assert!(matches!(
        damaged,
        Err(TransferError::Log(WalError::Corrupt { .. }))
    ));
    assert_eq!(copy.end(), p(5));
    catch_up(&source, &copy);
    assert_eq!(copy.end(), p(6));
}

#[test]
fn records_the_leader_does_not_have_are_set_aside() {
    let source = leader();
    let dir = TestDir::new();
    let copy = receive_from(&source, &dir.0, 7);
    // What a leader of epoch 3 wrote and never committed.
    for n in 3..5 {
        let record = LogRecord {
            epoch: 3,
            ..record(n)
        };
        copy.log().append(&record).unwrap();
    }
    copy.log().sync().unwrap();
    assert_eq!(agreed(&source, &copy), Some(p(3)));
    // Never before a checkpoint, which holds committed records only.
    assert!(matches!(
        copy.set_aside_after(p(2)),
        Err(TransferError::InvalidState(_))
    ));
    let aside = copy.set_aside_after(p(3)).unwrap().unwrap();
    assert_eq!((aside.records, copy.end()), (2, p(3)));
    assert!(aside.file.exists());
    catch_up(&source, &copy);
    assert_eq!(agreed(&source, &copy), Some(p(6)));
}

/// A crash at any point leaves nothing, a copy that is not opened, or the
/// whole copy. Each can be deleted.
#[test]
fn a_crash_while_receiving_never_leaves_a_partial_copy() {
    let source = leader();
    let bytes = checkpoint_bytes(&mut source.open().unwrap());
    let mut incomplete = 0;
    for calls in 0.. {
        let dir = TestDir::new();
        std::fs::create_dir_all(&dir.0).unwrap();
        let fault = FaultFs::default();
        fault.crash_after(calls);
        let mark = Mark {
            graph_id: GRAPH.into(),
            copy_id: 7,
            ready: false,
        };
        let len = bytes.len() as u64;
        let new_fs = || Box::new(fault.clone()) as Box<dyn Fs>;
        let filled = ReplicaCopy::fill(&dir.0, mark, 2, &bytes[..], len, copy_options(), &new_fs);
        assert_eq!(filled.is_ok(), !fault.dead());
        drop(filled);
        match ReplicaCopy::open(&dir.0, GRAPH, copy_options()).unwrap() {
            Some(copy) => assert_eq!(agreed(&source, &copy), Some(p(3)), "after {calls} calls"),
            None => incomplete += 1,
        }
        assert_eq!(delete_replica_copy(&dir.0), Ok(true));
        assert_eq!(delete_replica_copy(&dir.0), Ok(false));
        if !fault.dead() {
            break;
        }
    }
    assert!(incomplete > 5, "{incomplete}");
}

#[test]
fn an_invalid_checkpoint_or_identifier_leaves_no_directory() {
    let source = leader();
    let dir = TestDir::new();
    let mut bytes = checkpoint_bytes(&mut source.open().unwrap());
    let receive = |graph: &str, bytes: &[u8]| {
        let len = bytes.len() as u64;
        let copy = ReplicaCopy::receive(&dir.0, graph, 7, 2, bytes, len, copy_options());
        assert!(!dir.0.exists());
        copy.unwrap_err()
    };
    assert_eq!(receive("", &bytes), TransferError::InvalidId);
    let other = receive("g_other", &bytes);
    assert!(matches!(other, TransferError::GraphMismatch { .. }));
    bytes[40] ^= 1;
    assert!(matches!(receive(GRAPH, &bytes), TransferError::Store(_)));
}

#[test]
fn a_mark_is_read_only_if_it_is_whole() {
    let mark = Mark {
        graph_id: GRAPH.into(),
        copy_id: u128::MAX - 1,
        ready: true,
    };
    let bytes = mark.encode();
    assert_eq!(Mark::decode(&bytes).unwrap(), mark);
    for len in 0..bytes.len() {
        assert!(Mark::decode(&bytes[..len]).is_err(), "{len} bytes");
    }
    // Any changed byte, also with a checksum that matches.
    let with_checksum = |mut bytes: Vec<u8>| {
        let end = bytes.len() - 4;
        let crc = crate::crc::crc32c(&bytes[..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
        Mark::decode(&bytes)
    };
    let changed = |at: usize, to: u8| {
        let mut bytes = bytes.clone();
        bytes[at] = to;
        assert!(Mark::decode(&bytes).is_err());
        with_checksum(bytes)
    };
    let corrupt = |kind| Err(TransferError::CorruptMark(kind));
    assert_eq!(changed(0, 0), corrupt(CorruptKind::BadMagic));
    let newer = TransferError::UnsupportedMarkVersion { found: 2 };
    assert_eq!(changed(8, 2), Err(newer));
    assert_eq!(changed(10, 1), corrupt(CorruptKind::UnknownFlags));
    assert_eq!(changed(12, 3), corrupt(CorruptKind::InvalidValue));
    assert_eq!(changed(29, 1), corrupt(CorruptKind::LengthMismatch));
    assert_eq!(changed(31, 0xff), corrupt(CorruptKind::InvalidText));

    // A damaged or oversized mark is an error, and still marks a copy.
    let dir = TestDir::new();
    std::fs::create_dir_all(&dir.0).unwrap();
    for bytes in [vec![1; 40], vec![1; 4096]] {
        std::fs::write(dir.0.join(REPLICA_MARK_FILE), bytes).unwrap();
        let opened = ReplicaCopy::open(&dir.0, GRAPH, copy_options());
        assert!(matches!(opened, Err(TransferError::CorruptMark(_))));
    }
    assert_eq!(delete_replica_copy(&dir.0), Ok(true));
}

#[test]
fn a_directory_without_a_mark_is_not_deleted() {
    let dir = TestDir::new();
    std::fs::create_dir_all(dir.0.join(WAL_DIR)).unwrap();
    let opened = ReplicaCopy::open(&dir.0, GRAPH, copy_options());
    assert!(opened.unwrap().is_none());
    assert_eq!(
        delete_replica_copy(&dir.0),
        Err(TransferError::NotAMigrationCopy)
    );
    assert!(dir.0.join(WAL_DIR).exists());
}

/// The files of a graph that this node led, linked into a copy: it goes on
/// from where it was, and the graph's own files stay.
#[test]
fn a_graph_becomes_the_copy_of_a_new_leader() {
    let source = leader();
    let (led, dir) = (TestDir::new(), TestDir::new());
    let before = receive_from(&source, &led.0, 7);
    catch_up(&source, &before);
    drop(before);
    let (wal, snapshots) = (led.0.join(WAL_DIR), led.0.join(SNAPSHOTS_DIR));
    let take = |id: &str| ReplicaCopy::take_back(&dir.0, id, 9, &wal, &snapshots, copy_options());
    assert_eq!(take("").err(), Some(TransferError::InvalidId));
    let copy = take(GRAPH).unwrap();
    assert_eq!((copy.copy_id(), copy.end()), (9, p(6)));
    assert_eq!(agreed(&source, &copy), Some(p(6)));
    assert_eq!(take(GRAPH).err(), Some(TransferError::AlreadyExists));

    // What the new leader does not have goes, and the copy opens again.
    copy.set_aside_after(p(3)).unwrap().unwrap();
    drop(copy);
    assert!(delete_replica_copy(&led.0).unwrap());
    let copy = ReplicaCopy::open(&dir.0, GRAPH, copy_options()).unwrap();
    assert_eq!(copy.unwrap().end(), p(3));
}
