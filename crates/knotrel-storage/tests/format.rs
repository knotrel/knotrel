//! Format properties through the public API: round trip, deterministic bytes,
//! detection of truncation and corruption, bounded validation and source and
//! sink rules.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};

use knotrel_storage::{
    CorruptKind, EdgeRecord, GraphConfig, GraphIdentity, ImageCollector, ImageError, ImageHeader,
    ImageLimits, ImageSink, ImageSource, IoOp, Limit, LogicalImage, MAX_METADATA_ENTRIES,
    MAX_METADATA_KEY_BYTES, MAX_TEXT_BYTES, MAX_TOKEN_BYTES, NodeRecord, SourceProgress,
    StoreError, decode, encode,
};

fn config() -> GraphConfig {
    GraphConfig {
        engine: "cluster-forest".into(),
        authority: "external".into(),
        persistence: "snapshot".into(),
        max_nodes: Some(100_000),
        max_edges: None,
        topology_lifecycle: true,
    }
}

fn identity() -> GraphIdentity {
    GraphIdentity {
        store_key: vec![0, 1, 2, 255],
        tenant_id: Some("tenant-a".into()),
        graph_id: "g-01".into(),
        metadata: BTreeMap::from([
            ("team".to_owned(), "routing".to_owned()),
            ("env".to_owned(), "staging".to_owned()),
        ]),
    }
}

fn progress() -> SourceProgress {
    SourceProgress {
        generation: 7,
        revision: "123456789012345678901234567890".into(),
        source_id: Some("orders-db".into()),
        source_epoch: Some("épоch-1".into()),
        source_position: Some("0/16B3740".into()),
        delivery_sequence: u64::MAX,
    }
}

/// Nodes 1..=n (some inactive, some isolated), a ring of edges over the first
/// half with some disabled.
fn records(n: u64) -> (Vec<NodeRecord>, Vec<EdgeRecord>) {
    let nodes = (1..=n)
        .map(|id| NodeRecord {
            id: id * 3,
            active: id % 5 != 0,
        })
        .collect();
    let half = n / 2;
    let edges = (1..half)
        .map(|i| EdgeRecord::new(i * 3, (i + 1) * 3, i % 4 != 0).unwrap())
        .chain(EdgeRecord::new(3, half * 3, true).filter(|_| half > 2))
        .collect();
    (nodes, edges)
}

fn image(n: u64) -> LogicalImage {
    let (nodes, edges) = records(n);
    LogicalImage::new(identity(), config(), progress(), nodes, edges).unwrap()
}

fn bytes_of(image: &LogicalImage) -> Vec<u8> {
    let mut bytes = Vec::new();
    let written = encode(&mut image.source(), &mut bytes).unwrap();
    assert_eq!(written, bytes.len() as u64);
    bytes
}

fn decode_bytes(bytes: &[u8], sink: &mut dyn ImageSink) -> Result<ImageHeader, StoreError> {
    decode(bytes, bytes.len() as u64, &ImageLimits::default(), sink)
}

fn round_trip(image: &LogicalImage) -> LogicalImage {
    let bytes = bytes_of(image);
    let mut collector = ImageCollector::new();
    let header = decode_bytes(&bytes, &mut collector).unwrap();
    assert_eq!(&header, image.header());
    collector.into_image().unwrap()
}

/// Deterministic permutation (Fisher–Yates with a fixed LCG).
fn shuffle<T>(items: &mut [T], seed: u64) {
    let mut state = seed;
    for i in (1..items.len()).rev() {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        items.swap(i, (state >> 33) as usize % (i + 1));
    }
}

#[test]
fn round_trip_preserves_every_field() {
    for n in [0, 1, 2, 7, 100, 1000] {
        let original = image(n);
        assert_eq!(round_trip(&original), original, "n = {n}");
    }
    // Isolates, inactive nodes and disabled edges are all present.
    let original = image(100);
    assert!(original.nodes().iter().any(|node| !node.active));
    assert!(original.edges().iter().any(|edge| !edge.enabled));
    assert!(original.nodes().iter().any(|node| {
        !original
            .edges()
            .iter()
            .any(|edge| edge.low == node.id || edge.high == node.id)
    }));
}

#[test]
fn round_trip_of_empty_and_default_headers() {
    let minimal = LogicalImage::new(
        GraphIdentity::default(),
        GraphConfig {
            engine: "compact-bfs".into(),
            authority: "direct".into(),
            persistence: "none".into(),
            ..GraphConfig::default()
        },
        SourceProgress::default(),
        [],
        [],
    )
    .unwrap();
    assert_eq!(round_trip(&minimal), minimal);
}

#[test]
fn round_trip_at_every_bound() {
    let long = "x".repeat(MAX_TEXT_BYTES);
    let metadata = (0..MAX_METADATA_ENTRIES)
        .map(|i| {
            (
                format!("{i:0width$}", width = MAX_METADATA_KEY_BYTES),
                long.clone(),
            )
        })
        .collect();
    let identity = GraphIdentity {
        store_key: vec![0xAB; MAX_TEXT_BYTES],
        tenant_id: Some(long.clone()),
        graph_id: long.clone(),
        metadata,
    };
    let token = "a".repeat(MAX_TOKEN_BYTES);
    let config = GraphConfig {
        engine: token.clone(),
        authority: token.clone(),
        persistence: token,
        max_nodes: Some(u64::MAX),
        max_edges: Some(0),
        topology_lifecycle: false,
    };
    let progress = SourceProgress {
        generation: u64::MAX,
        revision: "9".repeat(MAX_TEXT_BYTES),
        source_id: Some(long.clone()),
        source_epoch: Some(long.clone()),
        source_position: Some(long),
        delivery_sequence: u64::MAX,
    };
    let nodes = [0, u64::MAX].map(|id| NodeRecord { id, active: false });
    let edges = EdgeRecord::new(u64::MAX, 0, false);
    let original = LogicalImage::new(identity, config, progress, nodes, edges).unwrap();
    assert_eq!(round_trip(&original), original);
}

/// The same logical image gives the same bytes whatever the insertion order
/// of nodes, edges (and their orientation) and metadata.
#[test]
fn same_image_same_bytes_regardless_of_insertion_order() {
    let reference = bytes_of(&image(500));
    for seed in 1..=20 {
        let (mut nodes, mut edges) = records(500);
        shuffle(&mut nodes, seed);
        shuffle(&mut edges, seed + 1000);
        if seed % 2 == 0 {
            for edge in &mut edges {
                std::mem::swap(&mut edge.low, &mut edge.high);
            }
        }
        let mut metadata: Vec<(String, String)> = identity().metadata.into_iter().collect();
        metadata.reverse();
        let identity = GraphIdentity {
            metadata: metadata.into_iter().collect(),
            ..identity()
        };
        let reordered = LogicalImage::new(identity, config(), progress(), nodes, edges).unwrap();
        assert_eq!(bytes_of(&reordered), reference, "seed {seed}");
    }
    // Encoding twice gives the same bytes; a different image does not.
    assert_eq!(bytes_of(&image(500)), reference);
    assert_ne!(bytes_of(&image(499)), reference);
    let mut flipped = records(500);
    flipped.0[10].active = !flipped.0[10].active;
    let other = LogicalImage::new(identity(), config(), progress(), flipped.0, flipped.1).unwrap();
    assert_ne!(bytes_of(&other), reference);
}

/// A sink that records what the decoder called.
#[derive(Default)]
struct Recorder {
    began: bool,
    records: usize,
    finished: bool,
    reject_at: Option<usize>,
    cancel_at: Option<usize>,
}

impl Recorder {
    fn step(&mut self) -> Result<(), ImageError> {
        if Some(self.records) == self.reject_at {
            return Err(ImageError::Rejected("unknown engine".into()));
        }
        if Some(self.records) == self.cancel_at {
            return Err(ImageError::Cancelled);
        }
        self.records += 1;
        Ok(())
    }
}

impl ImageSink for Recorder {
    fn begin(&mut self, _header: &ImageHeader) -> Result<(), ImageError> {
        self.began = true;
        Ok(())
    }
    fn node(&mut self, _node: NodeRecord) -> Result<(), ImageError> {
        self.step()
    }
    fn edge(&mut self, _edge: EdgeRecord) -> Result<(), ImageError> {
        self.step()
    }
    fn finish(&mut self) -> Result<(), ImageError> {
        self.finished = true;
        Ok(())
    }
}

/// Every truncation is detected and never reaches `finish`.
#[test]
fn every_truncation_is_detected() {
    let bytes = bytes_of(&image(40));
    for len in 0..bytes.len() {
        let mut sink = Recorder::default();
        let result = decode(
            &bytes[..len],
            len as u64,
            &ImageLimits::default(),
            &mut sink,
        );
        assert!(result.is_err(), "length {len} accepted");
        assert!(!sink.finished, "length {len} finished");
    }
    // Declaring the full length over truncated bytes is detected as well.
    for len in [0, 16, bytes.len() / 2, bytes.len() - 1] {
        let mut sink = Recorder::default();
        let result = decode(
            &bytes[..len],
            bytes.len() as u64,
            &ImageLimits::default(),
            &mut sink,
        );
        assert_eq!(result, Err(StoreError::Corrupt(CorruptKind::Truncated)));
        assert!(!sink.finished);
    }
}

/// Appended bytes are detected too.
#[test]
fn trailing_bytes_are_detected() {
    let mut bytes = bytes_of(&image(10));
    bytes.push(0);
    let mut sink = Recorder::default();
    assert_eq!(
        decode_bytes(&bytes, &mut sink),
        Err(StoreError::Corrupt(CorruptKind::LengthMismatch))
    );
    assert!(!sink.began && !sink.finished);
}

/// Every single-bit corruption is detected and never reaches `finish`.
#[test]
fn every_bit_flip_is_detected() {
    let bytes = bytes_of(&image(12));
    for byte in 0..bytes.len() {
        for bit in 0..8 {
            let mut corrupt = bytes.clone();
            corrupt[byte] ^= 1 << bit;
            let mut sink = Recorder::default();
            let result = decode_bytes(&corrupt, &mut sink);
            assert!(result.is_err(), "flip of byte {byte} bit {bit} accepted");
            assert!(!sink.finished, "flip of byte {byte} bit {bit} finished");
        }
    }
}

#[test]
fn foreign_bytes_are_rejected_before_the_body() {
    let mut sink = Recorder::default();
    let foreign = b"PK\x03\x04 not a snapshot, but long enough to hold a header";
    assert_eq!(
        decode_bytes(foreign, &mut sink),
        Err(StoreError::Corrupt(CorruptKind::BadMagic))
    );
    let mut bytes = bytes_of(&image(3));
    bytes[13] ^= 0xFF; // header checksum
    assert_eq!(
        decode_bytes(&bytes, &mut sink),
        Err(StoreError::Corrupt(CorruptKind::HeaderChecksum))
    );
    assert!(!sink.began);
}

/// Limits are checked before the sink sees anything.
#[test]
fn limits_are_checked_before_the_sink_begins() {
    let bytes = bytes_of(&image(50));
    let cases = [
        (
            ImageLimits {
                max_nodes: Some(49),
                max_edges: None,
            },
            StoreError::LimitExceeded {
                what: Limit::Nodes,
                limit: 49,
                found: 50,
            },
        ),
        (
            ImageLimits {
                max_nodes: Some(50),
                max_edges: Some(3),
            },
            StoreError::LimitExceeded {
                what: Limit::Edges,
                limit: 3,
                found: 25,
            },
        ),
    ];
    for (limits, expected) in cases {
        let mut sink = Recorder::default();
        assert_eq!(
            decode(&bytes[..], bytes.len() as u64, &limits, &mut sink),
            Err(expected)
        );
        assert!(!sink.began);
    }
    let exact = ImageLimits {
        max_nodes: Some(50),
        max_edges: Some(25),
    };
    let mut sink = Recorder::default();
    decode(&bytes[..], bytes.len() as u64, &exact, &mut sink).unwrap();
    assert!(sink.finished);
}

/// A corrupt count can never make a sink reserve more than the file holds:
/// counts must match the file length exactly before `begin`.
#[test]
fn huge_declared_counts_are_rejected_before_the_sink_begins() {
    let original = image(4);
    let bytes = bytes_of(&original);
    let header = original.header();
    // The node count is the first of two u64 counts before the node and edge
    // records and the trailer.
    let records = header.node_count as usize * 9 + header.edge_count as usize * 17;
    let count_at = bytes.len() - 12 - records - 16;
    for count in [5, u64::MAX / 9, u64::MAX] {
        let mut corrupt = bytes.clone();
        corrupt[count_at..count_at + 8].copy_from_slice(&count.to_le_bytes());
        let mut sink = Recorder::default();
        assert_eq!(
            decode_bytes(&corrupt, &mut sink),
            Err(StoreError::Corrupt(CorruptKind::LengthMismatch))
        );
        assert!(!sink.began);
    }
}

#[test]
fn sink_rejection_and_cancellation_are_reported() {
    let bytes = bytes_of(&image(10));
    let mut sink = Recorder {
        reject_at: Some(3),
        ..Recorder::default()
    };
    assert_eq!(
        decode_bytes(&bytes, &mut sink),
        Err(StoreError::Rejected("unknown engine".into()))
    );
    assert!(!sink.finished);
    let mut sink = Recorder {
        cancel_at: Some(12),
        ..Recorder::default()
    };
    assert_eq!(decode_bytes(&bytes, &mut sink), Err(StoreError::Cancelled));
    assert!(!sink.finished);
}

/// A hand-written source, to break the source rules on purpose.
struct RawSource {
    header: ImageHeader,
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
    cancel_after_nodes: Option<usize>,
    produced: usize,
}

impl RawSource {
    fn new(nodes: &[u64], edges: &[(u64, u64)]) -> Self {
        Self {
            header: ImageHeader {
                identity: identity(),
                config: config(),
                progress: progress(),
                node_count: nodes.len() as u64,
                edge_count: edges.len() as u64,
            },
            nodes: nodes
                .iter()
                .rev()
                .map(|&id| NodeRecord { id, active: true })
                .collect(),
            edges: edges
                .iter()
                .rev()
                .map(|&(low, high)| EdgeRecord {
                    low,
                    high,
                    enabled: true,
                })
                .collect(),
            cancel_after_nodes: None,
            produced: 0,
        }
    }
}

impl ImageSource for RawSource {
    fn header(&mut self) -> Result<ImageHeader, ImageError> {
        Ok(self.header.clone())
    }
    fn next_node(&mut self) -> Result<Option<NodeRecord>, ImageError> {
        if self.cancel_after_nodes == Some(self.produced) {
            return Err(ImageError::Cancelled);
        }
        self.produced += 1;
        Ok(self.nodes.pop())
    }
    fn next_edge(&mut self) -> Result<Option<EdgeRecord>, ImageError> {
        Ok(self.edges.pop())
    }
}

fn encode_raw(mut source: RawSource) -> Result<u64, StoreError> {
    encode(&mut source, Vec::new())
}

fn invalid(result: Result<u64, StoreError>) -> bool {
    matches!(result, Err(StoreError::InvalidImage(_)))
}

#[test]
fn sources_that_break_the_rules_are_refused() {
    assert!(encode_raw(RawSource::new(&[1, 2, 3], &[(1, 2), (2, 3)])).is_ok());
    // Order and duplicates.
    assert!(invalid(encode_raw(RawSource::new(&[2, 1], &[]))));
    assert!(invalid(encode_raw(RawSource::new(&[1, 1], &[]))));
    assert!(invalid(encode_raw(RawSource::new(
        &[1, 2, 3],
        &[(2, 3), (1, 2)]
    ))));
    assert!(invalid(encode_raw(RawSource::new(
        &[1, 2],
        &[(1, 2), (1, 2)]
    ))));
    // Canonical form, self-loops and endpoints.
    assert!(invalid(encode_raw(RawSource::new(&[1, 2], &[(2, 1)]))));
    assert!(invalid(encode_raw(RawSource::new(&[1, 2], &[(1, 1)]))));
    assert!(invalid(encode_raw(RawSource::new(&[1, 2], &[(1, 9)]))));
    // Counts that do not match the records.
    for (nodes, edges) in [(1, 0), (-1, 0), (0, 1), (0, -1)] {
        let mut source = RawSource::new(&[1, 2], &[(1, 2)]);
        source.header.node_count = (2 + nodes) as u64;
        source.header.edge_count = (1 + edges) as u64;
        assert!(invalid(encode_raw(source)), "{nodes} {edges}");
    }
    // Header bounds and syntax.
    let mutations: Vec<fn(&mut ImageHeader)> = vec![
        |h| h.config.engine = "Compact BFS".into(),
        |h| h.config.authority = String::new(),
        |h| h.config.persistence = "p".repeat(MAX_TOKEN_BYTES + 1),
        |h| h.progress.revision = "007".into(),
        |h| h.progress.revision = String::new(),
        |h| h.progress.source_position = Some("p".repeat(MAX_TEXT_BYTES + 1)),
        |h| h.identity.tenant_id = Some("t".repeat(MAX_TEXT_BYTES + 1)),
        |h| h.identity.store_key = vec![0; MAX_TEXT_BYTES + 1],
        |h| {
            h.identity.metadata.insert(String::new(), "v".into());
        },
        |h| {
            h.identity.metadata = (0..=MAX_METADATA_ENTRIES)
                .map(|i| (i.to_string(), String::new()))
                .collect();
        },
    ];
    for (i, mutate) in mutations.into_iter().enumerate() {
        let mut source = RawSource::new(&[1], &[]);
        mutate(&mut source.header);
        assert!(invalid(encode_raw(source)), "mutation {i}");
    }
    // LogicalImage refuses the same header problems.
    let bad = GraphConfig {
        engine: "BFS".into(),
        ..config()
    };
    assert!(matches!(
        LogicalImage::new(identity(), bad, progress(), [], []),
        Err(StoreError::InvalidImage(_))
    ));
}

#[test]
fn source_cancellation_is_reported() {
    let mut source = RawSource::new(&[1, 2, 3], &[]);
    source.cancel_after_nodes = Some(2);
    assert_eq!(encode_raw(source), Err(StoreError::Cancelled));
}

#[test]
fn logical_image_refuses_invalid_records() {
    let node = |id| NodeRecord { id, active: true };
    let edge = |low, high| EdgeRecord {
        low,
        high,
        enabled: true,
    };
    let build = |nodes: Vec<NodeRecord>, edges: Vec<EdgeRecord>| {
        LogicalImage::new(identity(), config(), progress(), nodes, edges)
    };
    assert!(build(vec![node(1), node(1)], vec![]).is_err());
    assert!(build(vec![node(1)], vec![edge(1, 1)]).is_err());
    assert!(build(vec![node(1), node(2)], vec![edge(1, 2), edge(2, 1)]).is_err());
    assert!(build(vec![node(1)], vec![edge(1, 2)]).is_err());
    assert!(ImageCollector::new().into_image().is_err());
}

/// The local default tenant (no name) and a named tenant, even one called
/// "default" or "", are distinct images with distinct bytes.
#[test]
fn local_default_tenant_is_distinct_from_any_named_tenant() {
    let with_tenant = |tenant_id: Option<&str>| {
        let identity = GraphIdentity {
            tenant_id: tenant_id.map(str::to_owned),
            graph_id: "default".into(),
            ..GraphIdentity::default()
        };
        LogicalImage::new(identity, config(), progress(), [], []).unwrap()
    };
    let local = with_tenant(None);
    let images = [with_tenant(Some("default")), with_tenant(Some(""))];
    for named in &images {
        assert_ne!(bytes_of(named), bytes_of(&local));
        assert_eq!(round_trip(named), *named);
    }
    assert_eq!(round_trip(&local).header().identity.tenant_id, None);
}

/// Both values of the topology lifecycle flag survive a round trip.
#[test]
fn topology_lifecycle_flag_round_trips() {
    for topology_lifecycle in [false, true] {
        let (nodes, edges) = records(4);
        let config = GraphConfig {
            topology_lifecycle,
            ..config()
        };
        let image = LogicalImage::new(identity(), config, progress(), nodes, edges).unwrap();
        assert_eq!(round_trip(&image), image);
    }
}

#[test]
fn overlong_revision_is_refused() {
    let progress = SourceProgress {
        revision: "1".repeat(MAX_TEXT_BYTES + 1),
        ..progress()
    };
    let result = LogicalImage::new(
        identity(),
        config(),
        progress,
        Vec::<NodeRecord>::new(),
        Vec::<EdgeRecord>::new(),
    );
    assert!(matches!(result, Err(StoreError::InvalidImage(_))));
}

/// A writer or reader that fails.
struct Failing;

impl Write for Failing {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::StorageFull.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Read for Failing {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

/// Failures of the underlying writer and reader are I/O errors, never
/// corruption.
#[test]
fn io_failures_are_reported() {
    let image = image(4);
    assert_eq!(
        encode(&mut image.source(), Failing),
        Err(StoreError::Io {
            op: IoOp::Write,
            kind: io::ErrorKind::StorageFull
        })
    );
    let len = bytes_of(&image).len() as u64;
    let mut collector = ImageCollector::new();
    assert_eq!(
        decode(Failing, len, &ImageLimits::default(), &mut collector).err(),
        Some(StoreError::Io {
            op: IoOp::Read,
            kind: io::ErrorKind::PermissionDenied
        })
    );
    assert!(!collector.is_finished());
}
