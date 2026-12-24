//! The logical image: what a snapshot contains, independent of any engine.

use std::collections::BTreeMap;

use crate::error::{ImageError, StoreError};

/// Maximum length in bytes of every free text field (tenant ID, graph ID,
/// metadata value, revision, source ID, source epoch, source position) and of
/// the store key.
pub const MAX_TEXT_BYTES: usize = 256;
/// Maximum length in bytes of a token (engine, authority, persistence).
/// Tokens are 1 to this many bytes of `a`–`z`, `0`–`9` and `-`.
pub const MAX_TOKEN_BYTES: usize = 32;
/// Maximum number of metadata entries.
pub const MAX_METADATA_ENTRIES: usize = 32;
/// Maximum length in bytes of a metadata key (1 to this many bytes of UTF-8).
pub const MAX_METADATA_KEY_BYTES: usize = 64;

/// Which graph an image belongs to.
///
/// Recorded so a restore can check that a snapshot belongs to the graph being
/// restored; the store itself does not interpret these values.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct GraphIdentity {
    /// Opaque key under which the owner stores this graph's snapshots, at most
    /// [`MAX_TEXT_BYTES`] bytes.
    pub store_key: Vec<u8>,
    /// Owning tenant: `None` for the runtime's local default tenant (which
    /// has no name), or a named tenant's ID, UTF-8, at most
    /// [`MAX_TEXT_BYTES`] bytes. Kept distinct so a named tenant can never be
    /// confused with the local default one.
    pub tenant_id: Option<String>,
    /// Graph ID, UTF-8, at most [`MAX_TEXT_BYTES`] bytes.
    pub graph_id: String,
    /// Bounded graph metadata: at most [`MAX_METADATA_ENTRIES`] entries, keys
    /// of 1 to [`MAX_METADATA_KEY_BYTES`] bytes, values of at most
    /// [`MAX_TEXT_BYTES`] bytes. Encoded in key order, so insertion order never
    /// changes the bytes.
    pub metadata: BTreeMap<String, String>,
}

/// The graph's configuration fixed at creation.
///
/// Engine, authority and persistence are tokens (for example `compact-bfs`,
/// `external`, `snapshot`) that the runtime maps to its own types; the store
/// does not interpret them, so a new value does not change the format.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct GraphConfig {
    /// Engine token, as `knotrel_core::EngineConfig::as_str`.
    pub engine: String,
    /// Authority token (ADR 0016: `direct`, `external`).
    pub authority: String,
    /// Persistence token (ADR 0016: `none`, `snapshot`).
    pub persistence: String,
    /// Maximum number of nodes, `None` for unlimited.
    pub max_nodes: Option<u64>,
    /// Maximum number of edges, `None` for unlimited.
    pub max_edges: Option<u64>,
    /// Whether node and edge lifecycle (activation flags) is enabled.
    pub topology_lifecycle: bool,
}

/// The graph's progress at the snapshot point.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SourceProgress {
    /// Graph generation.
    pub generation: u64,
    /// Graph revision (state version) as canonical decimal digits: `0` or a
    /// digit string without leading zeros, at most [`MAX_TEXT_BYTES`] digits.
    pub revision: String,
    /// Source identity, if the graph has one.
    pub source_id: Option<String>,
    /// Source epoch, if any.
    pub source_epoch: Option<String>,
    /// Applied source position, if any: a restore resumes after it.
    pub source_position: Option<String>,
    /// Applied delivery sequence.
    pub delivery_sequence: u64,
}

impl Default for SourceProgress {
    fn default() -> Self {
        Self {
            generation: 0,
            revision: "0".to_owned(),
            source_id: None,
            source_epoch: None,
            source_position: None,
            delivery_sequence: 0,
        }
    }
}

/// Everything in an image except its nodes and edges.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct ImageHeader {
    /// Graph identity.
    pub identity: GraphIdentity,
    /// Graph configuration.
    pub config: GraphConfig,
    /// Progress at the snapshot point.
    pub progress: SourceProgress,
    /// Number of nodes that follow.
    pub node_count: u64,
    /// Number of edges that follow.
    pub edge_count: u64,
}

/// One node: every registered node, isolated ones included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeRecord {
    /// Node ID (the same value as `knotrel_core::NodeId`).
    pub id: u64,
    /// Whether the node is active.
    pub active: bool,
}

/// One undirected edge in canonical form: `low < high`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeRecord {
    /// The smaller endpoint.
    pub low: u64,
    /// The larger endpoint.
    pub high: u64,
    /// Whether the edge is enabled.
    pub enabled: bool,
}

impl EdgeRecord {
    /// Builds the canonical record of the edge between `a` and `b`, in either
    /// orientation. Returns `None` for a self-loop (`a == b`), which no graph
    /// contains.
    ///
    /// ```
    /// use knotrel_storage::EdgeRecord;
    /// let edge = EdgeRecord::new(9, 4, true).unwrap();
    /// assert_eq!((edge.low, edge.high), (4, 9));
    /// assert!(EdgeRecord::new(3, 3, true).is_none());
    /// ```
    #[must_use]
    pub fn new(a: u64, b: u64, enabled: bool) -> Option<Self> {
        match a.cmp(&b) {
            std::cmp::Ordering::Less => Some(Self {
                low: a,
                high: b,
                enabled,
            }),
            std::cmp::Ordering::Greater => Some(Self {
                low: b,
                high: a,
                enabled,
            }),
            std::cmp::Ordering::Equal => None,
        }
    }
}

/// Produces one coherent logical image for publication.
///
/// The store calls [`header`](Self::header) once, then
/// [`next_node`](Self::next_node) until it returns `None`, then
/// [`next_edge`](Self::next_edge) until it returns `None`. The source must
/// return exactly `node_count` nodes in strictly ascending ID order and exactly
/// `edge_count` canonical edges in strictly ascending `(low, high)` order, both
/// endpoints among the nodes; any violation fails the publication with
/// [`StoreError::InvalidImage`]. The image must be coherent: all values from
/// one point of the graph (for example under a read lock, or from a copy).
///
/// Returning [`ImageError::Cancelled`] stops the publication and keeps the
/// snapshots published before it.
pub trait ImageSource {
    /// The header, including the node and edge counts.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to cancel or refuse the publication.
    fn header(&mut self) -> Result<ImageHeader, ImageError>;

    /// The next node, or `None` after the last.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to cancel or refuse the publication.
    fn next_node(&mut self) -> Result<Option<NodeRecord>, ImageError>;

    /// The next edge, or `None` after the last. Called only after
    /// [`next_node`](Self::next_node) returned `None`.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to cancel or refuse the publication.
    fn next_edge(&mut self) -> Result<Option<EdgeRecord>, ImageError>;
}

/// Receives a restored image.
///
/// The decoder calls [`begin`](Self::begin) once the header is validated
/// (counts checked against the file length and the restore limits), then
/// [`node`](Self::node) for every node and [`edge`](Self::edge) for every edge,
/// in the image's order, and [`finish`](Self::finish) **only after** the
/// trailer checksum verified. Everything received before `finish` is
/// provisional: if any error is returned instead, the sink must be discarded
/// (the runtime then rebuilds the graph normally). Restoring never makes a
/// graph ready; that stays with the runtime after the feeder's barrier.
pub trait ImageSink {
    /// The validated header; the counts may be used to reserve capacity.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to cancel or refuse the restore (for example an unknown
    /// engine token or a foreign graph identity).
    fn begin(&mut self, header: &ImageHeader) -> Result<(), ImageError>;

    /// The next node.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to cancel or refuse the restore.
    fn node(&mut self, node: NodeRecord) -> Result<(), ImageError>;

    /// The next edge.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to cancel or refuse the restore.
    fn edge(&mut self, edge: EdgeRecord) -> Result<(), ImageError>;

    /// The image is complete and its checksum verified.
    ///
    /// # Errors
    ///
    /// [`ImageError`] to refuse the restore at the last step.
    fn finish(&mut self) -> Result<(), ImageError>;
}

/// A header rule broken by a value, with the field it concerns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Violation {
    /// Longer than its bound, or too many entries.
    TooLong(&'static str),
    /// Syntax: empty where not allowed, not a token, not canonical decimal.
    Syntax(&'static str),
}

impl Violation {
    /// The publication error for this violation.
    pub(crate) fn into_invalid_image(self) -> StoreError {
        StoreError::InvalidImage(match self {
            Self::TooLong(field) => format!("{field} exceeds its bound"),
            Self::Syntax(field) => format!("{field} has invalid syntax"),
        })
    }
}

/// Checks a token: 1 to [`MAX_TOKEN_BYTES`] bytes of `[a-z0-9-]`.
pub(crate) fn check_token(field: &'static str, value: &str) -> Result<(), Violation> {
    if value.len() > MAX_TOKEN_BYTES {
        return Err(Violation::TooLong(field));
    }
    if value.is_empty()
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(Violation::Syntax(field));
    }
    Ok(())
}

/// Checks a free text field: at most [`MAX_TEXT_BYTES`] bytes.
pub(crate) fn check_text(field: &'static str, value: &str) -> Result<(), Violation> {
    if value.len() > MAX_TEXT_BYTES {
        Err(Violation::TooLong(field))
    } else {
        Ok(())
    }
}

/// Checks a canonical decimal: `0`, or digits without a leading zero, at most
/// [`MAX_TEXT_BYTES`] bytes.
pub(crate) fn check_decimal(field: &'static str, value: &str) -> Result<(), Violation> {
    if value.len() > MAX_TEXT_BYTES {
        return Err(Violation::TooLong(field));
    }
    let canonical = !value.is_empty()
        && value.bytes().all(|b| b.is_ascii_digit())
        && (value == "0" || !value.starts_with('0'));
    if canonical {
        Ok(())
    } else {
        Err(Violation::Syntax(field))
    }
}

/// Checks a metadata key: 1 to [`MAX_METADATA_KEY_BYTES`] bytes.
pub(crate) fn check_metadata_key(value: &str) -> Result<(), Violation> {
    if value.len() > MAX_METADATA_KEY_BYTES {
        Err(Violation::TooLong("metadata key"))
    } else if value.is_empty() {
        Err(Violation::Syntax("metadata key"))
    } else {
        Ok(())
    }
}

/// Checks every bounded header field except the counts. `O(size of the
/// header)`, at most a few KiB.
pub(crate) fn validate_header(header: &ImageHeader) -> Result<(), Violation> {
    let identity = &header.identity;
    if identity.store_key.len() > MAX_TEXT_BYTES {
        return Err(Violation::TooLong("store key"));
    }
    if let Some(tenant_id) = &identity.tenant_id {
        check_text("tenant ID", tenant_id)?;
    }
    check_text("graph ID", &identity.graph_id)?;
    if identity.metadata.len() > MAX_METADATA_ENTRIES {
        return Err(Violation::TooLong("metadata"));
    }
    for (key, value) in &identity.metadata {
        check_metadata_key(key)?;
        check_text("metadata value", value)?;
    }
    let config = &header.config;
    check_token("engine", &config.engine)?;
    check_token("authority", &config.authority)?;
    check_token("persistence", &config.persistence)?;
    let progress = &header.progress;
    check_decimal("revision", &progress.revision)?;
    for (field, value) in [
        ("source ID", &progress.source_id),
        ("source epoch", &progress.source_epoch),
        ("source position", &progress.source_position),
    ] {
        if let Some(value) = value {
            check_text(field, value)?;
        }
    }
    Ok(())
}

/// A complete image held in memory, in canonical order.
///
/// Building one sorts nodes and edges and orients edges canonically, so two
/// images with the same content are equal, and encode to the same bytes,
/// whatever order the records were given in. Useful for tests and for small
/// embedders; the runtime streams large graphs through its own
/// [`ImageSource`] instead.
///
/// ```
/// use knotrel_storage::{EdgeRecord, GraphConfig, GraphIdentity, LogicalImage, NodeRecord, SourceProgress};
///
/// let config = GraphConfig {
///     engine: "compact-bfs".into(),
///     authority: "external".into(),
///     persistence: "snapshot".into(),
///     ..GraphConfig::default()
/// };
/// let nodes = [3, 1, 2].map(|id| NodeRecord { id, active: true });
/// let edges = [EdgeRecord { low: 2, high: 1, enabled: true }]; // oriented on build
/// let image = LogicalImage::new(GraphIdentity::default(), config, SourceProgress::default(), nodes, edges)?;
/// assert_eq!(image.nodes()[0].id, 1);
/// assert_eq!((image.edges()[0].low, image.edges()[0].high), (1, 2));
/// # Ok::<(), knotrel_storage::StoreError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogicalImage {
    header: ImageHeader,
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
}

impl LogicalImage {
    /// Builds an image from records in any order and edges in either
    /// orientation.
    ///
    /// `O((V + E) log(V + E))` time for `V` nodes and `E` edges, `O(V + E)`
    /// space.
    ///
    /// # Errors
    ///
    /// [`StoreError::InvalidImage`] if a header field breaks its bound or
    /// syntax, a node ID or edge repeats, an edge is a self-loop, or an edge
    /// endpoint is not among the nodes.
    pub fn new(
        identity: GraphIdentity,
        config: GraphConfig,
        progress: SourceProgress,
        nodes: impl IntoIterator<Item = NodeRecord>,
        edges: impl IntoIterator<Item = EdgeRecord>,
    ) -> Result<Self, StoreError> {
        let mut nodes: Vec<NodeRecord> = nodes.into_iter().collect();
        nodes.sort_unstable();
        if nodes.windows(2).any(|pair| pair[0].id == pair[1].id) {
            return Err(StoreError::InvalidImage("duplicate node ID".into()));
        }
        let edges = edges.into_iter();
        let mut canonical = Vec::with_capacity(edges.size_hint().0);
        for edge in edges {
            let Some(edge) = EdgeRecord::new(edge.low, edge.high, edge.enabled) else {
                return Err(StoreError::InvalidImage("self-loop edge".into()));
            };
            canonical.push(edge);
        }
        canonical.sort_unstable();
        if canonical
            .windows(2)
            .any(|pair| (pair[0].low, pair[0].high) == (pair[1].low, pair[1].high))
        {
            return Err(StoreError::InvalidImage("duplicate edge".into()));
        }
        let known = |id: u64| nodes.binary_search_by_key(&id, |node| node.id).is_ok();
        if canonical
            .iter()
            .any(|edge| !known(edge.low) || !known(edge.high))
        {
            return Err(StoreError::InvalidImage(
                "edge endpoint is not a node".into(),
            ));
        }
        let header = ImageHeader {
            identity,
            config,
            progress,
            node_count: nodes.len() as u64,
            edge_count: canonical.len() as u64,
        };
        validate_header(&header).map_err(Violation::into_invalid_image)?;
        Ok(Self {
            header,
            nodes,
            edges: canonical,
        })
    }

    /// The header, with the node and edge counts.
    #[must_use]
    pub fn header(&self) -> &ImageHeader {
        &self.header
    }

    /// The nodes, in ascending ID order.
    #[must_use]
    pub fn nodes(&self) -> &[NodeRecord] {
        &self.nodes
    }

    /// The edges, canonical and in ascending `(low, high)` order.
    #[must_use]
    pub fn edges(&self) -> &[EdgeRecord] {
        &self.edges
    }

    /// The same nodes and edges under another identity and progress: for a
    /// restore of a backup into another graph identity, or at another commit
    /// position (ADR 0021). The node and edge records are moved, not copied.
    ///
    /// # Errors
    ///
    /// [`StoreError::InvalidImage`] if `identity` or `progress` breaks a
    /// header bound or syntax; the image is then dropped.
    pub fn relabel(
        mut self,
        identity: GraphIdentity,
        progress: SourceProgress,
    ) -> Result<Self, StoreError> {
        self.header.identity = identity;
        self.header.progress = progress;
        validate_header(&self.header).map_err(Violation::into_invalid_image)?;
        Ok(self)
    }

    /// An [`ImageSource`] over this image, for publication.
    #[must_use]
    pub fn source(&self) -> impl ImageSource + '_ {
        LogicalImageSource {
            image: self,
            next_node: 0,
            next_edge: 0,
        }
    }
}

/// The [`ImageSource`] returned by [`LogicalImage::source`].
#[derive(Debug, Clone)]
struct LogicalImageSource<'a> {
    image: &'a LogicalImage,
    next_node: usize,
    next_edge: usize,
}

impl ImageSource for LogicalImageSource<'_> {
    fn header(&mut self) -> Result<ImageHeader, ImageError> {
        Ok(self.image.header.clone())
    }

    fn next_node(&mut self) -> Result<Option<NodeRecord>, ImageError> {
        let node = self.image.nodes.get(self.next_node).copied();
        self.next_node += usize::from(node.is_some());
        Ok(node)
    }

    fn next_edge(&mut self) -> Result<Option<EdgeRecord>, ImageError> {
        let edge = self.image.edges.get(self.next_edge).copied();
        self.next_edge += usize::from(edge.is_some());
        Ok(edge)
    }
}

/// Capacity reserved up front by [`ImageCollector`], at most, whatever the
/// declared counts; larger images grow as records arrive.
const COLLECTOR_RESERVE_LIMIT: u64 = 1 << 20;

/// An [`ImageSink`] that collects a restored image into a [`LogicalImage`].
#[derive(Debug, Clone, Default)]
pub struct ImageCollector {
    header: Option<ImageHeader>,
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
    finished: bool,
}

impl ImageCollector {
    /// An empty collector.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether [`ImageSink::finish`] was called, that is the restore completed
    /// and its checksum verified.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// The collected image.
    ///
    /// # Errors
    ///
    /// [`StoreError::InvalidImage`] if the restore did not finish, or if the
    /// records received do not form a valid image.
    pub fn into_image(self) -> Result<LogicalImage, StoreError> {
        let (Some(header), true) = (self.header, self.finished) else {
            return Err(StoreError::InvalidImage("restore did not finish".into()));
        };
        LogicalImage::new(
            header.identity,
            header.config,
            header.progress,
            self.nodes,
            self.edges,
        )
    }
}

impl ImageSink for ImageCollector {
    fn begin(&mut self, header: &ImageHeader) -> Result<(), ImageError> {
        let reserve = |count: u64| count.min(COLLECTOR_RESERVE_LIMIT) as usize;
        self.nodes.reserve(reserve(header.node_count));
        self.edges.reserve(reserve(header.edge_count));
        self.header = Some(header.clone());
        Ok(())
    }

    fn node(&mut self, node: NodeRecord) -> Result<(), ImageError> {
        self.nodes.push(node);
        Ok(())
    }

    fn edge(&mut self, edge: EdgeRecord) -> Result<(), ImageError> {
        self.edges.push(edge);
        Ok(())
    }

    fn finish(&mut self) -> Result<(), ImageError> {
        self.finished = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn syntax_checks() {
        assert!(check_token("t", "compact-bfs").is_ok());
        assert!(check_token("t", "").is_err());
        assert!(check_token("t", "Compact").is_err());
        assert!(check_token("t", &"a".repeat(MAX_TOKEN_BYTES + 1)).is_err());
        assert!(check_decimal("r", "0").is_ok());
        assert!(check_decimal("r", "1203").is_ok());
        assert!(check_decimal("r", "01").is_err());
        assert!(check_decimal("r", "").is_err());
        assert!(check_decimal("r", "1a").is_err());
        assert!(check_metadata_key("").is_err());
        assert!(check_metadata_key(&"k".repeat(MAX_METADATA_KEY_BYTES)).is_ok());
        assert!(check_metadata_key(&"k".repeat(MAX_METADATA_KEY_BYTES + 1)).is_err());
    }
}
