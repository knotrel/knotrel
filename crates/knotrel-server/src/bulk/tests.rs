//! The body's parser, and the publication driven step by step: a failed
//! swap, files that cannot be served, a checkpoint in progress, and a
//! planned move that opens while an import runs.

use axum::http::HeaderValue;
use knotrel_cluster::{CutoverPosition, MemoryControlPlane, SourceStatus};
use serde_json::{Value, json};

use super::*;
use crate::migration::source::{Final, admit_replace, cut_over};
use crate::migration::test_support::{Node, begin, create, link, node, stats};
use crate::service::ScopedGraph;

#[test]
fn a_line_is_one_node_or_two() {
    let max = u64::MAX.to_string();
    let ok: [(&str, (u64, Option<u64>)); 5] = [
        (r#"["1"]"#, (1, None)),
        (r#"["1","2"]"#, (1, Some(2))),
        (" [ \"1\" ,\t\"2\" ] \r", (1, Some(2))),
        (r#"["007"]"#, (7, None)),
        (&format!(r#"["{max}","0"]"#), (u64::MAX, Some(0))),
    ];
    for (line, parsed) in ok {
        assert_eq!(parse_line(line.as_bytes()), Ok(parsed), "{line}");
    }
    for line in [
        "[]",
        "1",
        "[1]",
        r#"["1""#,
        r#"["1",]"#,
        r#"["1","2","3"]"#,
        r#"["1" "2"]"#,
        r#"["1"]["2"]"#,
        r#"[""]"#,
        r#"["-1"]"#,
        r#"["18446744073709551616"]"#,
        r#"{"node":"1"}"#,
        "[\"\u{e9}\"]",
    ] {
        let reason = parse_line(line.as_bytes()).unwrap_err();
        assert!(!reason.is_empty(), "{line}");
    }
    assert!(parse_line(b"[\"\xff\"]").is_err());
}

#[test]
fn lists_reserve_their_memory_before_they_grow() {
    let reserved = parking_lot::Mutex::new(Vec::new());
    let runtime = knotrel_runtime::Runtime::<GraphState>::new(Default::default());
    let tenant = knotrel_runtime::TenantId::local_default();
    let reserve = |bytes: u64| {
        reserved.lock().push(bytes);
        if bytes > 50_000 {
            return Err(MemoryRefusal::BudgetExceeded);
        }
        Ok(runtime.try_reserve(&tenant, None, bytes).unwrap())
    };
    let mut list: Vec<u64> = Vec::new();
    let mut held = None;
    let mut refused = None;
    for item in 0..10_000_u64 {
        let pushed = push(
            &mut list,
            item,
            None,
            &mut held,
            &reserve,
            (ErrorCode::NodeLimitExceeded, "node"),
        );
        if let Err(response) = pushed {
            refused = Some(response.status());
            break;
        }
    }
    // Refused before the growth past the budget, never after it.
    assert_eq!(refused, Some(StatusCode::CONFLICT));
    assert_eq!(*reserved.lock(), [8 * 1024, 8 * 2048, 8 * 4096, 8 * 8192]);
    assert_eq!(list.len(), 4096);
    assert_eq!(list.capacity(), 4096);
}

/// The status and body of a refusal.
async fn answer(refused: Refused) -> (StatusCode, Value) {
    let status = refused.status();
    let bytes = axum::body::to_bytes(refused.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn target(node: &Node, id: &str) -> Target {
    let handle = node
        .service
        .runtime()
        .get(
            &knotrel_runtime::TenantId::local_default(),
            &crate::graphs::graph_id(id).unwrap(),
        )
        .unwrap();
    Target::Graph(Arc::new(ScopedGraph::new(
        handle,
        crate::ServerMode::Standalone,
    )))
}

/// An import into graph `id` of `node`, accepted.
async fn accept(node: &Node, backups: &Arc<Backups>, id: &str) -> Result<Import, Refused> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(MEDIA_TYPE));
    Import::accept(
        node.service.clone(),
        Arc::new(Graphs::new(&node.config)),
        backups,
        target(node, id),
        &headers,
    )
    .await
}

/// Three nodes and one edge: position 4.
const BODY: &str = "[\"1\"]\n[\"2\"]\n[\"3\"]\n[\"1\",\"2\"]\n";

async fn received(import: &mut Import) -> Lists {
    import
        .receive(Body::from(BODY), Duration::from_secs(10))
        .await
        .unwrap()
}

/// Runs step 4 of an accepted import of [`BODY`] on the graph with `swap`
/// after (or instead of) the real swap.
async fn swapped_by(
    mut import: Import,
    swap: impl FnOnce(&knotrel_runtime::DataLayout, &knotrel_runtime::GraphId) -> std::io::Result<()>
    + Send
    + 'static,
) -> Result<(Imported, ResponseMetadata), Refused> {
    let lists = received(&mut import).await;
    tokio::task::spawn_blocking(move || {
        let data_dir = import.graphs.data_dir.clone().unwrap();
        let layout = data_dir.catalog().layout().clone();
        let id = import.handle().id().clone();
        let staging = Staging::new(layout.replace_staging(&id));
        let graph = import.stage(lists, CommitPosition::new(4), &staging.0)?;
        let handle = import.handle().clone();
        handle
            .write_now(|state| import.swap(state, graph, &layout.graph(&id), || swap(&layout, &id)))
            .unwrap()
    })
    .await
    .unwrap()
}

/// Recovers graph `id` of `node` from its files, as a restart does.
fn recovered(node: &Node, id: &str) -> Result<u64, String> {
    let graphs = Graphs::new(&node.config);
    let settings = crate::persistence::settings_of(&node.config, Some("compact-bfs")).unwrap();
    let id = crate::graphs::graph_id(id).unwrap();
    let dirs = graphs.data_dir.unwrap().catalog().layout().graph(&id);
    crate::durable::reopen(id.as_str(), &dirs, settings, &node.config)
        .map(|opened| opened.log.position().get())
}

#[tokio::test]
async fn a_failed_swap_leaves_the_empty_graph_serving() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let import = accept(&n0, &backups, &id).await.unwrap();
    let refused = swapped_by(import, |_, _| Err(std::io::Error::other("injected"))).await;
    let (status, body) = answer(refused.unwrap_err()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "unavailable");
    assert_eq!(stats(&n0, &id).await.body["state_version"], "0");
    // It takes writes, and then no import.
    link(&n0, &id, 7).await;
    let refused = accept(&n0, &backups, &id).await.err().unwrap();
    assert_eq!(answer(refused).await.1["code"], "graph_already_initialized");
}

#[tokio::test]
async fn a_swap_of_unknown_durability_fails_the_graph_until_recovery() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let import = accept(&n0, &backups, &id).await.unwrap();
    let refused = swapped_by(import, |layout, id| {
        layout.swap_replacement(id)?;
        Err(std::io::Error::other("the directory sync failed"))
    })
    .await;
    let (status, body) = answer(refused.unwrap_err()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "durability_failed");
    assert!(target(&n0, &id).is_failed(&n0.service));
    assert_eq!(recovered(&n0, &id), Ok(4));
}

#[tokio::test]
async fn an_imported_graph_with_a_damaged_checkpoint_is_never_served_empty() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let import = accept(&n0, &backups, &id).await.unwrap();
    let refused = swapped_by(import, |layout, id| {
        layout.swap_replacement(id)?;
        damage_checkpoints(&layout.graph(id).snapshots);
        Ok(())
    })
    .await;
    assert_eq!(
        answer(refused.unwrap_err()).await.1["code"],
        "durability_failed"
    );
    assert!(target(&n0, &id).is_failed(&n0.service));
    assert!(recovered(&n0, &id).is_err());
}

/// Flips the last byte of every checkpoint file of `dir`.
fn damage_checkpoints(dir: &std::path::Path) {
    let mut damaged = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let mut bytes = std::fs::read(&path).unwrap_or_default();
        if let Some(last) = bytes.last_mut() {
            *last ^= 1;
            std::fs::write(&path, bytes).unwrap();
            damaged += 1;
        }
    }
    assert!(damaged > 0);
}

#[tokio::test]
async fn an_import_excludes_checkpoints_backups_and_other_imports() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));

    // A checkpoint in progress holds the graph's stores open.
    let import = accept(&n0, &backups, &id).await.unwrap();
    let handle = target(&n0, &id).handle(&n0.service).clone();
    let checkpoint = handle
        .read_now(GraphState::begin_checkpoint_for_test)
        .unwrap();
    let refused = swapped_by(import, |_, _| panic!("nothing is swapped")).await;
    let (status, body) = answer(refused.unwrap_err()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "snapshot_in_progress");
    drop(checkpoint);

    // A backup or replace of the graph runs.
    let graph_id = crate::graphs::graph_id(&id).unwrap();
    let mark = backups.begin(&graph_id).unwrap();
    let refused = accept(&n0, &backups, &id).await.err().unwrap();
    assert_eq!(answer(refused).await.1["code"], "backup_in_progress");
    drop(mark);

    // One import at a time in the server, whatever the graph; and no backup
    // of the graph meanwhile.
    let import = accept(&n0, &backups, &id).await.unwrap();
    assert!(backups.begin(&graph_id).is_err());
    let other = create(&n0, json!({"mode": "durable"})).await;
    let refused = accept(&n0, &backups, &other).await.err().unwrap();
    let (status, body) = answer(refused).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "import_in_progress");
    drop(import);
    accept(&n0, &backups, &other).await.unwrap();
}

#[tokio::test]
async fn a_write_during_the_upload_makes_the_import_a_conflict() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let mut import = accept(&n0, &backups, &id).await.unwrap();
    let lists = received(&mut import).await;
    link(&n0, &id, 7).await;
    let before = stats(&n0, &id).await.body;
    let refused = tokio::task::spawn_blocking(move || import.publish(lists))
        .await
        .unwrap()
        .unwrap_err();
    let (status, body) = answer(refused).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "graph_already_initialized");
    let after = stats(&n0, &id).await.body;
    assert_eq!(after["state_version"], before["state_version"]);
    assert_eq!(after["node_count"], 2);
}

#[tokio::test]
async fn an_import_is_refused_while_the_graph_is_moving() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));

    // The move opens during the upload: nothing is published.
    let mut import = accept(&n0, &backups, &id).await.unwrap();
    let lists = received(&mut import).await;
    let (mut dest, _) = begin(&n1, &id).await;
    let refused = tokio::task::spawn_blocking(move || import.publish(lists))
        .await
        .unwrap()
        .unwrap_err();
    let (status, body) = answer(refused).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "graph_moving");
    assert_eq!(stats(&n0, &id).await.body["state_version"], "0");

    // Refused before the body while the move is open.
    let refused = accept(&n0, &backups, &id).await.err().unwrap();
    assert_eq!(answer(refused).await.1["code"], "graph_moving");

    // Once the move ended, the import can be sent again.
    dest.abort(&n1.client).await.unwrap();
    let mut import = accept(&n0, &backups, &id).await.unwrap();
    let lists = received(&mut import).await;
    let (imported, _) = tokio::task::spawn_blocking(move || import.publish(lists))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(imported.state_version, "4");
    assert_eq!(stats(&n0, &id).await.body["state_version"], "4");
}

#[tokio::test]
async fn a_cutover_that_waited_for_an_import_records_its_position() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let graph = crate::graphs::graph_id(&id).unwrap();
    let import = accept(&n0, &backups, &id).await.unwrap();
    let handle = target(&n0, &id).handle(&n0.service).clone();

    // The import was admitted just before the move opened.
    let ticket = admit_replace(n0.cluster(), &graph).await.unwrap();
    let (dest, _) = begin(&n1, &id).await;
    let cutover = {
        let (service, exports) = (n0.service.clone(), Arc::clone(&n0.exports));
        let (record, tenant) = (dest.record().clone(), handle.tenant().clone());
        tokio::spawn(async move {
            cut_over(&service, &exports, record, tenant, Final::Log(handle)).await
        })
    };
    while admit_replace(n0.cluster(), &graph).await.is_ok() {
        tokio::task::yield_now().await;
    }
    let (imported, _) = swapped_by(import, |layout, id| layout.swap_replacement(id))
        .await
        .unwrap();
    assert_eq!(imported.state_version, "4");
    assert!(!cutover.is_finished());
    drop(ticket);
    // Not zero, the position of the log the import replaced: the
    // destination, which copied that one, can never commit without it.
    assert_eq!(
        cutover.await.unwrap(),
        SourceStatus::Cutover {
            position: CutoverPosition(4)
        }
    );
}

#[tokio::test]
async fn an_import_is_fenced_like_a_write() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let mut import = accept(&n0, &backups, &id).await.unwrap();
    let lists = received(&mut import).await;
    let before = checkpoint_files(&n0, &id);
    // The node no longer holds the graph's claim when the body ends.
    n0.cluster().forget(&id);
    let refused = tokio::task::spawn_blocking(move || import.publish(lists))
        .await
        .unwrap()
        .unwrap_err();
    let (status, body) = answer(refused).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "graph_owner_unavailable");
    assert_eq!(checkpoint_files(&n0, &id), before);
}

/// The names of the checkpoint files in graph `id`'s directory on `node`.
fn checkpoint_files(node: &Node, id: &str) -> Vec<std::ffi::OsString> {
    let graphs = Graphs::new(&node.config);
    let id = crate::graphs::graph_id(id).unwrap();
    let layout = graphs.data_dir.unwrap().catalog().layout().clone();
    assert!(!layout.replace_staging(&id).dir.exists());
    let mut names: Vec<_> = std::fs::read_dir(layout.graph(&id).snapshots)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

/// One piece of a body: data, trailers or a broken connection.
enum Piece {
    Data(&'static str),
    Trailers,
    Broken,
}

/// A body of `pieces`, which then ends, or stalls if `ends` is false.
struct Pieces {
    pieces: std::collections::VecDeque<Piece>,
    ends: bool,
}

impl HttpBody for Pieces {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        use std::task::Poll;
        match self.pieces.pop_front() {
            Some(Piece::Data(text)) => Poll::Ready(Some(Ok(hyper::body::Frame::data(
                axum::body::Bytes::from_static(text.as_bytes()),
            )))),
            Some(Piece::Trailers) => {
                Poll::Ready(Some(Ok(hyper::body::Frame::trailers(HeaderMap::new()))))
            }
            Some(Piece::Broken) => Poll::Ready(Some(Err(std::io::Error::other("reset")))),
            None if self.ends => Poll::Ready(None),
            None => Poll::Pending,
        }
    }
}

#[tokio::test]
async fn a_body_is_read_piece_by_piece_until_it_ends_breaks_or_stalls() {
    use Piece::{Broken, Data, Trailers};
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let mut import = accept(&n0, &backups, &id).await.unwrap();
    let mut receive = async |pieces: Vec<Piece>, ends, limit| {
        let pieces = pieces.into();
        import
            .receive(Body::new(Pieces { pieces, ends }), limit)
            .await
    };
    let long = Duration::from_secs(60);

    // Lines cut anywhere, and trailers after the last one.
    let pieces = vec![
        Data("[\"1"),
        Data("\"]\n[\"2\"]\n["),
        Data("\"1\",\"2\"]"),
        Trailers,
    ];
    let lists = receive(pieces, true, long).await.unwrap();
    assert_eq!((lists.nodes.len(), lists.edges.len()), (2, 1));

    let broken = receive(vec![Data("[\"1\"]\n"), Broken], true, long).await;
    let (status, body) = answer(broken.err().unwrap()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["code"], "invalid_request");

    let stalled = receive(vec![Data("[\"1\"]\n")], false, Duration::from_millis(20)).await;
    let stalled = stalled.err().unwrap();
    assert_eq!(stalled.headers()["connection"], "close");
    let (status, body) = answer(stalled).await;
    assert_eq!(status, StatusCode::REQUEST_TIMEOUT);
    assert_eq!(body["code"], "import_stalled");
}

#[tokio::test]
async fn a_graph_that_fails_during_the_upload_takes_no_import() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backups = Arc::new(Backups::new(&n0.config));
    let mut import = accept(&n0, &backups, &id).await.unwrap();
    let lists = received(&mut import).await;
    let before = checkpoint_files(&n0, &id);
    target(&n0, &id).handle(&n0.service).fail();
    let refused = tokio::task::spawn_blocking(move || import.publish(lists))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(answer(refused).await.1["code"], "graph_unavailable");
    assert_eq!(checkpoint_files(&n0, &id), before);
    // And none is accepted afterwards.
    let refused = accept(&n0, &backups, &id).await.err().unwrap();
    assert_eq!(answer(refused).await.1["code"], "graph_unavailable");
}
