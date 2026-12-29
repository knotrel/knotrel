//! Storage format versions at startup and at restore (ADR 0021, decision
//! 7, #160): a file of a format version this release does not read stops
//! startup with an error naming the file or graph, the version found and
//! the versions this release reads, instead of being skipped or rewritten;
//! a backup written by a newer release, or holding a newer file, is
//! refused before anything is written.
#![cfg(feature = "test-support")]

use std::path::{Path, PathBuf};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-formats-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn backups(&self) -> PathBuf {
        self.0.join("backups")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn config(dir: &TempDir) -> Result<ServerConfig, String> {
    ServerConfig::default()
        .with_data_dir(dir.data())
        .and_then(|config| config.with_backup_dir(dir.backups()))
        .map_err(|error| error.to_string())
}

async fn send(app: &Router, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let request = Request::builder().method(method).uri(path);
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// A durable graph with a node and a checkpoint, backed up as `b`.
async fn durable_graph(dir: &TempDir) -> String {
    let app = router_with_config(config(dir).unwrap());
    let (status, created) =
        send(&app, "POST", "/v1/graphs", Some(json!({"mode": "durable"}))).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_owned();
    let operations = json!({"operations": [{"op": "add_node", "node": "1"}]});
    let path = format!("/v1/graphs/{id}/batch");
    assert_eq!(
        send(&app, "POST", &path, Some(operations)).await.0,
        StatusCode::OK
    );
    let backup = json!({"backup_id": "b"});
    let path = format!("/v1/graphs/{id}/backups");
    let (status, body) = send(&app, "POST", &path, Some(backup)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    id
}

/// The only file in `dir` whose name ends with `suffix`.
fn only_file(dir: &Path, suffix: &str) -> PathBuf {
    let mut found: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(suffix))
        .collect();
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
}

/// CRC-32C (Castagnoli), bitwise: enough for a 16-byte header.
fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// Sets the format version of a file whose header is magic, version, flags
/// and a CRC-32C of the first `covered` bytes stored right after them.
fn set_version(path: &Path, version: u16, covered: impl Fn(&[u8]) -> usize) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[8..10].copy_from_slice(&version.to_le_bytes());
    let end = covered(&bytes);
    let crc = crc32c(&bytes[..end]);
    bytes[end..end + 4].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(path, bytes).unwrap();
}

/// The panic message of starting a server on `dir`: a catalogued durable
/// graph this build cannot open stops the server.
fn startup_panic(dir: &TempDir) -> String {
    let config = config(dir).unwrap();
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(router_with_config(config));
    }))
    .unwrap_err();
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap()
}

#[tokio::test]
async fn a_newer_catalog_stops_startup_with_the_versions() {
    let dir = TempDir::new("catalog");
    durable_graph(&dir).await;
    set_version(&only_file(&dir.data(), ".knrc"), 9, |_| 12);
    let error = config(&dir).unwrap_err();
    assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
    assert!(error.contains("version 9"), "{error}");
    assert!(
        error.contains("this release reads versions 1 and 2"),
        "{error}"
    );
}

#[tokio::test]
async fn a_newer_log_segment_stops_startup_naming_the_graph() {
    let dir = TempDir::new("segment");
    let id = durable_graph(&dir).await;
    let wal = dir.data().join("graphs").join(&id).join("wal");
    let segments: Vec<_> = std::fs::read_dir(&wal)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(".knrw"))
        .collect();
    let segment = segments.iter().max().unwrap();
    // Fixed header (20 bytes), graph ID length (2), graph ID, then the CRC.
    set_version(segment, 3, |bytes| {
        22 + usize::from(u16::from_le_bytes([bytes[20], bytes[21]]))
    });
    let error = startup_panic(&dir);
    assert!(error.contains(&id), "{error}");
    assert!(error.contains("version 3"), "{error}");
    assert!(
        error.contains("this release reads versions 1 and 2"),
        "{error}"
    );
}

#[tokio::test]
async fn a_newer_checkpoint_stops_startup_instead_of_being_skipped() {
    let dir = TempDir::new("checkpoint");
    let id = durable_graph(&dir).await;
    let snapshots = dir.data().join("graphs").join(&id).join("snapshots");
    set_version(&only_file(&snapshots, ".knrs"), 3, |_| 12);
    let error = startup_panic(&dir);
    assert!(error.contains(&id), "{error}");
    assert!(error.contains("version 3"), "{error}");
    assert!(
        error.contains("this release reads snapshot version 1 and checkpoint version 2"),
        "{error}"
    );
}

#[tokio::test]
async fn a_backup_of_a_newer_release_is_refused_before_anything_is_written() {
    let dir = TempDir::new("backup");
    durable_graph(&dir).await;
    let manifest = dir.backups().join("b").join("MANIFEST");
    let mut bytes = std::fs::read(&manifest).unwrap();
    // The writer version follows the header, the backup ID and the
    // completion time; a newer major release of the same length.
    let this = env!("CARGO_PKG_VERSION").as_bytes();
    let at = bytes
        .windows(this.len())
        .position(|window| window == this)
        .unwrap();
    bytes[at] = b'9';
    let end = bytes.len() - 4;
    let crc = crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&manifest, bytes).unwrap();

    let app = router_with_config(config(&dir).unwrap());
    let graphs_before = std::fs::read_dir(dir.data().join("graphs"))
        .unwrap()
        .count();
    let (status, body) = send(&app, "POST", "/v1/backups/b/restore", None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "backup_unsupported_version");
    let message = body["message"].as_str().unwrap();
    assert!(message.contains("Knotrel 9."), "{message}");
    let graphs_after = std::fs::read_dir(dir.data().join("graphs"))
        .unwrap()
        .count();
    assert_eq!(graphs_before, graphs_after);
}
