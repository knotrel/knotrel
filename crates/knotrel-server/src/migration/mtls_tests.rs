//! Internal mutual TLS between nodes of one process on the in-memory control
//! plane, over local sockets ([ADR 0033], [ADR 0034]).
//!
//! Nodes are `n1`, `n2` and `n3`, registered at `https://n<i>.knotrel.test`
//! with the fixture certificates of `tests/fixtures/internal-tls`; their
//! clients connect every peer at 127.0.0.1, so the names need not resolve.
//!
//! Covered: a planned move over mutual TLS (and again after a certificate
//! rotation); the refusals of the listener and of the client (no
//! certificate, an untrusted or expired one, another node's, one for
//! several nodes, a wildcard, a common name only, plain HTTP); the
//! revocation outcomes of ADR 0033 decision 6 as the internal listener
//! sees them; moves between nodes with different settings; and the startup
//! checks.
//!
//! [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md
//! [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md

use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::StatusCode;
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, DestinationMove, GraphId, LeaseTtl, MemoryControlPlane,
    NodeRegistration, TransferRequest,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::destination::migrate;
use super::test_support::*;
use crate::cluster::audit;
use crate::cluster::telemetry::{ClusterTelemetry, TlsSide};
use crate::graphs::Graphs;
use crate::internal::tls::test_certs::{der, files, pem};
use crate::internal::{InternalClient, InternalTls, Refusal};

/// Logs every event to nowhere for the current thread, so the fields of
/// log statements are evaluated.
fn quiet_logs() -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .with_max_level(tracing::Level::TRACE)
            .finish(),
    )
}

fn id(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).unwrap()
}

/// A node with internal mutual TLS and its own certificate, listening.
async fn mutual(plane: &MemoryControlPlane, name: &'static str) -> Node {
    mutual_with(plane, name, Mutual::node(name)).await
}

async fn mutual_with(plane: &MemoryControlPlane, name: &'static str, tls: Mutual) -> Node {
    let build = Build {
        listening: true,
        mutual: Some(tls),
        ..Build::default()
    };
    node_built(plane, name, build).await
}

/// The port of `node`'s registered internal URL.
async fn port(node: &Node) -> u16 {
    let me = node.cluster().node_id().clone();
    let url = node
        .client
        .node(me)
        .await
        .unwrap()
        .unwrap()
        .value
        .internal_url;
    url.rsplit_once(':').unwrap().1.parse().unwrap()
}

/// The ring provider, as the server uses it.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[expect(deprecated, reason = "the server's provider")]
    let provider = rustls::crypto::ring::default_provider();
    Arc::new(provider)
}

/// A TLS 1.3 client trusting the internal CA, presenting fixture `cert`
/// (or none).
fn raw_client(cert: Option<&str>) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(der("ca")).unwrap();
    let builder = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots);
    let mut config = match cert {
        Some(cert) => {
            let chain = vec![der(cert)];
            let key = PrivateKeyDer::from_pem_file(pem(&format!("{cert}-key"))).unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(config)
}

/// One request to the TLS listener on `port`, as `host`, presenting `cert`:
/// the status and JSON body, or why no answer came, and the server's
/// certificate.
async fn raw(
    port: u16,
    host: &str,
    cert: Option<&str>,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
) -> Result<(StatusCode, Value), String> {
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(|error| error.to_string())?;
    let connector = tokio_rustls::TlsConnector::from(raw_client(cert));
    let name = ServerName::try_from(host.to_owned()).unwrap();
    let tls = connector
        .connect(name, tcp)
        .await
        .map_err(|error| error.to_string())?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(tls))
            .await
            .map_err(|error| error.to_string())?;
    tokio::spawn(connection);
    let mut request = hyper::Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = sender
        .send_request(request.body(Empty::<Bytes>::new()).unwrap())
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .map_err(|error| error.to_string())?
        .to_bytes();
    Ok((status, serde_json::from_slice(&body).unwrap_or(Value::Null)))
}

/// The server certificate the TLS listener on `port` presents as `host`.
async fn served_cert(port: u16, host: &str) -> CertificateDer<'static> {
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let connector = tokio_rustls::TlsConnector::from(raw_client(Some("n2")));
    let name = ServerName::try_from(host.to_owned()).unwrap();
    let tls = connector.connect(name, tcp).await.unwrap();
    tls.get_ref().1.peer_certificates().unwrap()[0].clone()
}

/// Opens a move of `graph` from n1 to `to` in the control plane: the
/// request `to` presents.
async fn begin_move(node: &Node, graph: &str, to: &str) -> (DestinationMove, TransferRequest) {
    let graph = GraphId::new(graph).unwrap();
    let mv = DestinationMove::begin(&node.client, graph.clone(), id("n1"), id(to))
        .await
        .unwrap();
    let request = TransferRequest {
        graph,
        epoch: mv.epoch(),
        destination: id(to),
        token: mv.token().unwrap().expose_hex(),
    };
    (mv, request)
}

fn listener_refusals(node: &Node, reason: Refusal) -> u64 {
    node.cluster()
        .telemetry()
        .internal_tls_refusals(TlsSide::Listener, reason)
}

fn peer_refused_events(node: &Node) -> u64 {
    node.cluster()
        .telemetry()
        .audit_events(audit::Kind::InternalPeerRefused, audit::Outcome::Refused)
}

/// Revokes `node`'s lease, as `etcdctl lease revoke` does: its
/// registration and claims go at once.
async fn revoke(plane_client: &(impl ControlPlane + ?Sized), node: &str) {
    let lease = plane_client
        .node(id(node))
        .await
        .unwrap()
        .unwrap()
        .value
        .lease;
    plane_client.revoke_lease(lease).await.unwrap();
}

#[tokio::test]
async fn a_planned_move_runs_over_mutual_tls() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = mutual(&plane, "n1").await;
    let n2 = mutual(&plane, "n2").await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &id, 0).await;
    link(&n1, &id, 10).await;

    let moved = migrate(&n2.service, &Graphs::new(&n2.config), &id)
        .await
        .unwrap();
    assert_eq!(moved.position.get(), 2);
    let query = json!({"op": "connected", "source": "10", "target": "11"});
    let (status, body) = post_json(&n2.app, &format!("/v1/graphs/{id}/operations"), query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["connected"], true);
    // Nothing was refused on either side.
    for node in [&n1, &n2] {
        for reason in Refusal::ALL {
            let telemetry = node.cluster().telemetry();
            assert_eq!(
                telemetry.internal_tls_refusals(TlsSide::Listener, reason),
                0
            );
            assert_eq!(telemetry.internal_tls_refusals(TlsSide::Client, reason), 0);
        }
    }
}

/// ADR 0034 decisions 2 and 3, and ADR 0033 decision 3, on the listener:
/// a transfer request is served only to the node it names as destination.
#[tokio::test]
async fn the_listener_serves_only_the_destination_it_names() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = mutual(&plane, "n1").await;
    let n2 = mutual(&plane, "n2").await;
    let _n3 = mutual(&plane, "n3").await;
    let graph = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &graph, 0).await;
    let (_mv, request) = begin_move(&n2, &graph, "n2").await;
    let headers = presented_headers(&request);
    let port = port(&n1).await;
    let open = format!("/internal/v1/transfers/{graph}");
    let send = async |cert: Option<&str>| {
        raw(port, "n1.knotrel.test", cert, "POST", &open, &headers).await
    };

    // Refused in the handshake: no certificate, an untrusted CA, expired.
    for (cert, reason) in [
        (None, Refusal::NoCertificate),
        (Some("n1-untrusted"), Refusal::InvalidCertificate),
        (Some("n1-expired"), Refusal::InvalidCertificate),
        (Some("n1-server-only"), Refusal::InvalidCertificate),
    ] {
        let before = listener_refusals(&n1, reason);
        let answer = send(cert).await;
        assert!(answer.is_err(), "{cert:?}: {answer:?}");
        eventually(async || listener_refusals(&n1, reason) == before + 1).await;
    }
    // Plain HTTP gets no answer: there is no plain listener.
    let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    tcp.write_all(b"GET /internal/v1/backups HTTP/1.1\r\nhost: n1\r\n\r\n")
        .await
        .unwrap();
    let mut answer = Vec::new();
    let _ = tcp.read_to_end(&mut answer).await;
    assert!(!answer.starts_with(b"HTTP/"), "{answer:?}");

    // Refused per request, before anything is read: a valid certificate
    // that does not identify n2, the destination the request names.
    let cases = [
        ("n3", Refusal::WrongHost),
        ("n1", Refusal::WrongHost),
        ("n1-n2", Refusal::OtherNode),
        ("wildcard", Refusal::Wildcard),
        ("cn-only", Refusal::WrongHost),
    ];
    for (cert, reason) in cases {
        let events = peer_refused_events(&n1);
        let (status, body) = send(Some(cert)).await.unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN, "{cert}: {body}");
        assert_eq!(body["error"]["code"], "transfer_refused", "{cert}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.contains(reason.describe()), "{cert}: {message}");
        assert!(listener_refusals(&n1, reason) > 0, "{cert}");
        assert_eq!(peer_refused_events(&n1), events + 1, "{cert}");
    }
    // The token stays a second factor: n2's certificate with a wrong token.
    let mut forged = headers.clone();
    forged[2].1 = "00".repeat(32);
    let (status, body) = raw(port, "n1.knotrel.test", Some("n2"), "POST", &open, &forged)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"]["code"], "transfer_refused");
    // n2 itself, with its move's token, is served on every route.
    let (status, body) = send(Some("n2")).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    let checkpoint = format!("{open}/checkpoint");
    let refused = raw(
        port,
        "n1.knotrel.test",
        Some("n3"),
        "GET",
        &checkpoint,
        &headers,
    )
    .await
    .unwrap();
    assert_eq!(refused.0, StatusCode::FORBIDDEN);
    let records = format!("{open}/records?after=0");
    let refused = raw(
        port,
        "n1.knotrel.test",
        Some("n3"),
        "GET",
        &records,
        &headers,
    )
    .await
    .unwrap();
    assert_eq!(refused.0, StatusCode::FORBIDDEN);
    for path in [format!("{open}/cutover"), format!("{open}/image")] {
        let method = if path.ends_with("cutover") {
            "POST"
        } else {
            "GET"
        };
        let refused = raw(port, "n1.knotrel.test", Some("n3"), method, &path, &headers)
            .await
            .unwrap();
        assert_eq!(refused.0, StatusCode::FORBIDDEN, "{path}");
    }
}

/// A TLS listener on `port` that answers `200 {}` to one request per
/// connection, presenting fixture `cert` (no TLS at all if `None`), and
/// asking for no client certificate.
async fn fake_listener(cert: Option<&'static str>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = cert.map(|cert| {
        let key = PrivateKeyDer::from_pem_file(pem(&format!("{cert}-key"))).unwrap();
        let mut config = rustls::ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![der(cert)], key)
            .unwrap();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        tokio_rustls::TlsAcceptor::from(Arc::new(config))
    });
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let acceptor = config.clone();
            tokio::spawn(async move {
                let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
                let mut buffer = [0u8; 4096];
                match acceptor {
                    Some(acceptor) => {
                        let Ok(mut tls) = acceptor.accept(tcp).await else {
                            return;
                        };
                        let _ = tls.read(&mut buffer).await;
                        let _ = tls.write_all(reply).await;
                        let _ = tls.shutdown().await;
                    }
                    None => {
                        let mut tcp = tcp;
                        let _ = tcp.read(&mut buffer).await;
                        let _ = tcp.write_all(reply).await;
                    }
                }
            });
        }
    });
    port
}

/// A control plane with n1, n2 and n3 registered at `https://n<i>.knotrel.test`
/// (n1 on `port`), and n2's mutual TLS client on it.
async fn client_of_n2(port: u16) -> (Arc<dyn ControlPlane>, InternalClient, ClusterTelemetry) {
    let plane: Arc<dyn ControlPlane> = Arc::new(MemoryControlPlane::new().connect());
    for (node, node_port) in [("n1", port), ("n2", 1), ("n3", 1)] {
        register(
            plane.as_ref(),
            node,
            &format!("https://{node}.knotrel.test:{node_port}"),
        )
        .await;
    }
    let telemetry = ClusterTelemetry::new();
    let tls = InternalTls::load(files("ca", "n2"), "n2.knotrel.test", telemetry.clone()).unwrap();
    let client = InternalClient::new(
        Some(Arc::new(tls)),
        Some(Arc::clone(&plane)),
        telemetry.clone(),
    )
    .with_loopback();
    (plane, client, telemetry)
}

/// Registers `node` at `url` under a lease of its own.
async fn register(plane: &dyn ControlPlane, node: &str, url: &str) {
    let lease = plane
        .grant_lease(LeaseTtl::from_secs(60).unwrap())
        .await
        .unwrap()
        .lease;
    plane
        .register_node(NodeRegistration {
            node: id(node),
            lease,
            client_url: format!("https://{node}.example:8080"),
            internal_url: url.to_owned(),
            advertised: String::new(),
        })
        .await
        .unwrap();
}

/// ADR 0034 decision 3, and ADR 0033 decision 3, on the client: n2 asks
/// n1 only of a listener whose certificate identifies n1.
#[tokio::test]
async fn the_client_talks_only_to_the_node_it_means() {
    let _logs = quiet_logs();
    let cases = [
        (Some("n1"), None),
        (Some("n1-alt"), None),
        (Some("n1-untrusted"), Some(Refusal::InvalidCertificate)),
        (Some("n1-expired"), Some(Refusal::InvalidCertificate)),
        // Another node's own certificate.
        (Some("n3"), Some(Refusal::WrongHost)),
        (Some("n1-n2"), Some(Refusal::OtherNode)),
        (Some("wildcard"), Some(Refusal::Wildcard)),
        (Some("cn-only"), Some(Refusal::WrongHost)),
        // A listener without TLS.
        (None, Some(Refusal::Handshake)),
    ];
    for (cert, refusal) in cases {
        let port = fake_listener(cert).await;
        let (_plane, client, telemetry) = client_of_n2(port).await;
        let peer = client
            .peer(&id("n1"), &format!("https://n1.knotrel.test:{port}"))
            .unwrap();
        let answer = client.send(&peer, "GET", "/", &[], 1024).await;
        match refusal {
            None => assert_eq!(answer.unwrap().0, StatusCode::OK, "{cert:?}"),
            Some(reason) => {
                let error = answer.unwrap_err();
                assert_eq!(
                    telemetry.internal_tls_refusals(TlsSide::Client, reason),
                    1,
                    "{cert:?}: {error}"
                );
            }
        }
    }
    // n1's own certificate, once n1 is no longer registered (its lease was
    // revoked), and a plain URL, are refused too.
    let port = fake_listener(Some("n1")).await;
    let (plane, client, telemetry) = client_of_n2(port).await;
    revoke(plane.as_ref(), "n1").await;
    let peer = client
        .peer(&id("n1"), &format!("https://n1.knotrel.test:{port}"))
        .unwrap();
    assert!(client.send(&peer, "GET", "/", &[], 1024).await.is_err());
    assert_eq!(
        telemetry.internal_tls_refusals(TlsSide::Client, Refusal::NotRegistered),
        1
    );
    let plain = client.peer(&id("n1"), &format!("http://n1.knotrel.test:{port}"));
    assert!(
        plain
            .unwrap_err()
            .contains("never uses the plain internal URL")
    );
    assert_eq!(
        telemetry.internal_tls_refusals(TlsSide::Client, Refusal::MixedSettings),
        1
    );
}

/// The three revocation outcomes of ADR 0033 decision 6, as the internal
/// listener sees them.
#[tokio::test]
async fn revocation_outcomes_reach_the_internal_listener() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = mutual(&plane, "n1").await;
    let n2 = mutual(&plane, "n2").await;
    let n3 = mutual(&plane, "n3").await;
    let graph = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &graph, 0).await;
    let (_mv, request) = begin_move(&n2, &graph, "n2").await;
    let headers = presented_headers(&request);
    let port = port(&n1).await;
    let open = format!("/internal/v1/transfers/{graph}");
    let as_n2 = async || raw(port, "n1.knotrel.test", Some("n2"), "POST", &open, &headers).await;
    assert_eq!(as_n2().await.unwrap().0, StatusCode::OK);

    // "Stop a node's service": its lease is revoked, its registration goes,
    // and the listener refuses its certificate at once.
    revoke(&n1.client, "n2").await;
    let (status, body) = as_n2().await.unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains(Refusal::NotRegistered.describe())
    );
    // Temporary: the node still holds its etcd user, registers again, and
    // is accepted again once it learns of the loss and joins anew.
    let _ = n2.cluster().renew().await;
    n2.cluster().join().await.unwrap();
    let (status, body) = as_n2().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");

    // "Revoke its ownership": the node stays registered, so its
    // certificate identifies it, but only the control-plane record
    // authorizes a node for a graph. n3 naming itself as destination of
    // n2's move, with n2's token, is refused.
    let mut as_n3 = headers.clone();
    as_n3[1].1 = "n3".into();
    let (status, body) = raw(port, "n1.knotrel.test", Some("n3"), "POST", &open, &as_n3)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"]["code"], "transfer_refused");
    // Its identity was accepted: no internal TLS refusal was counted for it.
    assert!(
        !body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("client certificate")
    );

    // "Exclude the node fully": with its lease revoked and no registration
    // again, every certificate it holds is refused.
    revoke(&n1.client, "n3").await;
    let (status, body) = raw(port, "n1.knotrel.test", Some("n3"), "POST", &open, &as_n3)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains(Refusal::NotRegistered.describe())
    );
    drop(n3);
}

/// ADR 0034 decision 6: a renewed certificate applies to new connections
/// after a reload, and moves go on with it.
#[tokio::test]
async fn a_rotated_certificate_applies_to_new_connections() {
    let _logs = quiet_logs();
    let dir = TempDir::new("mtls-rotation");
    std::fs::create_dir_all(&dir.0).unwrap();
    let place = |from: &str, to: &str| std::fs::copy(pem(from), dir.0.join(to)).unwrap();
    place("ca", "ca.pem");
    place("n2", "cert.pem");
    place("n2-key", "key.pem");
    let rotating = Mutual {
        files: crate::internal::tls::TlsFiles {
            ca: dir.0.join("ca.pem"),
            cert: dir.0.join("cert.pem"),
            key: dir.0.join("key.pem"),
        },
        host: "n2.knotrel.test",
    };
    let plane = MemoryControlPlane::new();
    let n1 = mutual(&plane, "n1").await;
    let n2 = mutual_with(&plane, "n2", rotating).await;
    let first = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &first, 0).await;
    migrate(&n2.service, &Graphs::new(&n2.config), &first)
        .await
        .unwrap();

    // n2's renewed certificate: the same host, a new key. Until the
    // reload, the old one is served.
    let n2_port = port(&n2).await;
    assert_eq!(served_cert(n2_port, "n2.knotrel.test").await, der("n2"));
    let tls = n2.cluster().internal_tls().unwrap();
    // Half a rotation (the new certificate, the old key) does not load,
    // and the old material stays.
    place("n2-rotated", "cert.pem");
    assert!(matches!(
        tls.reload(),
        crate::internal::tls::Reload::Failed(_)
    ));
    assert_eq!(served_cert(n2_port, "n2.knotrel.test").await, der("n2"));
    place("n2-rotated-key", "key.pem");
    assert_eq!(tls.reload(), crate::internal::tls::Reload::Applied);
    assert_eq!(
        served_cert(n2_port, "n2.knotrel.test").await,
        der("n2-rotated")
    );
    assert_eq!(n2.cluster().telemetry().internal_tls_reloads(), (1, 1));

    // A second graph moves to n2 after the reload.
    let second = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &second, 0).await;
    migrate(&n2.service, &Graphs::new(&n2.config), &second)
        .await
        .unwrap();
}

/// ADR 0034 decision 4: a move between a node with `mutual` and a node
/// with `off` is refused before the migration record is written.
#[tokio::test]
async fn moves_between_nodes_with_different_settings_are_refused() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = mutual(&plane, "n1").await;
    let n0 = listening(&plane, "n0").await;
    let graph = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &graph, 0).await;

    let error = migrate(&n0.service, &Graphs::new(&n0.config), &graph)
        .await
        .unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("KNOTREL_CLUSTER_INTERNAL_TLS=off"),
        "{message}"
    );
    let graph_id = GraphId::new(&graph).unwrap();
    assert!(
        n0.client
            .migration(graph_id.clone())
            .await
            .unwrap()
            .is_none()
    );

    // The administration route refuses to record such a move.
    let (status, body) = post_json(
        &n1.app,
        &format!("/v1/cluster/graphs/{graph}/move"),
        json!({"destination": "n0"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "move_refused");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("KNOTREL_CLUSTER_INTERNAL_TLS"),
        "{body}"
    );
    assert!(n1.client.move_request(graph_id).await.unwrap().is_none());
    // Placement for a drain counts only nodes with the same setting.
    assert!(!n1.cluster().same_internal_tls("http://n0:1"));
    assert!(n1.cluster().same_internal_tls("https://n2.knotrel.test:1"));
}

/// ADR 0034 decision 1: what `mutual` requires at startup.
#[test]
fn mutual_tls_is_checked_at_startup() {
    let plane = MemoryControlPlane::new();
    let configure =
        |settings: crate::ClusterSettings| -> Result<crate::ServerConfig, crate::ConfigError> {
            let dir = TempDir::new("mtls-startup");
            let settings = settings.with_control_plane_for_test(
                Arc::new(plane.connect()),
                Arc::new(knotrel_runtime::SystemClock),
                false,
            );
            crate::ServerConfig::default()
                .with_storage_format_upgrade(true)
                .with_data_dir(&dir.0)
                .unwrap()
                .with_cluster(settings)
        };
    let base = || {
        crate::ClusterSettings::new(
            "n1",
            "https://n1.example:8080",
            "127.0.0.1:7443".parse().unwrap(),
        )
        .unwrap()
    };
    let tls = |settings: crate::ClusterSettings, cert: &str| {
        let files = files("ca", cert);
        settings
            .with_internal_mutual_tls(files.ca, files.cert, files.key)
            .unwrap()
    };
    let password = |settings: crate::ClusterSettings| {
        settings
            .with_etcd_auth(crate::EtcdAuthMode::Password, Some(password_file()))
            .unwrap()
    };
    let error =
        |result: Result<crate::ServerConfig, crate::ConfigError>| result.unwrap_err().to_string();

    // Etcd authentication is required (Q6).
    let message = error(configure(
        tls(base(), "n1")
            .with_internal_advertise_url("https://n1.knotrel.test:7443")
            .unwrap(),
    ));
    assert!(
        message.contains("KNOTREL_CLUSTER_ETCD_AUTH=password"),
        "{message}"
    );
    // The certificate must be for the internal URL's host: by default the
    // listener's address.
    let message = error(configure(password(tls(base(), "n1"))));
    assert!(message.contains("127.0.0.1"), "{message}");
    // A wildcard certificate is refused.
    let message = error(configure(
        password(tls(base(), "wildcard"))
            .with_internal_advertise_url("https://n1.knotrel.test:7443")
            .unwrap(),
    ));
    assert!(message.contains("wildcard"), "{message}");
    // The scheme of the internal URL follows the setting.
    let message = tls(base(), "n1")
        .with_internal_advertise_url("http://n1.knotrel.test:7443")
        .unwrap_err()
        .to_string();
    assert!(message.contains("must use https://"), "{message}");
    let message = base()
        .with_internal_advertise_url("http://n1.knotrel.test:7443")
        .unwrap()
        .with_internal_mutual_tls("a", "b", "c")
        .unwrap_err()
        .to_string();
    assert!(message.contains("must use https://"), "{message}");
    let message = base()
        .with_internal_mutual_tls("", "b", "c")
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("KNOTREL_CLUSTER_INTERNAL_CA_FILE"),
        "{message}"
    );
    // A valid node certificate starts, with the default https:// URL.
    let config = configure(password(tls(base(), "ip"))).unwrap();
    let cluster = config.cluster().unwrap();
    assert_eq!(cluster.internal_tls(), crate::InternalTlsMode::Mutual);
    assert_eq!(
        crate::cluster::internal_url(cluster),
        "https://127.0.0.1:7443"
    );
}

/// A connection that never completes its handshake is dropped after
/// [`crate::internal::server::HANDSHAKE_TIMEOUT`] and counted.
#[tokio::test]
async fn a_handshake_that_never_comes_is_dropped() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n1 = mutual(&plane, "n1").await;
    let port = port(&n1).await;
    let before = listener_refusals(&n1, Refusal::Handshake);
    let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let mut answer = Vec::new();
    let _ = tcp.read_to_end(&mut answer).await;
    assert!(answer.is_empty(), "{answer:?}");
    eventually(async || listener_refusals(&n1, Refusal::Handshake) == before + 1).await;
}

/// A node that runs its background tasks serves its internal listener over
/// mutual TLS and reloads its files on its own.
#[tokio::test]
async fn a_running_node_serves_its_internal_listener_over_mutual_tls() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let build = Build {
        background: true,
        mutual: Some(Mutual::node("n1")),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let address = n1.config.cluster().unwrap().internal_listen();
    // The listener binds in the background; port 0 means a free one, so
    // only the task's start is observable here.
    assert_eq!(address.ip().to_string(), "127.0.0.1");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(n1.cluster().internal_tls().is_some());
}

/// A node with `off` that runs its background tasks serves its internal
/// listener over plain HTTP, as in 1.7.
#[tokio::test]
async fn a_running_node_with_tls_off_serves_plain_http() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let build = Build {
        background: true,
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(n0.cluster().internal_tls().is_none());
}

/// A node with internal mutual TLS and a backup directory of its own.
async fn mutual_with_backups(plane: &MemoryControlPlane, name: &'static str) -> (Node, TempDir) {
    let dir = TempDir::new(&format!("mtls-backups-{name}"));
    let path = dir.0.clone();
    let build = Build {
        listening: true,
        mutual: Some(Mutual::node(name)),
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config.with_backup_dir(path).unwrap()
        })),
        ..Build::default()
    };
    let node = node_built(plane, name, build).await;
    keep_lease(&node);
    (node, dir)
}

/// ADR 0046 decision 3: with internal mutual TLS, `scope=cluster` lists
/// every node's backups through the shared internal client.
#[tokio::test]
async fn cluster_backup_discovery_runs_over_mutual_tls() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (n1, _d1) = mutual_with_backups(&plane, "n1").await;
    let (n2, _d2) = mutual_with_backups(&plane, "n2").await;
    let graph = create(&n2, json!({"mode": "durable"})).await;
    link(&n2, &graph, 0).await;
    let (status, body) =
        post_json(&n2.app, &format!("/v1/graphs/{graph}/backups"), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let backup = body["backup_id"].as_str().unwrap().to_owned();

    let (status, body) = get_json(&n1.app, "/v1/backups?scope=cluster").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["partial"], false, "{body}");
    let nodes: Vec<_> = body["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| (node["node"].clone(), node["status"].clone()))
        .collect();
    assert_eq!(
        nodes,
        [
            (json!("n1"), json!("listed")),
            (json!("n2"), json!("listed"))
        ]
    );
    assert_eq!(body["backups"][0]["backup_id"], backup.as_str());
    assert_eq!(body["backups"][0]["node"], "n2");
    for reason in Refusal::ALL {
        assert_eq!(listener_refusals(&n2, reason), 0);
    }
}

/// ADR 0046 decision 3 on the listener: the backup listing answers only a
/// registered node whose certificate identifies the node it names, and
/// refuses everything else before it reads the query or the directory.
#[tokio::test]
async fn the_backup_listing_answers_only_the_node_it_names() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (n1, _d1) = mutual_with_backups(&plane, "n1").await;
    let _n2 = mutual(&plane, "n2").await;
    let _n3 = mutual(&plane, "n3").await;
    let port = port(&n1).await;
    let path = "/internal/v1/backups?limit=10";
    let as_n2 = [("x-knotrel-node", "n2".to_owned())];
    let send = async |cert: Option<&str>, headers: &[(&str, String)]| {
        raw(port, "n1.knotrel.test", cert, "GET", path, headers).await
    };

    // Refused in the handshake: no certificate, an untrusted CA, expired.
    for (cert, reason) in [
        (None, Refusal::NoCertificate),
        (Some("n1-untrusted"), Refusal::InvalidCertificate),
        (Some("n1-expired"), Refusal::InvalidCertificate),
    ] {
        let before = listener_refusals(&n1, reason);
        let answer = send(cert, &as_n2).await;
        assert!(answer.is_err(), "{cert:?}: {answer:?}");
        eventually(async || listener_refusals(&n1, reason) == before + 1).await;
    }

    // Refused per request: another node's certificate, one for several
    // nodes, a wildcard, and a request that names no node.
    type Case<'a> = (&'a str, &'a [(&'a str, String)], &'a str);
    let cases: [Case<'_>; 5] = [
        ("n3", &as_n2, Refusal::WrongHost.describe()),
        ("n1-n2", &as_n2, Refusal::OtherNode.describe()),
        ("wildcard", &as_n2, Refusal::Wildcard.describe()),
        ("n2", &[], "names no valid asking node"),
        (
            "n2",
            &[("x-knotrel-node", "not a node".to_owned())],
            "names no valid asking node",
        ),
    ];
    for (cert, headers, why) in cases {
        let events = peer_refused_events(&n1);
        let (status, body) = send(Some(cert), headers).await.unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN, "{cert}: {body}");
        assert_eq!(body["error"]["code"], "listing_refused", "{cert}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.contains(why), "{cert}: {message}");
        assert_eq!(peer_refused_events(&n1), events + 1, "{cert}");
    }

    // n2's own certificate, naming n2, is answered.
    let (status, body) = send(Some("n2"), &as_n2).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["backups"], json!([]));

    // A node no longer registered is refused at once.
    revoke(&n1.client, "n2").await;
    let (status, body) = send(Some("n2"), &as_n2).await.unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains(Refusal::NotRegistered.describe())
    );
}

/// ADR 0046 decision 3 on the client side: the asking node lists a node
/// only if the listener's certificate identifies it, never over plain
/// HTTP.
#[tokio::test]
async fn cluster_discovery_marks_nodes_it_cannot_identify() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (n1, _d1) = mutual_with_backups(&plane, "n1").await;
    // n2 is registered at the address of a listener that presents n3's
    // certificate.
    let impostor = fake_listener(Some("n3")).await;
    register(
        &plane.connect(),
        "n2",
        &format!("https://n2.knotrel.test:{impostor}"),
    )
    .await;
    let (status, body) = get_json(&n1.app, "/v1/backups?scope=cluster").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["partial"], true, "{body}");
    assert_eq!(body["nodes"][1]["node"], "n2");
    assert_eq!(body["nodes"][1]["status"], "unreachable");
    assert!(
        n1.cluster()
            .telemetry()
            .internal_tls_refusals(TlsSide::Client, Refusal::WrongHost)
            > 0
    );
}

/// The backup listing answers 503 `listing_failed` when it cannot read the
/// registrations it checks the client certificate against.
#[tokio::test]
async fn the_backup_listing_needs_the_registrations() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let script = Arc::new(crate::scripted_plane::ScriptedPlane::new(plane.connect()));
    let dir = TempDir::new("mtls-backups-scripted");
    let path = dir.0.clone();
    let build = Build {
        listening: true,
        mutual: Some(Mutual::node("n1")),
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config.with_backup_dir(path).unwrap()
        })),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let _n2 = mutual(&plane, "n2").await;
    let port = port(&n1).await;
    let down = knotrel_cluster::ControlPlaneError::Unavailable("down".into());
    script.fail("nodes", down, 1);
    let as_n2 = [("x-knotrel-node", "n2".to_owned())];
    let (status, body) = raw(
        port,
        "n1.knotrel.test",
        Some("n2"),
        "GET",
        "/internal/v1/backups",
        &as_n2,
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "listing_failed");
    // Once they can be read again (through the trait's default, which knows
    // no creation revisions and so contests no host here), n2 is answered.
    let (status, body) = raw(
        port,
        "n1.knotrel.test",
        Some("n2"),
        "GET",
        "/internal/v1/backups",
        &as_n2,
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
}
