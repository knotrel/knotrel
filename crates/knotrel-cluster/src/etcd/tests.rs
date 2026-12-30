//! The etcd answer parsers, write construction and watch decoding, without
//! a server. `tests/etcd.rs` runs the operations against a real etcd.

use serde_json::{Value as Json, json};

use super::watch::{Decoder, prefix};
use super::*;
use crate::model::{Change, GraphState, MigrationState};

fn layout() -> Layout {
    Layout::new("/k/")
}

fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

fn node(id: &str) -> ClusterNodeId {
    ClusterNodeId::new(id).unwrap()
}

fn acme() -> TenantId {
    TenantId::named("acme").unwrap()
}

fn entry(id: &str) -> CatalogEntry {
    CatalogEntry {
        graph: graph(id),
        tenant: acme(),
        record: "{}".into(),
        owner: node("n1"),
        epoch: Epoch::new(1),
        state: GraphState::Active,
        created_at_ms: 5,
        replica_set: None,
    }
}

fn claim(id: &str) -> Claim {
    Claim {
        graph: graph(id),
        owner: node("n1"),
        epoch: Epoch::new(1),
        lease: LeaseId::new(7),
    }
}

fn record(id: &str) -> MigrationRecord {
    MigrationRecord {
        graph: graph(id),
        source: node("n1"),
        destination: node("n2"),
        epoch: Epoch::new(1),
        state: MigrationState::Copying,
    }
}

fn registration(id: &str) -> NodeRegistration {
    NodeRegistration {
        node: node(id),
        lease: LeaseId::new(7),
        client_url: "https://n:1".into(),
        internal_url: "http://n:2".into(),
        advertised: String::new(),
    }
}

fn reservation(id: &str) -> Reservation {
    Reservation {
        graph: graph(id),
        tenant: acme(),
        bytes: 4096,
        created_at_ms: 1,
    }
}

fn b64(text: &str) -> String {
    base64_encode(text.as_bytes())
}

/// A gateway kv for `key` holding `value`.
fn kv_json(key: &Key, value: &[u8], mod_revision: u64, lease: u64) -> Json {
    json!({
        "key": b64(&layout().key(key)),
        "value": base64_encode(value),
        "mod_revision": mod_revision.to_string(),
        "lease": lease.to_string(),
    })
}

fn decoded_key(json: &Json) -> String {
    String::from_utf8(base64_decode(json.as_str().unwrap()).unwrap()).unwrap()
}

#[test]
fn settings_are_checked_before_any_connection() {
    let config = EtcdConfig::new(vec!["https://e:2379".into()], "/ca", "/cert", "/key");
    assert_eq!(config.prefix, EtcdConfig::DEFAULT_PREFIX);
    assert_eq!(config.request_timeout, EtcdConfig::DEFAULT_REQUEST_TIMEOUT);

    let mut bad_prefix = config.clone();
    bad_prefix.prefix = "knotrel".into();
    let error = EtcdControlPlane::connect(bad_prefix).unwrap_err();
    assert!(error.to_string().contains("prefix"), "{error}");
    let mut no_slash = config.clone();
    no_slash.prefix = "/knotrel".into();
    assert!(EtcdControlPlane::connect(no_slash).is_err());

    let mut zero = config.clone();
    zero.request_timeout = Duration::ZERO;
    let error = EtcdControlPlane::connect(zero).unwrap_err();
    assert!(error.to_string().contains("timeout"), "{error}");

    // The TLS files do not exist.
    let error = EtcdControlPlane::connect(config).unwrap_err();
    assert!(matches!(error, ControlPlaneError::Invalid(_)), "{error}");
}

#[test]
fn integers_and_bytes_follow_proto3_json() {
    assert_eq!(int(Some(&json!("-3"))), Some(-3));
    assert_eq!(int(Some(&json!(4))), Some(4));
    assert_eq!(int(Some(&json!("x"))), None);
    assert_eq!(int(Some(&json!(true))), None);
    assert_eq!(int(None), None);
    assert_eq!(uint(None).unwrap(), 0);
    assert_eq!(uint(Some(&json!("12"))).unwrap(), 12);
    assert!(uint(Some(&json!("-1"))).is_err());
    assert!(uint(Some(&json!([]))).is_err());
    assert_eq!(
        header_revision(&json!({"header": {"revision": "9"}})).unwrap(),
        9
    );
    assert_eq!(header_revision(&json!({})).unwrap(), 0);
    // etcd's cluster IDs use the whole uint64 range.
    assert_eq!(
        header_cluster_id(&json!({"header": {"cluster_id": "14841639068965178418"}}))
            .unwrap()
            .get(),
        14_841_639_068_965_178_418
    );
    assert_eq!(
        header_cluster_id(&json!({"header": {"cluster_id": 7}}))
            .unwrap()
            .get(),
        7
    );
    for answer in [
        json!({}),
        json!({"header": {"cluster_id": "0"}}),
        json!({"header": {"cluster_id": "x"}}),
    ] {
        assert!(header_cluster_id(&answer).is_err(), "{answer}");
    }

    assert_eq!(bytes_field(None).unwrap(), Vec::<u8>::new());
    assert_eq!(bytes_field(Some(&json!(b64("ab")))).unwrap(), b"ab");
    assert!(bytes_field(Some(&json!("not base64!"))).is_err());
    assert!(bytes_field(Some(&json!(3))).is_err());

    let pairs =
        kvs(&json!({"kvs": [{"key": b64("a"), "mod_revision": "2"}, {"key": b64("b")}]})).unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].key, b"a");
    assert_eq!(pairs[0].mod_revision, 2);
    assert_eq!(pairs[1].lease, 0);
    assert!(kvs(&json!({})).unwrap().is_empty());
    assert!(kvs(&json!({"kvs": [{"lease": "x"}]})).is_err());
    let error = gateway_error("odd");
    assert!(matches!(error, ControlPlaneError::Unavailable(_)));
}

#[test]
fn lease_answers_are_read() {
    let asked = LeaseTtl::from_secs(10).unwrap();
    let grant = granted(&json!({"ID": "77", "TTL": "8"}), asked).unwrap();
    assert_eq!(grant.lease, LeaseId::new(77));
    assert_eq!(grant.ttl.as_secs(), 8);
    // An out-of-range time-to-live keeps the one asked for.
    assert_eq!(granted(&json!({"ID": "77"}), asked).unwrap().ttl, asked);
    assert!(granted(&json!({"TTL": "8"}), asked).is_err());
    assert!(granted(&json!({"ID": "x"}), asked).is_err());

    let lease = LeaseId::new(77);
    assert_eq!(
        kept_alive(&json!({"result": {"TTL": "9"}}), lease)
            .unwrap()
            .as_secs(),
        9
    );
    assert_eq!(
        kept_alive(&json!({"TTL": "4"}), lease).unwrap().as_secs(),
        4
    );
    assert_eq!(
        kept_alive(&json!({"result": {"TTL": "999999"}}), lease)
            .unwrap()
            .as_secs(),
        LeaseTtl::MAX_SECS
    );
    for gone in [json!({"result": {}}), json!({"result": {"TTL": "-1"}})] {
        assert_eq!(
            kept_alive(&gone, lease).unwrap_err(),
            ControlPlaneError::Conflict(Conflict::LeaseNotFound { lease })
        );
    }
}

#[test]
fn guarded_writes_report_their_outcome() {
    assert_eq!(
        committed(&json!({"succeeded": true, "header": {"revision": "5"}})).unwrap(),
        Some(Revision::new(5))
    );
    assert_eq!(
        committed(&json!({"header": {"revision": "5"}})).unwrap(),
        None
    );
    assert!(committed(&json!({"succeeded": true, "header": {"revision": "x"}})).is_err());

    let gone = || Failure::Status {
        code: 5,
        message: "etcdserver: requested lease not found".into(),
    };
    let claim_write = [Write::DeleteClaim(graph("g")), Write::PutClaim(claim("g"))];
    assert_eq!(
        write_failure(gone(), &claim_write),
        ControlPlaneError::Conflict(Conflict::LeaseNotFound {
            lease: LeaseId::new(7)
        })
    );
    assert_eq!(
        write_failure(gone(), &[Write::PutNode(registration("n1"))]),
        ControlPlaneError::Conflict(Conflict::LeaseNotFound {
            lease: LeaseId::new(7)
        })
    );
    assert_eq!(
        write_failure(gone(), &[]),
        ControlPlaneError::Conflict(Conflict::LeaseNotFound {
            lease: LeaseId::new(0)
        })
    );
    assert!(write_failure(Failure::Sent("cut".into()), &claim_write).may_have_applied());
}

#[test]
fn reads_decode_every_kind_and_remember_revisions() {
    let token = TransferToken::generate().unwrap();
    let tenant = TenantState {
        graphs: 3,
        creations: Vec::new(),
    };
    let keys = [
        Key::Entry(graph("g")),
        Key::Claim(graph("g")),
        Key::Migration(graph("g")),
        Key::Token(graph("g")),
        Key::Node(node("n1")),
        Key::Tenant(acme()),
        Key::Index(acme(), graph("g")),
        Key::Reservations(node("n1")),
        Key::Entry(graph("absent")),
    ];
    let values: [Vec<u8>; 8] = [
        codec::encode_entry(&entry("g")),
        codec::encode_claim(&claim("g")),
        codec::encode_migration(&record("g")),
        token.expose_hex().into_bytes(),
        codec::encode_node(&registration("n1")),
        codec::encode_tenant(&tenant),
        Vec::new(),
        codec::encode_reservations(&[reservation("g")]),
    ];
    let mut responses: Vec<Json> = keys
        .iter()
        .zip(&values)
        .enumerate()
        .map(|(index, (key, value))| {
            json!({"response_range": {"kvs": [kv_json(key, value, index as u64 + 1, 7)]}})
        })
        .collect();
    responses.push(json!({"response_range": {}}));
    let answer = json!({"header": {"revision": "20"}, "responses": responses});
    let alive = HashMap::from([(LeaseId::new(9), false)]);
    let snapshot = Snapshot::from_answer(&layout(), &keys, &answer, alive).unwrap();

    assert_eq!(snapshot.revision, 20);
    let revisions: Vec<u64> = snapshot
        .read
        .iter()
        .map(|(_, revision)| *revision)
        .collect();
    assert_eq!(revisions, [1, 2, 3, 4, 5, 6, 7, 8, 0]);
    let g = graph("g");
    assert_eq!(snapshot.entry(&g).unwrap().value, entry("g"));
    assert_eq!(snapshot.entry(&g).unwrap().revision, Revision::new(1));
    assert_eq!(snapshot.claim(&g).unwrap().value, claim("g"));
    assert_eq!(snapshot.migration(&g).unwrap().value, record("g"));
    assert_eq!(snapshot.token(&g), Some(&token));
    assert_eq!(
        snapshot.node(&node("n1")).unwrap().value,
        registration("n1")
    );
    assert_eq!(snapshot.tenant(&acme()).unwrap().graphs, 3);
    assert_eq!(snapshot.reservations(&node("n1")), [reservation("g")]);
    assert!(snapshot.reservations(&node("n2")).is_empty());
    assert!(snapshot.entry(&graph("absent")).is_none());
    assert!(!snapshot.lease_alive(LeaseId::new(9)));
    assert!(snapshot.lease_alive(LeaseId::new(10)));

    let compare = compares(&layout(), &snapshot);
    assert_eq!(compare.len(), keys.len());
    assert_eq!(decoded_key(&compare[0]["key"]), "/k/graphs/g");
    assert_eq!(compare[0]["mod_revision"], "1");
    assert_eq!(compare[8]["mod_revision"], "0");
    assert_eq!(compare[8]["target"], "MOD");

    let short = json!({"responses": [{"response_range": {}}]});
    assert!(Snapshot::from_answer(&layout(), &keys, &short, HashMap::new()).is_err());
    let corrupt =
        json!({"responses": [{"response_range": {"kvs": [kv_json(&keys[0], b"{", 1, 0)]}}]});
    assert!(matches!(
        Snapshot::from_answer(&layout(), &keys[..1], &corrupt, HashMap::new()),
        Err(ControlPlaneError::Corrupt { .. })
    ));
}

#[test]
fn writes_keep_the_index_and_tokens_in_step() {
    let token = TransferToken::generate().unwrap();
    let empty = Snapshot::default();
    let writes = [
        Write::PutEntry(entry("g")),
        Write::PutClaim(claim("g")),
        Write::PutMigration(record("g"), Some(token.clone())),
        Write::PutMigration(record("g"), None),
        Write::DeleteMigration(graph("g")),
        Write::DeleteClaim(graph("g")),
        Write::DeleteEntry(graph("g")),
        Write::PutTenant(acme(), TenantState::default()),
        Write::PutNode(registration("n1")),
        Write::PutReservations(node("n1"), vec![reservation("g")]),
        Write::PutReservations(node("n1"), Vec::new()),
    ];
    let ops = operations(&layout(), &empty, &writes);
    let described: Vec<(String, String, Option<String>)> = ops
        .iter()
        .map(|op| {
            let (kind, body) = op.as_object().unwrap().iter().next().unwrap();
            let lease = body.get("lease").and_then(Json::as_str).map(str::to_owned);
            (kind.clone(), decoded_key(&body["key"]), lease)
        })
        .collect();
    let index = layout().key(&Key::Index(acme(), graph("g")));
    let expected = [
        ("request_put", "/k/graphs/g".to_owned(), None),
        ("request_put", index, None),
        (
            "request_put",
            "/k/claims/g".to_owned(),
            Some("7".to_owned()),
        ),
        ("request_put", "/k/migrations/g".to_owned(), None),
        ("request_put", "/k/tokens/g".to_owned(), None),
        ("request_put", "/k/migrations/g".to_owned(), None),
        ("request_delete_range", "/k/migrations/g".to_owned(), None),
        ("request_delete_range", "/k/tokens/g".to_owned(), None),
        ("request_delete_range", "/k/claims/g".to_owned(), None),
        ("request_delete_range", "/k/graphs/g".to_owned(), None),
        ("request_put", "/k/tenants/nacme".to_owned(), None),
        (
            "request_put",
            "/k/nodes/n1".to_owned(),
            Some("7".to_owned()),
        ),
        ("request_put", "/k/reservations/n1".to_owned(), None),
        (
            "request_delete_range",
            "/k/reservations/n1".to_owned(),
            None,
        ),
    ];
    let expected: Vec<(String, String, Option<String>)> = expected
        .into_iter()
        .map(|(kind, key, lease)| (kind.to_owned(), key, lease))
        .collect();
    assert_eq!(described, expected);
    let token_value = &ops[4]["request_put"]["value"];
    assert_eq!(
        base64_decode(token_value.as_str().unwrap()).unwrap(),
        token.expose_hex().into_bytes()
    );
    let reservations = &ops[12]["request_put"]["value"];
    assert_eq!(
        codec::decode_reservations(
            "/k/reservations/n1",
            &base64_decode(reservations.as_str().unwrap()).unwrap()
        )
        .unwrap(),
        [reservation("g")]
    );

    // With the entry already stored, a put keeps its index key and a
    // delete removes it.
    let mut stored = Snapshot::default();
    stored.entries.insert(
        graph("g"),
        Versioned {
            value: entry("g"),
            revision: Revision::new(3),
        },
    );
    let ops = operations(
        &layout(),
        &stored,
        &[Write::PutEntry(entry("g")), Write::DeleteEntry(graph("g"))],
    );
    let keys: Vec<String> = ops
        .iter()
        .map(|op| decoded_key(&op.as_object().unwrap().values().next().unwrap()["key"]))
        .collect();
    let index = layout().key(&Key::Index(acme(), graph("g")));
    assert_eq!(keys, ["/k/graphs/g", "/k/graphs/g", index.as_str()]);
}

#[test]
fn listings_decode_pages() {
    let layout = layout();
    let prefix = layout.index_prefix(&acme());
    let kvs: Vec<Kv> = ["a", "b", "c"]
        .into_iter()
        .map(|id| Kv {
            key: layout.key(&Key::Index(acme(), graph(id))).into_bytes(),
            ..Kv::default()
        })
        .chain([Kv {
            key: b"/k/index/other".to_vec(),
            ..Kv::default()
        }])
        .collect();
    let (graphs, more) = index_page(&layout, &prefix, &kvs, 2);
    assert_eq!(graphs, [graph("a"), graph("b")]);
    assert!(more);
    let (graphs, more) = index_page(&layout, &prefix, &kvs, 3);
    assert_eq!(graphs.len(), 3);
    assert!(!more);

    let nodes = [Kv {
        key: b"/k/nodes/n1".to_vec(),
        value: codec::encode_node(&registration("n1")),
        mod_revision: 4,
        create_revision: 3,
        lease: 7,
    }];
    let decoded = decode_all(&nodes, |name, kv| {
        codec::decode_node(name, &kv.value, LeaseId::new(kv.lease))
    })
    .unwrap();
    assert_eq!(decoded, [registration("n1")]);
}

#[test]
fn watch_scopes_map_to_prefixes() {
    let layout = layout();
    let cases = [
        (WatchScope::All, "/k/"),
        (WatchScope::Graph(graph("g")), "/k/"),
        (WatchScope::Catalog, "/k/graphs/"),
        (WatchScope::Claims, "/k/claims/"),
        (WatchScope::Migrations, "/k/migrations/"),
        (WatchScope::Nodes, "/k/nodes/"),
    ];
    for (scope, expected) in cases {
        assert_eq!(prefix(&layout, &scope), expected);
    }
}

fn event(key: &Key, value: &[u8], revision: u64, deleted: Option<Json>) -> Json {
    let mut event = json!({"kv": kv_json(key, value, revision, 7)});
    if let Some(kind) = deleted {
        event["type"] = kind;
    }
    event
}

#[test]
fn watch_messages_become_events_across_chunks() {
    let mut decoder = Decoder::new(layout(), WatchScope::All);
    assert_eq!(decoder.next().unwrap(), None);
    let message = json!({"result": {
        "header": {"revision": "9"},
        "events": [
            event(&Key::Entry(graph("g")), &codec::encode_entry(&entry("g")), 3, None),
            event(&Key::Claim(graph("g")), &codec::encode_claim(&claim("g")), 4, None),
            event(&Key::Migration(graph("g")), &codec::encode_migration(&record("g")), 5, None),
            event(&Key::Node(node("n1")), &codec::encode_node(&registration("n1")), 6, None),
            event(&Key::Tenant(acme()), b"{}", 6, None),
            event(&Key::Entry(graph("g")), b"", 7, Some(json!("DELETE"))),
            event(&Key::Claim(graph("g")), b"", 7, Some(json!(1))),
            event(&Key::Migration(graph("g")), b"", 7, Some(json!("DELETE"))),
            event(&Key::Node(node("n1")), b"", 8, Some(json!("DELETE"))),
            event(&Key::Token(graph("g")), b"", 8, Some(json!("DELETE"))),
        ],
    }});
    let bytes = serde_json::to_vec(&json!({"result": {"created": true}})).unwrap();
    let mut stream = bytes;
    stream.extend_from_slice(b"\n");
    stream.extend(serde_json::to_vec(&message).unwrap());
    let (first, second) = stream.split_at(stream.len() / 2);
    decoder.push(first);
    assert_eq!(decoder.next().unwrap(), None);
    decoder.push(second);
    decoder.push(b"\n ");

    let mut changes = Vec::new();
    while let Some(event) = decoder.next().unwrap() {
        changes.push((event.revision.get(), event.change));
    }
    let expected = vec![
        (
            3,
            Change::Graph(Versioned {
                value: entry("g"),
                revision: Revision::new(3),
            }),
        ),
        (
            4,
            Change::Claim(Versioned {
                value: claim("g"),
                revision: Revision::new(4),
            }),
        ),
        (
            5,
            Change::Migration(Versioned {
                value: record("g"),
                revision: Revision::new(5),
            }),
        ),
        (
            6,
            Change::Node(Versioned {
                value: registration("n1"),
                revision: Revision::new(6),
            }),
        ),
        (7, Change::GraphRemoved(graph("g"))),
        (7, Change::ClaimRemoved(graph("g"))),
        (7, Change::MigrationRemoved(graph("g"))),
        (8, Change::NodeRemoved(node("n1"))),
    ];
    assert_eq!(changes, expected);
}

#[test]
fn watch_scopes_filter_events() {
    let mut decoder = Decoder::new(layout(), WatchScope::Graph(graph("h")));
    let message = json!({"result": {"events": [
        event(&Key::Entry(graph("g")), b"", 3, Some(json!("DELETE"))),
        event(&Key::Entry(graph("h")), b"", 4, Some(json!("DELETE"))),
    ]}});
    decoder.push(&serde_json::to_vec(&message).unwrap());
    let event = decoder.next().unwrap().unwrap();
    assert_eq!(event.change, Change::GraphRemoved(graph("h")));
    assert_eq!(decoder.next().unwrap(), None);
}

#[test]
fn watch_errors_are_reported() {
    let failure = |message: Json| {
        let mut decoder = Decoder::new(layout(), WatchScope::All);
        decoder.push(&serde_json::to_vec(&message).unwrap());
        decoder.next().unwrap_err()
    };
    assert_eq!(
        failure(json!({"result": {"canceled": true, "compact_revision": "12"}})),
        ControlPlaneError::Compacted {
            compact_revision: Revision::new(12)
        }
    );
    assert_eq!(
        failure(json!({"result": {"canceled": true, "cancel_reason": "permission denied"}})),
        ControlPlaneError::Unavailable("etcd: permission denied".into())
    );
    assert_eq!(
        failure(json!({"result": {"canceled": true}})),
        ControlPlaneError::Unavailable("etcd: the watch was canceled".into())
    );
    assert!(matches!(
        failure(json!({"error": {"grpc_code": 14, "message": "stream lost"}})),
        ControlPlaneError::Unavailable(detail) if detail.contains("stream lost")
    ));
    assert!(matches!(
        failure(json!({"result": {"events": [{"kv": {"key": 3}}]}})),
        ControlPlaneError::Unavailable(_)
    ));
    let corrupt = event(&Key::Entry(graph("g")), b"{", 3, None);
    assert!(matches!(
        failure(json!({"result": {"events": [corrupt]}})),
        ControlPlaneError::Corrupt { .. }
    ));

    let mut decoder = Decoder::new(layout(), WatchScope::All);
    decoder.push(b"]");
    assert!(decoder.next().is_err());
}

#[test]
fn a_claim_past_the_last_epoch_is_refused() {
    let mut snapshot = Snapshot::default();
    let mut exhausted = entry("g");
    exhausted.epoch = Epoch::new(u64::MAX);
    let versioned = |value| Versioned {
        value,
        revision: Revision::new(1),
    };
    snapshot.entries.insert(graph("g"), versioned(exhausted));
    snapshot.nodes.insert(
        node("n1"),
        Versioned {
            value: registration("n1"),
            revision: Revision::new(1),
        },
    );
    let request = ClaimRequest {
        graph: graph("g"),
        node: node("n1"),
        lease: LeaseId::new(7),
        expected_epoch: Epoch::new(u64::MAX),
    };
    assert!(matches!(
        rules::claim(&snapshot, request, None),
        Err(ControlPlaneError::Conflict(Conflict::EpochExhausted))
    ));
}

async fn fake_plane(
    handler: impl Fn(&str, &str) -> super::fake::Reply + Send + Sync + 'static,
) -> EtcdControlPlane {
    use super::fake::{fixture, serve};
    let endpoint = serve(handler).await;
    EtcdControlPlane::connect(EtcdConfig::new(
        vec![endpoint],
        fixture("ca.pem"),
        fixture("client.pem"),
        fixture("client-key.pem"),
    ))
    .unwrap()
}

#[tokio::test]
async fn writes_give_up_when_values_keep_changing() {
    use super::fake::Reply;
    let cp = fake_plane(|_, body| {
        let request: Json = serde_json::from_str(body).unwrap();
        if request.get("compare").is_some() {
            return Reply::Json(200, r#"{"header":{"revision":"5"}}"#.into());
        }
        let reads = request["success"].as_array().map_or(0, Vec::len);
        let responses = vec![json!({"response_range": {}}); reads];
        Reply::Json(
            200,
            json!({"header": {"revision": "5"}, "responses": responses}).to_string(),
        )
    })
    .await;
    let error = cp.register_node(registration("n1")).await.unwrap_err();
    assert!(
        matches!(&error, ControlPlaneError::Unavailable(detail) if detail.contains("32 attempts")),
        "{error}"
    );
}

#[tokio::test]
async fn broken_watch_streams_are_reported() {
    use super::fake::Reply;
    let watches = std::sync::atomic::AtomicUsize::new(0);
    let cp = fake_plane(move |_, _| {
        // The first watch ends at once; the second breaks mid-stream.
        if watches.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            Reply::Json(200, String::new())
        } else {
            Reply::Chunks(vec![r#"{"result":{"created":true}}"#.into()])
        }
    })
    .await;
    let mut ended = cp.watch(WatchScope::Catalog, Revision::ZERO).await.unwrap();
    let error = ended.next().await.unwrap_err();
    assert_eq!(
        error,
        ControlPlaneError::Unavailable("etcd closed the watch".into())
    );
    let mut cut = cp.watch(WatchScope::Claims, Revision::ZERO).await.unwrap();
    assert!(matches!(
        cut.next().await,
        Err(ControlPlaneError::Unavailable(_))
    ));
}

#[tokio::test]
async fn the_cluster_id_is_read_from_a_response_header() {
    use super::fake::Reply;
    let cp = fake_plane(|path, _| {
        assert_eq!(path, "/v3/kv/range");
        Reply::Json(
            200,
            r#"{"header":{"cluster_id":"14841639068965178418","revision":"3"}}"#.into(),
        )
    })
    .await;
    assert_eq!(
        cp.cluster_id().await.unwrap().to_string(),
        "cdf818194e3a8c32"
    );
}

#[tokio::test]
async fn lease_calls_use_their_own_connections() {
    use super::fake::Reply;
    use super::transport::Lane;
    let cp = fake_plane(|path, body| match path {
        "/v3/lease/grant" => Reply::Json(200, r#"{"ID":"77","TTL":"8"}"#.into()),
        "/v3/lease/keepalive" => Reply::Json(200, r#"{"result":{"TTL":"9"}}"#.into()),
        "/v3/lease/revoke" if body.contains("\"77\"") => Reply::Json(200, "{}".into()),
        "/v3/lease/revoke" if body.contains("\"78\"") => Reply::Json(
            404,
            r#"{"code":5,"message":"etcdserver: requested lease not found"}"#.into(),
        ),
        _ => Reply::Json(400, r#"{"code":9,"message":"refused"}"#.into()),
    })
    .await;
    let grant = cp
        .grant_lease(LeaseTtl::from_secs(10).unwrap())
        .await
        .unwrap();
    assert_eq!(grant.lease, LeaseId::new(77));
    assert_eq!(cp.keep_alive(grant.lease).await.unwrap().as_secs(), 9);
    cp.revoke_lease(grant.lease).await.unwrap();
    // A lease already gone is revoked; any other refusal is reported.
    cp.revoke_lease(LeaseId::new(78)).await.unwrap();
    assert!(cp.revoke_lease(LeaseId::new(79)).await.is_err());
    // One reused connection of the lease lane, none of the catalog's.
    assert_eq!(cp.transport.opened(Lane::Lease), 1);
    assert_eq!(cp.transport.opened(Lane::Catalog), 0);
}

/// A watch on a member that falls silent is opened again on another
/// member, from the revision after the last event (#409). On knotrel 1.5.0
/// to 1.7.0 the watch waited for the silent member forever.
#[tokio::test]
async fn a_watch_on_a_member_that_falls_silent_moves_to_another() {
    use super::fake::{Reply, fixture, serve};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    let created = r#"{"result":{"created":true}}"#.to_owned();
    // The first member answers the first watch, then falls silent.
    let watches = AtomicUsize::new(0);
    let first_created = created.clone();
    let first = serve(move |_, _| {
        if watches.fetch_add(1, Ordering::SeqCst) == 0 {
            Reply::ChunksThenHang(vec![first_created.clone()])
        } else {
            Reply::Hang
        }
    })
    .await;
    let message = json!({"result": {
        "header": {"revision": "9"},
        "events": [event(&Key::Entry(graph("g")), &codec::encode_entry(&entry("g")), 9, None)],
    }})
    .to_string();
    let starts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&starts);
    let second = serve(move |_, body| {
        let request: Json = serde_json::from_str(body).unwrap();
        let start = request["create_request"]["start_revision"].clone();
        recorded.lock().unwrap().push(start);
        Reply::ChunksThenHang(vec![created.clone(), message.clone()])
    })
    .await;
    let mut config = EtcdConfig::new(
        vec![first, second],
        fixture("ca.pem"),
        fixture("client.pem"),
        fixture("client-key.pem"),
    );
    config.prefix = "/k/".into();
    config.request_timeout = Duration::from_millis(200);
    let cp = EtcdControlPlane::connect(config).unwrap();
    let mut watcher = cp
        .watch(WatchScope::Catalog, Revision::new(8))
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(10), watcher.next())
        .await
        .expect("the watch left the silent member")
        .unwrap();
    assert_eq!(event.revision, Revision::new(9));
    assert!(matches!(event.change, Change::Graph(_)), "{event:?}");
    // It resumed where it stood: from revision 9, the one after 8.
    assert_eq!(*starts.lock().unwrap(), [json!("9")]);
}

/// A watch on a member that accepts every watch and then sends nothing, as
/// a member cut off from its peers does, is opened again on another member
/// although no other call moved the transport away from it (#409). The
/// first version of this fix opened it again on the same member.
#[tokio::test]
async fn a_watch_on_a_member_that_accepts_watches_and_stays_silent_moves_to_another() {
    use super::fake::{Reply, fixture, serve};
    use std::sync::{Arc, Mutex};
    let created = r#"{"result":{"created":true}}"#.to_owned();
    let first_created = created.clone();
    let first = serve(move |_, _| Reply::ChunksThenHang(vec![first_created.clone()])).await;
    let message = json!({"result": {
        "header": {"revision": "9"},
        "events": [event(&Key::Entry(graph("g")), &codec::encode_entry(&entry("g")), 9, None)],
    }})
    .to_string();
    let starts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&starts);
    let second = serve(move |_, body| {
        let request: Json = serde_json::from_str(body).unwrap();
        recorded
            .lock()
            .unwrap()
            .push(request["create_request"]["start_revision"].clone());
        Reply::ChunksThenHang(vec![created.clone(), message.clone()])
    })
    .await;
    let mut config = EtcdConfig::new(
        vec![first, second],
        fixture("ca.pem"),
        fixture("client.pem"),
        fixture("client-key.pem"),
    );
    config.prefix = "/k/".into();
    config.request_timeout = Duration::from_millis(200);
    let cp = EtcdControlPlane::connect(config).unwrap();
    let mut watcher = cp
        .watch(WatchScope::Catalog, Revision::new(8))
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), watcher.next())
        .await
        .expect("the watch left the silent member")
        .unwrap();
    assert_eq!(event.revision, Revision::new(9));
    assert_eq!(*starts.lock().unwrap(), [json!("9")]);
}

/// A watch opened again after a silent stream starts after the last event
/// delivered; if that revision was compacted meanwhile, the watcher returns
/// `Compacted`, as for a watch opened at it (#409).
#[tokio::test]
async fn a_watch_reopened_below_the_compaction_returns_compacted() {
    use super::fake::{Reply, fixture, serve};
    let created = r#"{"result":{"created":true}}"#.to_owned();
    let first_created = created.clone();
    let first = serve(move |_, _| Reply::ChunksThenHang(vec![first_created.clone()])).await;
    let canceled = json!({"result": {"canceled": true, "compact_revision": "12"}}).to_string();
    let second =
        serve(move |_, _| Reply::ChunksThenHang(vec![created.clone(), canceled.clone()])).await;
    let mut config = EtcdConfig::new(
        vec![first, second],
        fixture("ca.pem"),
        fixture("client.pem"),
        fixture("client-key.pem"),
    );
    config.prefix = "/k/".into();
    config.request_timeout = Duration::from_millis(200);
    let cp = EtcdControlPlane::connect(config).unwrap();
    let mut watcher = cp
        .watch(WatchScope::Catalog, Revision::new(8))
        .await
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), watcher.next())
        .await
        .expect("the watch left the silent member")
        .unwrap_err();
    assert!(
        matches!(
            error,
            ControlPlaneError::Compacted { compact_revision } if compact_revision == Revision::new(12)
        ),
        "{error:?}"
    );
}

// ----- Reads that meet a member that cannot serve them ----------------------
//
// A read sent to a member that is silent, has no leader or is changing its
// leader is tried again on another member within the request timeout
// (#409). On knotrel 1.5.0 to 1.7.0 and on 1.8.0 before this change, the
// first three tests fail: the read waited for the whole timeout, or
// returned the member's refusal, and was never sent elsewhere. A write in
// the same cases is still sent once.

mod reads_move_to_another_member {
    use super::*;
    use crate::etcd::fake::{Reply, fixture, serve};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TIMEOUT: Duration = Duration::from_millis(1200);
    const CLUSTER: &str = r#"{"header":{"cluster_id":"14841639068965178418","revision":"3"}}"#;

    /// How the first member treats a request.
    #[derive(Clone, Copy)]
    enum Bad {
        /// Never answers.
        Silent,
        /// Answers that it has no leader (gRPC `UNAVAILABLE`).
        NoLeader,
        /// Answers that the leader changed while it served the request.
        LeaderChanged,
    }

    fn answer(bad: Bad) -> Reply {
        match bad {
            Bad::Silent => Reply::Hang,
            Bad::NoLeader => Reply::Json(
                503,
                r#"{"code":14,"message":"etcdserver: no leader"}"#.into(),
            ),
            Bad::LeaderChanged => Reply::Json(
                503,
                r#"{"code":14,"message":"etcdserver: leader changed"}"#.into(),
            ),
        }
    }

    /// Answers a read: the cluster header, and one empty range for each
    /// range of a transaction.
    fn read_answer(body: &str) -> Reply {
        let request: Json = serde_json::from_str(body).unwrap_or(Json::Null);
        let reads = request["success"].as_array().map_or(0, Vec::len);
        let responses = vec![json!({"response_range": {}}); reads];
        Reply::Json(
            200,
            json!({
                "header": {"cluster_id": "14841639068965178418", "revision": "3"},
                "responses": responses,
            })
            .to_string(),
        )
    }

    fn is_write(body: &str) -> bool {
        body.contains("\"compare\"")
    }

    /// Three members: the first treats every request as `bad` says, the
    /// two others answer reads, and refuse writes as a conflict. Returns
    /// the plane and the count of requests each member received, reads and
    /// writes apart.
    async fn cluster(bad: Bad) -> (EtcdControlPlane, Arc<[AtomicUsize; 6]>) {
        let seen: Arc<[AtomicUsize; 6]> = Arc::new(Default::default());
        let mut endpoints = Vec::new();
        for member in 0..3 {
            let seen = Arc::clone(&seen);
            endpoints.push(
                serve(move |_, body| {
                    let slot = member * 2 + usize::from(is_write(body));
                    seen[slot].fetch_add(1, Ordering::SeqCst);
                    if member == 0 {
                        answer(bad)
                    } else if is_write(body) {
                        Reply::Json(
                            200,
                            r#"{"header":{"revision":"4"},"succeeded":true}"#.into(),
                        )
                    } else {
                        read_answer(body)
                    }
                })
                .await,
            );
        }
        let mut config = EtcdConfig::new(
            endpoints,
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        );
        config.request_timeout = TIMEOUT;
        (EtcdControlPlane::connect(config).unwrap(), seen)
    }

    fn count(seen: &[AtomicUsize; 6], member: usize, write: bool) -> usize {
        seen[member * 2 + usize::from(write)].load(Ordering::SeqCst)
    }

    async fn a_read_is_answered_by_another_member(bad: Bad) {
        let (cp, seen) = cluster(bad).await;
        let started = tokio::time::Instant::now();
        let id = cp.cluster_id().await.unwrap();
        assert_eq!(id.to_string(), "cdf818194e3a8c32");
        assert!(started.elapsed() < TIMEOUT, "{:?}", started.elapsed());
        assert_eq!(count(&seen, 0, false), 1);
        assert_eq!(count(&seen, 1, false) + count(&seen, 2, false), 1);
    }

    #[tokio::test]
    async fn a_read_on_a_silent_member_is_answered_by_another() {
        a_read_is_answered_by_another_member(Bad::Silent).await;
    }

    #[tokio::test]
    async fn a_read_on_a_reachable_member_without_a_leader_is_answered_by_another() {
        a_read_is_answered_by_another_member(Bad::NoLeader).await;
    }

    #[tokio::test]
    async fn a_read_during_a_leader_change_is_answered_by_another_member() {
        a_read_is_answered_by_another_member(Bad::LeaderChanged).await;
    }

    /// A snapshot (a transaction made only of ranges) moves too: the read
    /// before a write. The write itself is sent once, to the member that
    /// then answers, and only there.
    #[tokio::test]
    async fn the_read_before_a_write_moves_and_the_write_is_sent_once() {
        for bad in [Bad::Silent, Bad::NoLeader, Bad::LeaderChanged] {
            let (cp, seen) = cluster(bad).await;
            cp.register_node(registration("n1")).await.unwrap();
            assert_eq!(count(&seen, 0, true), 0);
            assert_eq!(count(&seen, 1, true) + count(&seen, 2, true), 1);
        }
    }

    /// A write that meets the bad member is sent once, and reported as it
    /// was before: with an unknown outcome, since after no answer or a
    /// gRPC `UNAVAILABLE` answer etcd may have applied it.
    #[tokio::test]
    async fn a_write_that_meets_a_member_that_cannot_serve_is_sent_once() {
        for bad in [Bad::Silent, Bad::NoLeader, Bad::LeaderChanged] {
            let seen = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&seen);
            let first = serve(move |_, body| {
                if is_write(body) {
                    counted.fetch_add(1, Ordering::SeqCst);
                    answer(bad)
                } else {
                    read_answer(body)
                }
            })
            .await;
            let others = Arc::new(AtomicUsize::new(0));
            let mut endpoints = vec![first];
            for _ in 0..2 {
                let others = Arc::clone(&others);
                endpoints.push(
                    serve(move |_, body| {
                        if is_write(body) {
                            others.fetch_add(1, Ordering::SeqCst);
                        }
                        read_answer(body)
                    })
                    .await,
                );
            }
            let mut config = EtcdConfig::new(
                endpoints,
                fixture("ca.pem"),
                fixture("client.pem"),
                fixture("client-key.pem"),
            );
            config.request_timeout = TIMEOUT;
            let cp = EtcdControlPlane::connect(config).unwrap();
            let error = cp.register_node(registration("n1")).await.unwrap_err();
            assert!(error.may_have_applied(), "{error}");
            assert_eq!(seen.load(Ordering::SeqCst), 1);
            assert_eq!(others.load(Ordering::SeqCst), 0);
        }
    }

    /// A cluster without quorum, whose members all hold reads, fails a read
    /// at the request timeout, as before; members that all refuse at once
    /// fail it at once, after one attempt on each.
    #[tokio::test]
    async fn a_cluster_without_quorum_fails_a_read_when_it_did_before() {
        for bad in [Bad::Silent, Bad::NoLeader] {
            let seen = Arc::new(AtomicUsize::new(0));
            let mut endpoints = Vec::new();
            for _ in 0..3 {
                let seen = Arc::clone(&seen);
                endpoints.push(
                    serve(move |_, _| {
                        seen.fetch_add(1, Ordering::SeqCst);
                        answer(bad)
                    })
                    .await,
                );
            }
            let mut config = EtcdConfig::new(
                endpoints,
                fixture("ca.pem"),
                fixture("client.pem"),
                fixture("client-key.pem"),
            );
            config.request_timeout = TIMEOUT;
            let cp = EtcdControlPlane::connect(config).unwrap();
            let started = tokio::time::Instant::now();
            let error = cp.cluster_id().await.unwrap_err();
            let elapsed = started.elapsed();
            assert!(
                matches!(error, ControlPlaneError::Unavailable(_)),
                "{error}"
            );
            match bad {
                // One attempt ran out of time, then the last one did.
                Bad::Silent => {
                    assert!(
                        elapsed >= TIMEOUT - Duration::from_millis(50),
                        "{elapsed:?}"
                    );
                    assert!(
                        elapsed < TIMEOUT + Duration::from_millis(400),
                        "{elapsed:?}"
                    );
                    assert_eq!(seen.load(Ordering::SeqCst), 2);
                }
                _ => {
                    assert!(elapsed < TIMEOUT / 2, "{elapsed:?}");
                    assert_eq!(seen.load(Ordering::SeqCst), 3);
                }
            }
        }
    }

    /// A healthy member slower than a third of the timeout still answers a
    /// read; a large answer is read once.
    #[tokio::test]
    async fn slow_and_large_reads_on_a_healthy_cluster_still_pass() {
        let seen = Arc::new(AtomicUsize::new(0));
        let mut endpoints = Vec::new();
        for _ in 0..3 {
            let seen = Arc::clone(&seen);
            endpoints.push(
                serve(move |_, _| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Reply::After(TIMEOUT / 2, CLUSTER.into())
                })
                .await,
            );
        }
        let mut config = EtcdConfig::new(
            endpoints,
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        );
        config.request_timeout = TIMEOUT;
        let cp = EtcdControlPlane::connect(config).unwrap();
        cp.cluster_id().await.unwrap();
        // Sent again once, after the first attempt ran out of time.
        assert_eq!(seen.load(Ordering::SeqCst), 2);

        // 1,001 keys of 1 KiB (a page of the layout-2 reader and one
        // more), answered at once: one attempt.
        let value = base64_encode(&[b'x'; 1024]);
        let kvs: Vec<Json> = (0..1001)
            .map(|i| json!({"key": b64(&format!("/k/n/{i}")), "value": value, "mod_revision": "3"}))
            .collect();
        let big =
            json!({"header": {"cluster_id": "14841639068965178418", "revision": "3"}, "kvs": kvs})
                .to_string();
        let sent = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&sent);
        let endpoint = serve(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Reply::Json(200, big.clone())
        })
        .await;
        let mut config = EtcdConfig::new(
            vec![endpoint.clone(), endpoint],
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        );
        // A slow machine needs more than `TIMEOUT` for 1 MiB in a debug build.
        config.request_timeout = Duration::from_secs(30);
        let cp = EtcdControlPlane::connect(config).unwrap();
        cp.cluster_id().await.unwrap();
        assert_eq!(sent.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn only_requests_that_change_nothing_are_reads() {
        let range = json!({"request_range": {"key": "a"}});
        let put = json!({"request_put": {"key": "a", "value": "b"}});
        assert!(is_read("/v3/kv/range", &json!({"key": "a"})));
        assert!(is_read(
            "/v3/kv/txn",
            &json!({"success": [range.clone(), range.clone()]})
        ));
        assert!(is_read(
            "/v3/kv/txn",
            &json!({"compare": [], "success": [range.clone()]})
        ));
        let compare =
            json!([{"key": "a", "target": "MOD", "result": "EQUAL", "mod_revision": "0"}]);
        assert!(!is_read(
            "/v3/kv/txn",
            &json!({"compare": compare, "success": [range.clone()]})
        ));
        assert!(!is_read(
            "/v3/kv/txn",
            &json!({"success": [range.clone(), put.clone()]})
        ));
        assert!(!is_read(
            "/v3/kv/txn",
            &json!({"success": [range.clone()], "failure": [put]})
        ));
        assert!(!is_read("/v3/kv/txn", &json!({"success": "x"})));
        // A lease's time to live is answered from the lease table of the
        // member that believes it leads: not a linearizable read.
        for path in [
            "/v3/lease/timetolive",
            "/v3/kv/put",
            "/v3/kv/deleterange",
            "/v3/lease/grant",
            "/v3/lease/keepalive",
            "/v3/auth/authenticate",
        ] {
            assert!(!is_read(path, &json!({})), "{path}");
        }
    }

    /// A lease's time to live is not a linearizable read: it is sent once,
    /// and a member that cannot answer it fails it, as before.
    #[tokio::test]
    async fn a_lease_time_to_live_is_sent_once() {
        for bad in [Bad::Silent, Bad::NoLeader, Bad::LeaderChanged] {
            let (cp, seen) = cluster(bad).await;
            assert!(cp.lease_alive(LeaseId::new(7)).await.is_err());
            assert_eq!(count(&seen, 0, false), 1);
            assert_eq!(count(&seen, 1, false) + count(&seen, 2, false), 0);
        }
    }

    /// A write offered as a read is refused before anything is sent.
    #[tokio::test]
    async fn a_write_offered_as_a_read_is_not_sent() {
        let sent = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&sent);
        let endpoint = serve(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Reply::Json(200, "{}".into())
        })
        .await;
        let cp = EtcdControlPlane::connect(EtcdConfig::new(
            vec![endpoint],
            fixture("ca.pem"),
            fixture("client.pem"),
            fixture("client-key.pem"),
        ))
        .unwrap();
        let put = json!({"success": [{"request_put": {"key": "a", "value": "b"}}]});
        let failure = cp.read_call("/v3/kv/txn", &put).await.unwrap_err();
        assert!(
            matches!(failure, super::super::transport::Failure::NotSent(_)),
            "{failure:?}"
        );
        assert_eq!(sent.load(Ordering::SeqCst), 0);
    }
}
