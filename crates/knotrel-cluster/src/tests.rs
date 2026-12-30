//! Validation, formatting and helpers of the identifier, error, model and
//! token types.

use std::time::Duration;

use crate::*;

fn invalid<T: std::fmt::Debug>(result: Result<T, ControlPlaneError>) -> String {
    let error = result.expect_err("expected Invalid");
    assert!(matches!(error, ControlPlaneError::Invalid(_)), "{error:?}");
    error.to_string()
}

#[test]
fn node_ids_are_bounded_ascii() {
    let id = ClusterNodeId::new("node-1.a_b").unwrap();
    assert_eq!(id.as_str(), "node-1.a_b");
    assert_eq!(id.to_string(), "node-1.a_b");
    assert_eq!(format!("{id:?}"), "ClusterNodeId(\"node-1.a_b\")");
    assert!(invalid(ClusterNodeId::new("")).contains("1 to 64"));
    assert!(
        invalid(ClusterNodeId::new("n".repeat(ClusterNodeId::MAX_LEN + 1))).contains("1 to 64")
    );
    assert!(ClusterNodeId::new("n".repeat(ClusterNodeId::MAX_LEN)).is_ok());
    assert!(invalid(ClusterNodeId::new("node/1")).contains("only ASCII"));
    assert!(invalid(ClusterNodeId::new("nöde")).contains("only ASCII"));
}

#[test]
fn graph_ids_refuse_control_characters_and_the_default_graph() {
    let id = GraphId::new("orders 2026").unwrap();
    assert_eq!(id.as_str(), "orders 2026");
    assert_eq!(id.to_string(), "orders 2026");
    assert_eq!(format!("{id:?}"), "GraphId(\"orders 2026\")");
    assert!(invalid(GraphId::new("")).contains("1 to 256"));
    assert!(invalid(GraphId::new("g".repeat(GraphId::MAX_LEN + 1))).contains("1 to 256"));
    assert!(invalid(GraphId::new("a\nb")).contains("control"));
    assert!(invalid(GraphId::new("default")).contains("default graph"));
}

#[test]
fn tenants_are_named_or_the_local_default() {
    let local = TenantId::local_default();
    assert!(local.is_local_default());
    assert_eq!(local.name(), None);
    assert_eq!(format!("{local:?}"), "TenantId(<local default>)");
    let acme = TenantId::named("acme").unwrap();
    assert!(!acme.is_local_default());
    assert_eq!(acme.name(), Some("acme"));
    assert_eq!(format!("{acme:?}"), "TenantId(\"acme\")");
    assert_ne!(local, acme);
    assert!(invalid(TenantId::named("")).contains("1 to 256"));
    assert!(invalid(TenantId::named("t".repeat(TenantId::MAX_LEN + 1))).contains("1 to 256"));
    assert!(invalid(TenantId::named("a\tb")).contains("control"));
}

#[test]
fn counters_format_and_epochs_saturate() {
    assert_eq!(Epoch::ZERO.get(), 0);
    assert_eq!(Epoch::new(41).next(), Some(Epoch::new(42)));
    assert_eq!(Epoch::new(u64::MAX).next(), None);
    assert_eq!(Epoch::new(7).to_string(), "7");
    assert_eq!(Revision::new(9).to_string(), "9");
    assert_eq!(Revision::ZERO.get(), 0);
    assert_eq!(LeaseId::new(255).to_string(), "ff");
    assert_eq!(LeaseId::new(255).get(), 255);
}

#[test]
fn lease_ttls_are_bounded() {
    let ttl = LeaseTtl::from_secs(10).unwrap();
    assert_eq!(ttl.as_secs(), 10);
    assert_eq!(ttl.as_duration(), Duration::from_secs(10));
    assert!(LeaseTtl::from_secs(LeaseTtl::MAX_SECS).is_ok());
    assert!(invalid(LeaseTtl::from_secs(0)).contains("1 to 86400"));
    assert!(invalid(LeaseTtl::from_secs(LeaseTtl::MAX_SECS + 1)).contains("1 to 86400"));
}

#[test]
fn creation_keys_and_digests_are_bounded() {
    let key = CreationKey::new("k-1").unwrap();
    assert_eq!(key.as_str(), "k-1");
    assert_eq!(format!("{key:?}"), "CreationKey(\"k-1\")");
    assert!(CreationKey::new("k".repeat(MAX_CREATION_KEY_BYTES)).is_ok());
    assert!(invalid(CreationKey::new("")).contains("1 to 256"));
    assert!(invalid(CreationKey::new("k".repeat(MAX_CREATION_KEY_BYTES + 1))).contains("1 to 256"));
    let digest = RequestDigest::new(vec![1, 2, 3]).unwrap();
    assert_eq!(digest.as_bytes(), &[1, 2, 3]);
    assert!(RequestDigest::new(vec![0; RequestDigest::MAX_LEN]).is_ok());
    assert!(invalid(RequestDigest::new(Vec::new())).contains("1 to 64"));
    assert!(invalid(RequestDigest::new(vec![0; RequestDigest::MAX_LEN + 1])).contains("1 to 64"));
}

#[test]
fn errors_say_whether_they_may_have_applied() {
    let conflict = ControlPlaneError::from(Conflict::GraphExists);
    assert_eq!(conflict.conflict(), Some(&Conflict::GraphExists));
    assert!(!conflict.may_have_applied());
    let unknown = ControlPlaneError::OutcomeUnknown("timeout".into());
    assert!(unknown.may_have_applied());
    assert_eq!(unknown.conflict(), None);

    let cases = [
        (
            conflict,
            "control-plane precondition failed: graph already in the catalog",
        ),
        (
            ControlPlaneError::Unavailable("down".into()),
            "control plane unavailable: down",
        ),
        (unknown, "control-plane outcome unknown: timeout"),
        (
            ControlPlaneError::Compacted {
                compact_revision: Revision::new(5),
            },
            "revision compacted (through 5)",
        ),
        (
            ControlPlaneError::Invalid("bad".into()),
            "invalid control-plane request: bad",
        ),
        (
            ControlPlaneError::Corrupt {
                key: "/k".into(),
                detail: "not JSON".into(),
            },
            "invalid control-plane value at /k: not JSON",
        ),
    ];
    for (error, text) in cases {
        assert_eq!(error.to_string(), text);
        let _: &dyn std::error::Error = &error;
    }
}

#[test]
fn every_conflict_has_a_message() {
    let node = ClusterNodeId::new("n1").unwrap();
    let graph = GraphId::new("g").unwrap();
    let cases = [
        (Conflict::GraphNotFound, "graph not in the catalog"),
        (Conflict::GraphExists, "graph already in the catalog"),
        (
            Conflict::GraphState {
                state: GraphState::Deleting,
            },
            "graph is Deleting",
        ),
        (
            Conflict::NotOwner {
                owner: node.clone(),
            },
            "the catalog names owner n1",
        ),
        (
            Conflict::EpochMismatch {
                current: Epoch::new(3),
            },
            "catalog epoch is 3",
        ),
        (Conflict::EpochExhausted, "epoch counter exhausted"),
        (
            Conflict::ClaimHeld {
                owner: node,
                epoch: Epoch::new(2),
            },
            "claim held by n1 at epoch 2",
        ),
        (Conflict::ClaimNotHeld, "claim not held by the caller"),
        (Conflict::MigrationInCutover, "migration in cutover"),
        (Conflict::MigrationOpen, "migration open"),
        (Conflict::MigrationNotFound, "no migration record"),
        (
            Conflict::ReplicationUnsupported,
            "replication needs control-plane layout 2",
        ),
        (Conflict::GraphReplicated, "graph is replicated"),
        (Conflict::NotAReplica, "node is not a replica of the graph"),
        (Conflict::NotInSync, "node may miss acknowledged writes"),
        (
            Conflict::MigrationState {
                state: MigrationState::Copying,
            },
            "migration is copying",
        ),
        (Conflict::MigrationCommitted, "migration committed"),
        (Conflict::MigrationAborted, "migration aborted"),
        (
            Conflict::RevisionMismatch {
                current: Some(Revision::new(4)),
            },
            "value changed (now at revision 4)",
        ),
        (
            Conflict::RevisionMismatch { current: None },
            "value no longer exists",
        ),
        (
            Conflict::LeaseNotFound {
                lease: LeaseId::new(16),
            },
            "lease 10 not found",
        ),
        (
            Conflict::NodeRegistered {
                lease: LeaseId::new(17),
            },
            "node registered under lease 11",
        ),
        (
            Conflict::NodeNotRegistered,
            "node not registered under this lease",
        ),
        (
            Conflict::CreationKeyReused { graph },
            "creation key reused (first created g)",
        ),
        (Conflict::CreationWindowFull, "creation window full"),
        (
            Conflict::TenantQuotaExceeded { limit: 3 },
            "tenant graph quota of 3 reached",
        ),
        (
            Conflict::CapacityExceeded { reservations: 2 },
            "no room on the owner (2 reservations held)",
        ),
        (Conflict::TransferRefused, "transfer refused"),
        (
            Conflict::MoveRequested {
                destination: ClusterNodeId::new("n2").unwrap(),
            },
            "a move to n2 is requested",
        ),
        (Conflict::MoveRequestNotFound, "no move request"),
        (Conflict::NodeDraining, "node is being drained"),
    ];
    for (conflict, text) in cases {
        assert_eq!(conflict.to_string(), text);
    }
}

#[test]
fn migration_states_name_themselves() {
    let position = CutoverPosition(1);
    let states = [
        (MigrationState::Copying, "copying", false),
        (MigrationState::Cutover { position }, "cutover", false),
        (MigrationState::Committed { position }, "committed", true),
        (MigrationState::Aborted, "aborted", true),
    ];
    for (state, name, terminal) in states {
        assert_eq!(state.name(), name);
        assert_eq!(state.is_terminal(), terminal);
    }
}

#[test]
fn registrations_bound_their_fields() {
    let mut registration = NodeRegistration {
        node: ClusterNodeId::new("n1").unwrap(),
        lease: LeaseId::new(1),
        client_url: "https://n1:8080".into(),
        internal_url: "http://n1:9090".into(),
        advertised: String::new(),
    };
    assert!(registration.validate().is_ok());
    registration.advertised = "x".repeat(MAX_ADVERTISED_BYTES + 1);
    assert!(invalid(registration.validate()).contains("advertised"));
    registration.advertised.clear();
    registration.internal_url = "x".repeat(MAX_URL_BYTES + 1);
    assert!(invalid(registration.validate()).contains("bytes"));
    registration.internal_url = String::new();
    assert!(invalid(registration.validate()).contains("bytes"));
}

#[test]
fn scopes_select_their_changes() {
    let graph = GraphId::new("g").unwrap();
    let other = GraphId::new("h").unwrap();
    let node = ClusterNodeId::new("n1").unwrap();
    let claim = Versioned {
        value: Claim {
            graph: graph.clone(),
            owner: node.clone(),
            epoch: Epoch::new(1),
            lease: LeaseId::new(1),
        },
        revision: Revision::new(2),
    };
    let changes = [
        Change::GraphRemoved(graph.clone()),
        Change::Claim(claim),
        Change::MigrationRemoved(graph.clone()),
        Change::NodeRemoved(node),
    ];
    let expect = |scope: WatchScope, selected: [bool; 4]| {
        for (change, selected) in changes.iter().zip(selected) {
            assert_eq!(scope.matches(change), selected, "{scope:?} {change:?}");
        }
    };
    expect(WatchScope::All, [true; 4]);
    expect(WatchScope::Catalog, [true, false, false, false]);
    expect(WatchScope::Claims, [false, true, false, false]);
    expect(WatchScope::Migrations, [false, false, true, false]);
    expect(WatchScope::Nodes, [false, false, false, true]);
    expect(WatchScope::Graph(graph), [true, true, true, false]);
    expect(WatchScope::Graph(other), [false; 4]);
    let record = Change::Migration(Versioned {
        value: MigrationRecord {
            graph: GraphId::new("g").unwrap(),
            source: ClusterNodeId::new("n1").unwrap(),
            destination: ClusterNodeId::new("n2").unwrap(),
            epoch: Epoch::new(1),
            state: MigrationState::Copying,
        },
        revision: Revision::new(3),
    });
    assert_eq!(record.graph().map(GraphId::as_str), Some("g"));
    assert!(WatchScope::Migrations.matches(&record));
}

#[test]
fn tokens_round_trip_through_hex_and_stay_redacted() {
    let token = TransferToken::generate().unwrap();
    let text = token.expose_hex();
    assert_eq!(text.len(), 64);
    assert_eq!(TransferToken::from_hex(&text).unwrap(), token);
    assert!(token.matches(&text));
    assert!(!token.matches(&text[1..]));
    let mut changed = text.clone().into_bytes();
    changed[63] = if changed[63] == b'0' { b'1' } else { b'0' };
    assert!(!token.matches(std::str::from_utf8(&changed).unwrap()));
    assert_eq!(format!("{token:?}"), "TransferToken(<redacted>)");
    assert!(!format!("{token:?}").contains(&text));

    assert_eq!(
        TransferToken::from_hex(&"0123456789abcdef".repeat(4))
            .unwrap()
            .expose_hex(),
        "0123456789abcdef".repeat(4)
    );
    assert!(invalid(TransferToken::from_hex("abc")).contains("64 hex"));
    assert!(invalid(TransferToken::from_hex(&"A".repeat(64))).contains("lowercase"));
    assert!(invalid(TransferToken::from_hex(&"g".repeat(64))).contains("lowercase"));
}
