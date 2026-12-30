//! Tests of the source's answers to the steps a destination sends it on
//! layout 2 ([`super`]).

use hyper::StatusCode;

use super::*;

fn node(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).unwrap()
}

/// The body of the source's refusal for `conflict`, as the listener writes
/// it.
fn refusal(conflict: &Conflict) -> Vec<u8> {
    let (name, detail) = conflict_name(conflict);
    let mut error =
        serde_json::json!({"code": CONFLICT_CODE, "message": "refused", "conflict": name});
    if let Some(detail) = detail {
        error["detail"] = detail.into();
    }
    serde_json::to_vec(&serde_json::json!({ "error": error })).unwrap()
}

#[test]
fn every_conflict_a_move_reacts_to_crosses_the_wire_unchanged() {
    for conflict in [
        Conflict::GraphNotFound,
        Conflict::NotOwner { owner: node("n1") },
        Conflict::EpochMismatch {
            current: Epoch::new(7),
        },
        Conflict::ClaimNotHeld,
        Conflict::MigrationInCutover,
        Conflict::MigrationOpen,
        Conflict::MigrationNotFound,
        Conflict::MigrationCommitted,
        Conflict::MigrationAborted,
        Conflict::MoveRequested {
            destination: node("n3"),
        },
        Conflict::MoveRequestNotFound,
        Conflict::NodeDraining,
        Conflict::GraphReplicated,
        Conflict::EpochExhausted,
        Conflict::RevisionMismatch { current: None },
        Conflict::TransferRefused,
    ] {
        let decoded = answer(StatusCode::CONFLICT, &refusal(&conflict));
        assert_eq!(decoded, Err(ControlPlaneError::Conflict(conflict)));
    }
}

#[test]
fn a_conflict_to_read_again_or_unknown_is_still_a_conflict() {
    // The record's state or revision changed: read again.
    let changed = Conflict::RevisionMismatch {
        current: Some(Revision::new(9)),
    };
    assert_eq!(
        answer(StatusCode::CONFLICT, &refusal(&changed)),
        Err(ControlPlaneError::Conflict(Conflict::RevisionMismatch {
            current: None
        }))
    );
    // A conflict this node does not know changed nothing either.
    let body = br#"{"error":{"code":"migration_conflict","conflict":"something_new"}}"#;
    assert_eq!(
        answer(StatusCode::CONFLICT, body),
        Err(ControlPlaneError::Conflict(Conflict::TransferRefused))
    );
    let body =
        br#"{"error":{"code":"migration_conflict","conflict":"not_owner","detail":"not a node!"}}"#;
    assert_eq!(
        answer(StatusCode::CONFLICT, body),
        Err(ControlPlaneError::Conflict(Conflict::TransferRefused))
    );
}

#[test]
fn answers_decode_to_the_revision_or_the_error() {
    assert_eq!(
        answer(StatusCode::OK, br#"{"revision":"42"}"#),
        Ok(Some(Revision::new(42)))
    );
    assert_eq!(answer(StatusCode::OK, b"{}"), Ok(None));
    let refused = br#"{"error":{"code":"transfer_refused","message":"no"}}"#;
    assert_eq!(
        answer(StatusCode::FORBIDDEN, refused),
        Err(ControlPlaneError::Conflict(Conflict::TransferRefused))
    );
    let unknown = br#"{"error":{"code":"migration_outcome_unknown","message":"timeout"}}"#;
    assert_eq!(
        answer(StatusCode::SERVICE_UNAVAILABLE, unknown),
        Err(ControlPlaneError::OutcomeUnknown("timeout".to_owned()))
    );
    // The source's control plane cannot be reached, or an older source
    // does not know the route: nothing was written.
    for (status, body) in [
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &br#"{"error":{"code":"transfer_unavailable"}}"#[..],
        ),
        (StatusCode::NOT_FOUND, b""),
    ] {
        assert!(matches!(
            answer(status, body),
            Err(ControlPlaneError::Unavailable(_))
        ));
    }
}

#[test]
fn the_debug_form_never_shows_the_token() {
    let plane: Arc<dyn ControlPlane> =
        Arc::new(knotrel_cluster::MemoryControlPlane::new().connect());
    let via = ViaSource::new(
        plane,
        &InternalClient::plain(),
        Some((node("n1"), "http://127.0.0.1:1".to_owned())),
        node("n2"),
        Epoch::new(1),
        Some("00ff00ff".repeat(8)),
        Box::new(|_| Ok(())),
    );
    let shown = format!("{via:?}");
    assert!(
        shown.contains("n1") && !shown.contains("00ff00ff"),
        "{shown}"
    );
}

#[tokio::test]
async fn begin_records_the_token_first_and_an_unreachable_source_leaves_the_outcome_unknown() {
    let scripted = crate::scripted_plane::ScriptedPlane::new(
        knotrel_cluster::MemoryControlPlane::new().connect(),
    );
    scripted.answer_move_request(pending("n1", "n2"));
    let plane: Arc<dyn ControlPlane> = Arc::new(scripted);
    let recorded = Arc::new(Mutex::new(None::<String>));
    let record = Arc::clone(&recorded);
    // Nothing listens on port 1.
    let via = ViaSource::new(
        Arc::clone(&plane),
        &InternalClient::plain(),
        Some((node("n1"), "http://127.0.0.1:1".to_owned())),
        node("n2"),
        Epoch::new(1),
        None,
        Box::new(move |token| {
            *record.lock() = Some(token.to_owned());
            Ok(())
        }),
    );
    let token = knotrel_cluster::TransferToken::generate().unwrap();
    let request = NewMigration {
        graph: GraphId::new("g").unwrap(),
        source: node("n1"),
        destination: node("n2"),
        token: token.clone(),
    };
    let begun = via.begin_migration(request.clone()).await;
    assert!(
        matches!(begun, Err(ControlPlaneError::OutcomeUnknown(_))),
        "{begun:?}"
    );
    assert_eq!(recorded.lock().clone(), Some(token.expose_hex()));
    // The later steps go to the same source with the same token.
    let aborted = via
        .abort_migration(request.graph.clone(), Revision::new(1))
        .await;
    assert!(
        matches!(aborted, Err(ControlPlaneError::OutcomeUnknown(_))),
        "{aborted:?}"
    );
    // Another destination, or a token that cannot be recorded, sends nothing.
    let other = NewMigration {
        destination: node("n3"),
        ..request.clone()
    };
    assert!(matches!(
        via.begin_migration(other).await,
        Err(ControlPlaneError::Invalid(_))
    ));
    let failing = ViaSource::new(
        Arc::clone(&plane),
        &InternalClient::plain(),
        Some((node("n1"), "http://127.0.0.1:1".to_owned())),
        node("n2"),
        Epoch::new(1),
        None,
        Box::new(|_| Err(std::io::Error::other("disk full"))),
    );
    assert!(matches!(
        failing.begin_migration(request).await,
        Err(ControlPlaneError::Unavailable(_))
    ));
    // Without a registered source, or without a token, nothing is sent.
    let unregistered = ViaSource::new(
        plane,
        &InternalClient::plain(),
        None,
        node("n2"),
        Epoch::new(1),
        Some(token.expose_hex()),
        Box::new(|_| Ok(())),
    );
    assert!(matches!(
        unregistered
            .clear_migration(GraphId::new("g").unwrap(), Revision::new(1))
            .await,
        Err(ControlPlaneError::Unavailable(_))
    ));
    assert!(matches!(
        failing
            .commit_migration(GraphId::new("g").unwrap(), Revision::new(1))
            .await,
        Err(ControlPlaneError::Unavailable(_))
    ));
}

/// A pending request of graph `g` from `source` to `destination`, at
/// revision 5.
fn pending(source: &str, destination: &str) -> Versioned<knotrel_cluster::MoveRequest> {
    Versioned {
        value: knotrel_cluster::MoveRequest {
            graph: GraphId::new("g").unwrap(),
            source: node(source),
            destination: node(destination),
            requested_at_ms: 0,
            state: knotrel_cluster::MoveRequestState::Pending,
        },
        revision: Revision::new(5),
    }
}

/// A begin answers the pending move request from the source to this node
/// (ADR 0052): without one, or with one to another node, nothing is sent.
#[tokio::test]
async fn a_begin_without_its_move_request_is_not_sent() {
    for request in [None, Some(pending("n1", "n3")), Some(pending("n4", "n2"))] {
        let scripted = crate::scripted_plane::ScriptedPlane::new(
            knotrel_cluster::MemoryControlPlane::new().connect(),
        );
        if let Some(request) = request {
            scripted.answer_move_request(request);
        }
        let via = ViaSource::new(
            Arc::new(scripted),
            &InternalClient::plain(),
            Some((node("n1"), "http://127.0.0.1:1".to_owned())),
            node("n2"),
            Epoch::new(1),
            None,
            Box::new(|_| Ok(())),
        );
        let begun = via
            .begin_migration(NewMigration {
                graph: GraphId::new("g").unwrap(),
                source: node("n1"),
                destination: node("n2"),
                token: knotrel_cluster::TransferToken::generate().unwrap(),
            })
            .await;
        assert_eq!(
            begun.map(|_| ()),
            Err(ControlPlaneError::Conflict(Conflict::MoveRequestNotFound))
        );
    }
}

/// A destination whose plane cannot sign the step (ADR 0052) sends
/// nothing: the step fails before any request leaves the node.
#[tokio::test]
async fn a_step_that_cannot_be_signed_is_not_sent() {
    let scripted = crate::scripted_plane::ScriptedPlane::new(
        knotrel_cluster::MemoryControlPlane::new().connect(),
    );
    scripted.answer_move_request(pending("n1", "n2"));
    scripted.fail(
        "sign_transfer_step",
        ControlPlaneError::Invalid("no key".to_owned()),
        2,
    );
    let plane: Arc<dyn ControlPlane> = Arc::new(scripted);
    // Nothing listens on port 1: a request sent would be an unknown outcome.
    let via = ViaSource::new(
        plane,
        &InternalClient::plain(),
        Some((node("n1"), "http://127.0.0.1:1".to_owned())),
        node("n2"),
        Epoch::new(1),
        None,
        Box::new(|_| Ok(())),
    );
    let request = NewMigration {
        graph: GraphId::new("g").unwrap(),
        source: node("n1"),
        destination: node("n2"),
        token: knotrel_cluster::TransferToken::generate().unwrap(),
    };
    let begun = via.begin_migration(request.clone()).await;
    assert!(
        matches!(begun, Err(ControlPlaneError::Invalid(_))),
        "{begun:?}"
    );
    let aborted = via.abort_migration(request.graph, Revision::new(1)).await;
    assert!(
        matches!(aborted, Err(ControlPlaneError::Invalid(_))),
        "{aborted:?}"
    );
}
