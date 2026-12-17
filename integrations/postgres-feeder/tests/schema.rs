//! Unsupported schemas and schema changes (design document, section 4.3).

mod common;

use common::{Env, knotrel_topology, preload, wait_for};
use knotrel_pg_feeder::position::Position;
use std::time::Duration;

/// C9: retyping a required column stops the feeder with exit code 3 and a
/// clear message; Knotrel keeps an exact prefix and nothing of the changing
/// transaction is confirmed; after the fix, drop-slots and a restart rebuild
/// and converge.
///
/// The transaction inserts two nodes before its first change to the retyped
/// table. Knotrel applies an ordered prefix, not whole transactions (sections
/// 1 and 6.3), so the feeder may send those inserts before PostgreSQL's new
/// description of `edges` reaches it. With the default batch size that
/// depends on timing; a batch size of 1 makes the feeder send the first
/// insert as soon as the second arrives, so the prefix always ends at the
/// first event of the transaction.
#[tokio::test(flavor = "multi_thread")]
async fn retyped_column_stops_then_recovers_by_rebuild() {
    let Some(mut env) = Env::new("retype").await else {
        return;
    };
    env.extra_env
        .push(("KNOTREL_FEEDER_MAX_BATCH".into(), "1".into()));
    preload(&env, 100, 150).await;
    env.start_feeder(None);
    env.converge().await;
    let applied = Position::parse(env.stats().await["source_position"].as_str().unwrap()).unwrap();

    env.sql("ALTER TABLE knotrel_graph.edges ALTER COLUMN enabled DROP DEFAULT; \
             ALTER TABLE knotrel_graph.edges ALTER COLUMN enabled TYPE integer USING enabled::integer; \
             INSERT INTO knotrel_graph.nodes VALUES (100000, true), (100001, true); INSERT INTO knotrel_graph.edges VALUES (100000, 100001, 1);")
        .await;
    let code = env.wait_feeder(Duration::from_secs(30)).await;
    let log = env.log();
    assert_eq!(code, Some(3), "{log}");
    assert!(
        log.contains("unsupported schema change on knotrel_graph.edges")
            && log.contains("\"enabled\"")
            && log.contains("OID 23"),
        "{log}"
    );

    // Knotrel holds exactly the first event of the changing transaction: the
    // first node, not the second (held back), and not the edge, which comes
    // after the unsupported description.
    let text = env.stats().await["source_position"]
        .as_str()
        .unwrap()
        .to_string();
    let reached = Position::parse(&text).unwrap();
    assert!(
        reached.lineage == applied.lineage
            && reached.lsn.as_u64() > applied.lsn.as_u64()
            && reached.index == 1
            && !reached.end,
        "expected the first event of the transaction after {applied}, found {text}"
    );
    let (nodes, edges) = knotrel_topology(&env.server.url()).await;
    assert_eq!(
        (
            nodes.get(&100000),
            nodes.get(&100001),
            edges.get(&(100000, 100001))
        ),
        (Some(&true), None, None),
        "Knotrel must hold exactly the prefix up to {text}"
    );
    // Rule R1: the slot confirms nothing of the transaction (commit LSN in
    // the position), so PostgreSQL keeps all of it.
    let confirmed_before_commit: bool = env
        .admin
        .query_one(
            "SELECT confirmed_flush_lsn <= $1::text::pg_lsn FROM pg_replication_slots \
             WHERE left(slot_name::text, length($2)) = $2",
            &[&reached.lsn.to_string(), &format!("{}_", env.prefix)],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        confirmed_before_commit,
        "slot confirmed past {}: {:?}",
        reached.lsn,
        env.slots().await
    );

    // Revert the schema. The change was not confirmed: a restarted feeder
    // passes the startup checks, resumes after Knotrel's position, receives
    // the change again (described with the catalog of the time it was
    // written) and stops the same way, without moving Knotrel.
    env.sql(
        "ALTER TABLE knotrel_graph.edges ALTER COLUMN enabled TYPE boolean USING enabled <> 0; \
             ALTER TABLE knotrel_graph.edges ALTER COLUMN enabled SET DEFAULT true;",
    )
    .await;
    wait_for("slot inactive", Duration::from_secs(10), || async {
        env.slots().await.iter().all(|(_, active, _, _)| !active)
    })
    .await;
    env.start_feeder(None);
    assert_eq!(env.wait_feeder(Duration::from_secs(30)).await, Some(3));
    assert_eq!(
        env.log().matches("type OID 23").count(),
        2,
        "the change must be resent"
    );
    assert_eq!(
        env.stats().await["source_position"].as_str(),
        Some(text.as_str()),
        "nothing more applied on the second stop"
    );

    // Recovery: drop the feeder's slot and restart: gap, then rebuild.
    wait_for("slot inactive", Duration::from_secs(10), || async {
        env.slots().await.iter().all(|(_, active, _, _)| !active)
    })
    .await;
    let (code, out) = env.feeder_command_output(&["drop-slots"], &[]).await;
    assert_eq!(code, 0, "{out}");
    env.start_feeder(None);
    env.converge().await;
    assert!(env.log().contains("declared a source gap"));
    env.cleanup().await;
}

/// C9: a dropped required column stops the feeder with exit code 3.
#[tokio::test(flavor = "multi_thread")]
async fn dropped_column_stops_with_clear_error() {
    let Some(mut env) = Env::new("dropcol").await else {
        return;
    };
    preload(&env, 50, 60).await;
    env.start_feeder(None);
    env.converge().await;
    let applied = env.stats().await["source_position"].clone();
    // The description of the changed table precedes the transaction's only
    // change, so nothing of it reaches Knotrel.
    env.sql(
        "ALTER TABLE knotrel_graph.nodes DROP COLUMN active; \
             INSERT INTO knotrel_graph.nodes VALUES (5000);",
    )
    .await;
    let code = env.wait_feeder(Duration::from_secs(30)).await;
    let log = env.log();
    assert_eq!(code, Some(3), "{log}");
    assert!(
        log.contains("unsupported schema change on knotrel_graph.nodes: required column \"active\" is missing"),
        "{log}"
    );
    assert_eq!(
        env.stats().await["source_position"],
        applied,
        "nothing applied after the change"
    );
    env.cleanup().await;
}

/// Startup validation names the problem and exits with code 3.
#[tokio::test(flavor = "multi_thread")]
async fn startup_rejects_unsupported_schema() {
    let Some(env) = Env::new("startup").await else {
        return;
    };
    let (code, out) = env.feeder_command_output(&["check"], &[]).await;
    assert_eq!(code, 0, "{out}");

    env.sql("ALTER TABLE knotrel_graph.edges DROP CONSTRAINT edges_check")
        .await;
    let (code, out) = env.feeder_command_output(&["check"], &[]).await;
    assert_eq!(code, 3, "{out}");
    assert!(out.contains("missing CHECK (source < target)"), "{out}");
    env.sql("ALTER TABLE knotrel_graph.edges ADD CHECK (source < target)")
        .await;

    env.sql("ALTER PUBLICATION knotrel_graph SET (publish = 'insert, update, delete')")
        .await;
    let (code, out) = env.feeder_command_output(&["check"], &[]).await;
    assert_eq!(code, 3, "{out}");
    assert!(
        out.contains("must publish insert, update, delete and truncate"),
        "{out}"
    );
    env.sql("ALTER PUBLICATION knotrel_graph SET (publish = 'insert, update, delete, truncate')")
        .await;

    env.sql("ALTER TABLE knotrel_graph.nodes REPLICA IDENTITY NOTHING")
        .await;
    let (code, out) = env.feeder_command_output(&["check"], &[]).await;
    assert_eq!(code, 3, "{out}");
    assert!(
        out.contains("replica identity must be DEFAULT or FULL"),
        "{out}"
    );
    env.cleanup().await;
}
