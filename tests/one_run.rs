//! One run, several operations, through `Bergman::run` and a REST catalog that
//! accepts commits.
//!
//! The other suites call an operation with a table they have just loaded. What
//! they cannot see is which table the *engine* hands it: compaction moves the
//! table, and the operations after it have to act on the table as it then is.
#![cfg(feature = "metrics")]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Bytes;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use bergman::commit::TableCommitter;
use bergman::ops::TableLoader;
use bergman::plan::{OperationKind, OperationResult, RunReport};
use bergman::{Bergman, Config};
use common::TestTable;
use iceberg::{TableRequirement, TableUpdate};

/// What the catalog answers a table load with, by the number of loads so far.
type Loads = fn(usize) -> StatusCode;

/// The names the catalog lists the table under, by the number of listings so
/// far. Two names are two tables over one location.
type Names = fn(usize) -> &'static [&'static str];

const ONE_NAME: Names = |_| &["events"];

/// The fixture's table behind the REST protocol, commits included.
async fn serve(fixture: &TestTable, loads: Loads, names: Names) -> String {
    let committer = Arc::clone(&fixture.committer);
    let loader = Arc::new(fixture.loader());
    let ident = fixture.ident.clone();
    let loaded = Arc::new(AtomicUsize::new(0));
    let listed = Arc::new(AtomicUsize::new(0));

    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let (committer, loader) = (Arc::clone(&committer), Arc::clone(&loader));
            let (ident, loaded) = (ident.clone(), Arc::clone(&loaded));
            let listed = Arc::clone(&listed);
            async move {
                let path = uri.path();
                if path.ends_with("/v1/config") {
                    return Json(serde_json::json!({"defaults": {}, "overrides": {}}))
                        .into_response();
                }
                if path.ends_with("/namespaces") {
                    let nested = uri.query().is_some_and(|q| q.contains("parent"));
                    let found = if nested { vec![] } else { vec![["db"]] };
                    return Json(serde_json::json!({ "namespaces": found })).into_response();
                }
                if path.ends_with("/tables") {
                    let found: Vec<_> = names(listed.fetch_add(1, Ordering::SeqCst))
                        .iter()
                        .map(|name| serde_json::json!({"namespace": ["db"], "name": name}))
                        .collect();
                    return Json(serde_json::json!({ "identifiers": found })).into_response();
                }
                if method == Method::POST {
                    // What joins a catalog's audit line to the run that caused it.
                    if !headers.contains_key("x-request-id") {
                        return refusal(StatusCode::BAD_REQUEST, "no request id");
                    }
                    let mut commit: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let requirements: Vec<TableRequirement> =
                        serde_json::from_value(commit["requirements"].take()).unwrap();
                    let updates: Vec<TableUpdate> =
                        serde_json::from_value(commit["updates"].take()).unwrap();
                    if let Err(e) = committer
                        .commit(&ident, requirements, updates, common::fixture_ctx())
                        .await
                    {
                        return refusal(StatusCode::CONFLICT, &e.to_string());
                    }
                } else {
                    let status = loads(loaded.fetch_add(1, Ordering::SeqCst));
                    if status != StatusCode::OK {
                        return refusal(status, "injected");
                    }
                }
                let table = loader.reload(&ident).await.unwrap();
                Json(serde_json::json!({
                    "metadata-location": table.metadata_location(),
                    "metadata": table.metadata(),
                    "config": {},
                }))
                .into_response()
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    uri
}

fn refusal(status: StatusCode, message: &str) -> Response {
    let body = serde_json::json!({"error": {
        "message": message, "type": "Refused", "code": status.as_u16(),
    }});
    (status, Json(body)).into_response()
}

/// An engine over a catalog serving the fixture.
async fn engine(uri: String) -> Bergman {
    let config = Config::from_toml(&format!(
        r#"
        [[catalogs]]
        name = "prod"
        kind = "rest"
        uri = "{}"

        [[rules]]
        match = "prod.**"

        [rules.compaction]
        enabled = true
        [rules.compaction.trigger]
        min_input_files = 2
        min_file_age = "0s"

        [rules.manifests]
        rewrite = true
        min_count_to_merge = 2

        [rules.snapshots]
        max_age = "1d"
        min_to_keep = 1
        delete_files = true

        [rules.orphans]
        enabled = true
        mode = "delete"
        "#,
        uri
    ))
    .unwrap();
    Bergman::builder(config).build().await.unwrap()
}

/// Plan and run `only` against the fixture, in one run.
async fn run(fixture: &TestTable, only: &[OperationKind], loads: Loads) -> RunReport {
    let bergman = engine(serve(fixture, loads, ONE_NAME).await).await;
    let mut plan = bergman.plan().await;
    plan.retain_operations(only);
    let planned: Vec<_> = plan.tables[0].operations.iter().map(|o| o.kind).collect();
    assert_eq!(
        planned, only,
        "the fixture must plan what the test is about"
    );
    bergman.run(&plan).await
}

fn results(report: &RunReport) -> Vec<&OperationResult> {
    let operations = &report.tables[0].operations;
    operations.iter().map(|o| &o.result).collect()
}

/// Appends of one row each, the first `aged` of them ten days ago.
async fn seeded(appends: usize, aged: usize) -> TestTable {
    let fixture = TestTable::new().unwrap();
    for i in 0..appends {
        let file = fixture.write_data_file(&[(i as i32, "x")]).await.unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
    fixture
        .committer
        .age_snapshots(aged, chrono::Duration::days(10));
    fixture
}

fn on_disk(path: &str) -> bool {
    std::path::Path::new(path.trim_start_matches("file://")).exists()
}

const ALWAYS: Loads = |_| StatusCode::OK;

#[tokio::test]
async fn expiration_counts_and_cleans_up_from_the_table_compaction_left() {
    // One snapshot is added and one expires, so a count taken before the
    // compaction and one taken after the expiration agree.
    let fixture = seeded(4, 1).await;
    let table = fixture.table();
    let oldest = table
        .metadata()
        .snapshots()
        .min_by_key(|s| s.timestamp_ms());
    let expired = oldest.unwrap().manifest_list().to_string();
    assert!(on_disk(&expired));

    let only = [OperationKind::Compact, OperationKind::ExpireSnapshots];
    let report = run(&fixture, &only, ALWAYS).await;
    let changes = report.changes();
    assert_eq!(changes.snapshots_expired, Some(1), "{report:?}");
    assert_eq!(changes.files_deleted, Some(1), "{report:?}");
    assert!(
        !on_disk(&expired),
        "the expired manifest list is left behind"
    );
    assert_eq!(common::read_all(&fixture.table()).await.unwrap().len(), 4);
}

#[tokio::test]
async fn orphan_removal_reads_the_table_expiration_left() {
    let fixture = seeded(4, 3).await;
    let only = [OperationKind::ExpireSnapshots, OperationKind::RemoveOrphans];
    let report = run(&fixture, &only, ALWAYS).await;
    assert!(
        matches!(
            results(&report)[..],
            [
                OperationResult::Succeeded { .. },
                OperationResult::NoOp { .. }
            ]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn manifests_are_repacked_once_and_not_first_against_the_old_table() {
    let fixture = seeded(4, 0).await;
    let before = (
        fixture.committer.attempt_count(),
        fixture.committer.commit_count(),
    );
    let only = [OperationKind::Compact, OperationKind::RewriteManifests];
    run(&fixture, &only, ALWAYS).await;
    assert_eq!(
        fixture.committer.attempt_count() - before.0,
        fixture.committer.commit_count() - before.1,
        "a commit was offered against a table this run had already moved"
    );
}

#[tokio::test]
async fn a_failed_load_costs_one_operation_and_not_the_record_of_the_others() {
    // Loads: the plan, compaction (twice more after its commit), expiration.
    let fixture = seeded(4, 1).await;
    let only = [OperationKind::Compact, OperationKind::ExpireSnapshots];
    let report = run(&fixture, &only, |n| match n {
        0..=3 => StatusCode::OK,
        _ => StatusCode::FORBIDDEN,
    })
    .await;
    assert!(
        matches!(
            results(&report)[..],
            [
                OperationResult::Succeeded { .. },
                OperationResult::Failed { .. }
            ]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_table_dropped_after_the_plan_is_not_a_fault() {
    // Control: the same load refused is one.
    let refused: Loads = |n| [StatusCode::OK, StatusCode::FORBIDDEN][n.min(1)];
    let dropped: Loads = |n| [StatusCode::OK, StatusCode::NOT_FOUND][n.min(1)];
    for (loads, fault) in [(refused, true), (dropped, false)] {
        let fixture = seeded(4, 1).await;
        let report = run(&fixture, &[OperationKind::ExpireSnapshots], loads).await;
        assert_eq!(report.needs_attention(), fault, "{report:?}");
    }
}

#[tokio::test]
async fn a_refused_orphan_scan_is_still_reported_until_the_next_one() {
    // The next scan is a day away. A plan that said nothing until then would
    // read as a table whose orphans are being looked after.
    for nested in [false, true] {
        let fixture = seeded(1, 0).await;
        if nested {
            let dir = fixture.dir.path().join("sub/metadata");
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("00000-a.metadata.json"), "{}").unwrap();
        }
        let bergman = engine(serve(&fixture, ALWAYS, ONE_NAME).await).await;
        let report = bergman.run(&bergman.plan().await).await;
        assert_eq!(report.needs_attention(), nested, "{report:?}");

        let next = bergman.plan().await;
        let said = next.notes().any(|(_, note)| note.contains("orphan scan"));
        assert_eq!(said, nested, "{:?}", next.notes().collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn a_renamed_table_does_not_count_as_another_one_at_its_location() {
    // Control: listed under both names at once, they are two tables over one
    // directory, and neither may delete what it does not know.
    let both: Names = |_| &["events", "moved"];
    let renamed: Names = |n| [&["events"] as &[&str], &["moved"]][n.min(1)];
    for (names, refused) in [(both, true), (renamed, false)] {
        let fixture = seeded(1, 0).await;
        let bergman = engine(serve(&fixture, ALWAYS, names).await).await;
        bergman.plan().await;
        let report = bergman.run(&bergman.plan().await).await;
        assert_eq!(report.needs_attention(), refused, "{report:?}");
    }
}
