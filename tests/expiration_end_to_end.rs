//! Snapshot expiration against a real table.
//!
//! With `delete_files` on, this is the second operation that removes files from
//! object storage — and the only one that decides *which* by diffing
//! reachability across a commit. A diff computed against the wrong side deletes
//! files the table still reads, so what follows checks the table afterwards
//! rather than only the snapshot count.

mod common;

use std::time::Duration;

use bergman::commit::TableCommitter;
use bergman::obs::OperationContext;
use bergman::ops::expire;
use bergman::plan::{OperationKind, OperationResult};
use bergman::policy::{Config, Decision, Policy, TableRef};
use chrono::Utc;
use common::{TestTable, live_data_files, read_all};

fn snapshot_policy(toml: &str) -> bergman::policy::EffectiveSnapshots {
    let config = Config::from_toml(toml).unwrap();
    let policy = Policy::compile(&config).unwrap();
    match policy.decide(
        &TableRef::new("prod", ["db"], "events"),
        &Default::default(),
    ) {
        Decision::Maintain(e) => e.snapshots.clone(),
        other => panic!("expected Maintain, got {other:?}"),
    }
}

/// Expire everything older than an instant, keeping one snapshot.
const AGGRESSIVE: &str = r#"
    [[rules]]
    match = "prod.db.events"
    [rules.snapshots]
    max_age = "1s"
    min_to_keep = 1
"#;

/// The same, and reclaim the files it orphans.
const AGGRESSIVE_DELETING: &str = r#"
    [[rules]]
    match = "prod.db.events"
    [rules.snapshots]
    max_age = "1s"
    min_to_keep = 1
    delete_files = true
"#;

async fn expire_now(
    fixture: &TestTable,
    settings: &bergman::policy::EffectiveSnapshots,
) -> OperationResult {
    try_expire(fixture, settings)
        .await
        .expect("expiration runs")
}

async fn try_expire(
    fixture: &TestTable,
    settings: &bergman::policy::EffectiveSnapshots,
) -> bergman::Result<OperationResult> {
    let table = fixture.table();
    let table_ref = TableRef::new("prod", ["db"], "events");

    let loader = fixture.loader();
    let mut env = common::op_env(
        &table,
        &fixture.ident,
        &loader,
        fixture.committer.as_ref(),
        OperationContext {
            run_id: "test",
            table: &table_ref,
            kind: OperationKind::ExpireSnapshots,
            matched_rule: "prod.db.events",
            reason: "test",
        },
    );
    // An hour ahead, so every snapshot the fixture just wrote is older than the
    // cutoff without the test having to sleep.
    env.now = Utc::now() + chrono::Duration::hours(1);

    expire::run(&env, settings).await
}

/// A table with `snapshots` appends, each adding one file.
async fn with_snapshots(count: usize) -> TestTable {
    let fixture = TestTable::new().unwrap();
    for i in 0..count {
        let file = fixture.write_data_file(&[(i as i32, "row")]).await.unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
    fixture
}

#[tokio::test]
async fn expiring_snapshots_leaves_the_table_readable() {
    let fixture = with_snapshots(4).await;

    let rows_before = read_all(&fixture.table()).await.unwrap();
    let files_before = live_data_files(&fixture.table()).await.unwrap();
    assert_eq!(fixture.table().metadata().snapshots().len(), 4);

    let result = expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "got {result:?}"
    );

    // Expiration removes *history*, never data: every row and every live file
    // must survive.
    assert_eq!(fixture.table().metadata().snapshots().len(), 1);
    assert_eq!(read_all(&fixture.table()).await.unwrap(), rows_before);
    assert_eq!(
        live_data_files(&fixture.table()).await.unwrap(),
        files_before
    );
}

#[tokio::test]
async fn the_current_snapshot_is_never_expired() {
    // Expiring it would leave the table pointing at nothing.
    let fixture = with_snapshots(3).await;
    let current = fixture.table().metadata().current_snapshot_id();

    expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;

    assert_eq!(fixture.table().metadata().current_snapshot_id(), current);
}

#[tokio::test]
async fn a_table_with_only_one_snapshot_is_left_alone() {
    let fixture = with_snapshots(1).await;

    let result = expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;

    // Nothing was expirable, and that is a no-op rather than a success — a
    // report that claimed otherwise would overstate what maintenance achieved.
    assert!(
        matches!(result, OperationResult::NoOp { .. }),
        "got {result:?}"
    );
    assert_eq!(fixture.table().metadata().snapshots().len(), 1);
}

#[tokio::test]
async fn the_retention_floor_is_respected() {
    let fixture = with_snapshots(5).await;

    let settings = snapshot_policy(
        r#"
        [[rules]]
        match = "prod.db.events"
        [rules.snapshots]
        max_age = "1s"
        min_to_keep = 3
        "#,
    );
    expire_now(&fixture, &settings).await;

    // Age alone would take all but one; the floor keeps three.
    assert_eq!(fixture.table().metadata().snapshots().len(), 3);
}

#[tokio::test]
async fn file_cleanup_deletes_only_what_became_unreachable() {
    // The dangerous half. Every file the *current* snapshot reads must survive;
    // only metadata the expired snapshots alone referenced may go.
    let fixture = with_snapshots(4).await;

    let live = live_data_files(&fixture.table()).await.unwrap();
    let rows_before = read_all(&fixture.table()).await.unwrap();

    let result = expire_now(&fixture, &snapshot_policy(AGGRESSIVE_DELETING)).await;
    match &result {
        OperationResult::Succeeded { detail, .. } => {
            assert!(detail.contains("files deleted"), "{detail}");
        }
        other => panic!("got {other:?}"),
    }

    // Every live data file is still on disk...
    for path in &live {
        let on_disk = path.trim_start_matches("file://");
        assert!(
            std::path::Path::new(on_disk).exists(),
            "{path} was deleted but the table still reads it"
        );
    }

    // ...and the table still reads correctly, which is the property that
    // matters and the one a file-existence check alone would not prove.
    assert_eq!(read_all(&fixture.table()).await.unwrap(), rows_before);
}

#[tokio::test]
async fn expiration_without_cleanup_touches_no_file() {
    // The default. Files are left for the orphan scanner, so a run that deleted
    // anything here would be ignoring the setting.
    let fixture = with_snapshots(4).await;

    let manifest_lists: Vec<String> = fixture
        .table()
        .metadata()
        .snapshots()
        .map(|s| s.manifest_list().to_string())
        .collect();

    expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;

    for path in &manifest_lists {
        let on_disk = path.trim_start_matches("file://");
        assert!(
            std::path::Path::new(on_disk).exists(),
            "{path} was deleted with delete_files off"
        );
    }
}

#[tokio::test]
async fn a_conflicting_commit_is_reported_rather_than_retried_forever() {
    let fixture = with_snapshots(4).await;
    let rows_before = read_all(&fixture.table()).await.unwrap();

    // Every attempt loses, so the operation gives up for this cycle.
    *fixture.committer.always_conflict.lock().unwrap() = true;

    let result = expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;

    match &result {
        OperationResult::Conflicted { detail } => {
            assert!(detail.contains("replan"), "{detail}");
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
    assert_eq!(read_all(&fixture.table()).await.unwrap(), rows_before);
}

#[tokio::test]
async fn expiration_is_on_by_default_but_deletion_is_not() {
    let settings = snapshot_policy(
        r#"
        [[rules]]
        match = "prod.db.events"
        "#,
    );

    // Unbounded snapshot growth is the most common Iceberg health problem, and
    // metadata-only expiration writes no data files.
    assert!(settings.enabled.value);
    // Deleting them is a second, explicit decision.
    assert!(!settings.delete_files.value);
    assert_eq!(
        settings.max_age.value,
        Duration::from_secs(5 * 24 * 60 * 60)
    );
}

#[tokio::test]
async fn a_table_that_forbids_collection_keeps_its_snapshots() {
    for (gc, kept) in [("true", 1), ("false", 3)] {
        let fixture = TestTable::with_properties(&[("gc.enabled", gc)]).unwrap();
        for i in 0..3 {
            let file = fixture.write_data_file(&[(i, "row")]).await.unwrap();
            fixture.append(vec![file]).await.unwrap();
        }
        let result = try_expire(&fixture, &snapshot_policy(AGGRESSIVE_DELETING)).await;
        assert_eq!(fixture.table().metadata().snapshots().len(), kept);
        if kept == 3 {
            // By name: a library caller must be able to tell a refusal from a
            // catalog that is broken.
            assert!(
                matches!(&result, Err(bergman::Error::Refused { reason, .. }) if reason.contains("gc.enabled")),
                "{result:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_expiration_that_changes_nothing_commits_nothing() {
    // Control: one that has something to expire offers exactly one commit.
    for (snapshots, commits) in [(3, 1), (1, 0)] {
        let fixture = with_snapshots(snapshots).await;
        let before = fixture.committer.attempt_count();
        expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;
        assert_eq!(fixture.committer.attempt_count() - before, commits);
    }
}

#[tokio::test]
async fn an_expiration_whose_answer_was_lost_is_looked_up() {
    // Control: the answer is lost and nothing was applied.
    for (applied, left) in [(true, 1), (false, 3)] {
        let fixture = with_snapshots(3).await;
        *fixture.committer.lose_next_answer.lock().unwrap() = Some(applied);
        let result = try_expire(&fixture, &snapshot_policy(AGGRESSIVE)).await;
        assert_eq!(fixture.table().metadata().snapshots().len(), left);
        assert_eq!(result.is_ok(), applied, "{result:?}");
    }
}

fn on_disk(path: &str) -> bool {
    std::path::Path::new(path.trim_start_matches("file://")).exists()
}

fn remove(path: &str) {
    std::fs::remove_file(path.trim_start_matches("file://")).unwrap();
}

/// Manifest lists, oldest snapshot first.
fn manifest_lists(fixture: &TestTable) -> Vec<String> {
    let table = fixture.table();
    let mut snapshots: Vec<_> = table.metadata().snapshots().collect();
    snapshots.sort_by_key(|s| s.sequence_number());
    snapshots
        .iter()
        .map(|s| s.manifest_list().to_string())
        .collect()
}

#[tokio::test]
async fn cleaning_up_after_appends_opens_no_manifest() {
    // Appends share their manifests, so expiring some orphans only manifest
    // lists. A manifest that is not there shows that none was opened.
    let fixture = with_snapshots(3).await;
    let lists = manifest_lists(&fixture);
    remove(&common::manifest_paths(&fixture.table()).await.unwrap()[0]);

    let result = expire_now(&fixture, &snapshot_policy(AGGRESSIVE_DELETING)).await;
    assert!(
        matches!(&result, OperationResult::Succeeded { changes, .. }
            if changes.files_deleted == Some(2)),
        "{result:?}"
    );
    assert_eq!(lists.iter().filter(|p| on_disk(p)).count(), 1);
}

#[tokio::test]
async fn an_expired_list_that_is_gone_is_skipped_and_a_retained_one_stops_the_cleanup() {
    for (missing, survivors) in [(0, 1), (2, 2)] {
        let fixture = with_snapshots(3).await;
        let lists = manifest_lists(&fixture);
        remove(&lists[missing]);

        let result = expire_now(&fixture, &snapshot_policy(AGGRESSIVE_DELETING)).await;
        assert_eq!(fixture.table().metadata().snapshots().len(), 1);
        assert_eq!(lists.iter().filter(|p| on_disk(p)).count(), survivors);
        match (missing, result) {
            (0, OperationResult::Succeeded { detail, .. }) => {
                assert!(detail.contains("1 manifests of expired"), "{detail}");
            }
            // The commit happened, and a report that hid it would send the
            // operator looking for snapshots that are gone.
            (2, OperationResult::Failed { error }) => {
                assert!(error.starts_with("2 snapshots expired, but"), "{error}");
            }
            (_, other) => panic!("{other:?}"),
        }
    }
}

/// Forbids collection once the expiration is committed.
#[derive(Debug)]
struct ForbidsLater<'a>(&'a TestTable, bool);

#[async_trait::async_trait]
impl bergman::ops::TableLoader for ForbidsLater<'_> {
    async fn reload(&self, ident: &iceberg::TableIdent) -> bergman::Result<iceberg::table::Table> {
        if self.1 && self.0.table().metadata().snapshots().len() == 1 {
            let update = iceberg::TableUpdate::SetProperties {
                updates: [("gc.enabled".to_string(), "false".to_string())].into(),
            };
            self.0
                .committer
                .commit(ident, vec![], vec![update], common::fixture_ctx())
                .await?;
        }
        self.0.loader().reload(ident).await
    }
}

#[tokio::test]
async fn collection_forbidden_after_the_commit_still_protects_the_files() {
    for (forbids, survivors) in [(false, 1), (true, 3)] {
        let fixture = with_snapshots(3).await;
        let lists = manifest_lists(&fixture);
        let (table, loader) = (fixture.table(), fixture.loader());
        let ctx = common::fixture_ctx();
        let mut env = common::op_env(&table, &fixture.ident, &loader, &fixture.committer, ctx);
        let later = ForbidsLater(&fixture, forbids);
        env.loader = &later;
        env.now = Utc::now() + chrono::Duration::hours(1);
        expire::run(&env, &snapshot_policy(AGGRESSIVE_DELETING))
            .await
            .unwrap();
        assert_eq!(lists.iter().filter(|p| on_disk(p)).count(), survivors);
    }
}

#[tokio::test]
async fn a_tag_past_its_age_is_reported_even_when_no_snapshot_goes() {
    let fixture = with_snapshots(1).await;
    let head = fixture.table().metadata().current_snapshot_id().unwrap();
    let tag = iceberg::TableUpdate::SetSnapshotRef {
        ref_name: "release-1".into(),
        reference: iceberg::spec::SnapshotReference::new(
            head,
            iceberg::spec::SnapshotRetention::Tag {
                max_ref_age_ms: Some(1),
            },
        ),
    };
    fixture
        .committer
        .commit(&fixture.ident, vec![], vec![tag], common::fixture_ctx())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    match expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await {
        OperationResult::Succeeded { detail, .. } => {
            assert!(detail.contains("release-1"), "{detail}");
        }
        other => panic!("{other:?}"),
    }
}

/// Put the document a v1 table's metadata location names on disk.
fn write_document(fixture: &TestTable, refs: serde_json::Value, gzipped: bool) {
    use std::io::Write;

    let mut document = serde_json::to_value(fixture.table().metadata()).unwrap();
    document["refs"] = refs;
    let mut bytes = serde_json::to_vec(&document).unwrap();
    if gzipped {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&bytes).unwrap();
        bytes = encoder.finish().unwrap();
    }
    let path = fixture.dir.path().join("metadata/v1.metadata.json");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// `iceberg` drops a v1 table's references when it loads one, so what the
/// document says decides whether a tagged snapshot is safe from expiration.
#[tokio::test]
async fn a_v1_table_with_a_tag_is_not_expired_and_one_without_is() {
    use bergman::commit::SnapshotProducer;
    use iceberg::spec::SnapshotRetention;

    for gzipped in [false, true] {
        for case in ["bare", "tagged", "retained", "unreadable"] {
            let fixture = TestTable::with_format(iceberg::spec::FormatVersion::V1).unwrap();
            write_document(&fixture, serde_json::json!({}), gzipped);
            for id in 0..3 {
                let file = fixture.write_data_file(&[(id, "row")]).await.unwrap();
                fixture.append(vec![file]).await.unwrap();
            }
            let table = fixture.table();
            let head = table.metadata().current_snapshot_id().unwrap();
            let oldest = table
                .metadata()
                .snapshots()
                .find(|s| s.parent_snapshot_id().is_none())
                .unwrap()
                .snapshot_id();
            let mut refs = serde_json::json!({"main": {"snapshot-id": head, "type": "branch"}});
            match case {
                "tagged" => {
                    refs["audit"] = serde_json::json!({"snapshot-id": oldest, "type": "tag"})
                }
                "retained" => refs["main"]["min-snapshots-to-keep"] = 5.into(),
                _ => {}
            }
            write_document(&fixture, refs, gzipped);

            if case == "retained" {
                // A commit that moves `main` sends its retention back.
                let file = fixture.write_data_file(&[(9, "row")]).await.unwrap();
                let rewrite = bergman::commit::RewriteFiles {
                    removed: vec![],
                    added: vec![file],
                };
                let (_, updates) = SnapshotProducer::new(&table, 8)
                    .rewrite_files(&rewrite)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(updates.iter().any(|u| matches!(u,
                iceberg::TableUpdate::SetSnapshotRef { reference, .. }
                    if matches!(reference.retention, SnapshotRetention::Branch {
                        min_snapshots_to_keep: Some(5), ..
                    }))));
            }
            if case == "unreadable" {
                std::fs::remove_file(fixture.dir.path().join("metadata/v1.metadata.json")).unwrap();
            }

            let result = try_expire(&fixture, &snapshot_policy(AGGRESSIVE)).await;
            let left = fixture.table().metadata().snapshots().len();
            if case == "bare" {
                assert!(
                    matches!(result, Ok(OperationResult::Succeeded { .. })),
                    "{result:?}"
                );
                assert_eq!(left, 1);
            } else {
                assert!(
                    matches!(result, Err(bergman::Error::Refused { .. })),
                    "{case}: {result:?}"
                );
                assert_eq!(left, 3, "{case}");
            }
        }
    }
}

/// The entry that records a removal does not keep the file: only a snapshot that
/// still has it live does.
#[tokio::test]
async fn a_removed_file_goes_with_the_last_snapshot_that_reads_it() {
    for (keep, survives) in [(2, true), (1, false)] {
        let fixture = with_snapshots(3).await;
        let inputs = live_data_files(&fixture.table()).await.unwrap();
        let output = fixture.write_data_file(&[(0, "row"), (1, "row"), (2, "row")]);
        let rewrite = bergman::commit::RewriteFiles {
            removed: inputs.iter().map(bergman::commit::FileRef::path).collect(),
            added: vec![output.await.unwrap()],
        };
        fixture.rewrite(&rewrite).await.unwrap();

        let policy =
            AGGRESSIVE_DELETING.replace("min_to_keep = 1", &format!("min_to_keep = {keep}"));
        expire_now(&fixture, &snapshot_policy(&policy)).await;
        for input in &inputs {
            assert_eq!(on_disk(input), survives, "keeping {keep}: {input}");
        }
        assert_eq!(read_all(&fixture.table()).await.unwrap().len(), 3);
    }
}

/// Paths are compared in one normal form, and an object is deleted by the key
/// it has: `data//f` and `data/f` are two objects in a bucket.
#[tokio::test]
async fn a_file_is_deleted_by_the_name_the_metadata_gives_it() {
    let fixture = TestTable::new().unwrap();
    let file = fixture.write_data_file(&[(1, "row")]).await.unwrap();
    let recorded = file.file_path().replace("/data/", "/data//");
    assert_ne!(recorded, file.file_path());
    let file = common::with_path(&file, &recorded);
    fixture.append(vec![file]).await.unwrap();
    let rewrite = bergman::commit::RewriteFiles {
        removed: vec![bergman::commit::FileRef::path(&recorded)],
        added: vec![fixture.write_data_file(&[(1, "row")]).await.unwrap()],
    };
    fixture.rewrite(&rewrite).await.unwrap();

    let before = fixture.table();
    let metadata = before.metadata();
    let expired = metadata
        .snapshots()
        .map(|s| s.snapshot_id())
        .filter(|id| Some(*id) != metadata.current_snapshot_id())
        .collect();
    expire_now(&fixture, &snapshot_policy(AGGRESSIVE)).await;

    let found =
        bergman::ops::reachability::unreferenced(&before, &expired, &fixture.table(), 4).await;
    let found = found.unwrap().files;
    assert!(found.iter().any(|(path, _)| *path == recorded), "{found:?}");
}
