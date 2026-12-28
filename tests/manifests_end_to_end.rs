//! Manifest rewriting against a real table.
//!
//! The operation is pure metadata: the same entries, re-packed into fewer
//! manifests. That makes the property to check unusually strict — the table's
//! contents must be **bit-for-bit** what they were, and only the metadata
//! layout may differ.

mod common;

use bergman::obs::OperationContext;
use bergman::ops::manifests;
use bergman::plan::{OperationKind, OperationResult};
use bergman::policy::{Config, Decision, Policy, TableRef};
use common::{TestTable, live_data_files, manifest_paths, read_all};

fn manifest_policy(toml: &str) -> bergman::policy::EffectiveManifests {
    let config = Config::from_toml(toml).unwrap();
    let policy = Policy::compile(&config).unwrap();
    match policy.decide(
        &TableRef::new("prod", ["db"], "events"),
        &Default::default(),
    ) {
        Decision::Maintain(e) => e.manifests.clone(),
        other => panic!("expected Maintain, got {other:?}"),
    }
}

/// Rewriting is on, every manifest counts as undersized, and two are enough to
/// merge — so a table with several manifests is always a candidate.
const EAGER: &str = r#"
    [[rules]]
    match = "prod.db.events"
    [rules.manifests]
    rewrite = true
    target_size = 8388608
    min_count_to_merge = 2
"#;

async fn rewrite(
    fixture: &TestTable,
    settings: &bergman::policy::EffectiveManifests,
) -> OperationResult {
    try_rewrite(fixture, settings)
        .await
        .expect("manifest rewrite runs")
}

async fn try_rewrite(
    fixture: &TestTable,
    settings: &bergman::policy::EffectiveManifests,
) -> bergman::Result<OperationResult> {
    let table = fixture.table();
    let table_ref = TableRef::new("prod", ["db"], "events");

    let loader = fixture.loader();
    let env = common::op_env(
        &table,
        &fixture.ident,
        &loader,
        fixture.committer.as_ref(),
        OperationContext {
            run_id: "test",
            table: &table_ref,
            kind: OperationKind::RewriteManifests,
            matched_rule: "prod.db.events",
            reason: "test",
        },
    );

    manifests::run(&env, settings).await
}

/// Append each file in its own snapshot, so the table accumulates manifests.
async fn append_separately(fixture: &TestTable, chunks: &[&[(i32, &str)]]) {
    for chunk in chunks {
        let file = fixture.write_data_file(chunk).await.unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
}

#[tokio::test]
async fn rewriting_manifests_changes_no_row_and_no_data_file() {
    let fixture = TestTable::new().unwrap();
    append_separately(
        &fixture,
        &[&[(1, "a")], &[(2, "b")], &[(3, "c")], &[(4, "d")]],
    )
    .await;

    let rows_before = read_all(&fixture.table()).await.unwrap();
    let files_before = live_data_files(&fixture.table()).await.unwrap();

    let result = rewrite(&fixture, &manifest_policy(EAGER)).await;
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "got {result:?}"
    );

    // The strict property: same rows, and the *same data files*. A manifest
    // rewrite that touched data would be a compaction wearing the wrong name.
    assert_eq!(read_all(&fixture.table()).await.unwrap(), rows_before);
    assert_eq!(
        live_data_files(&fixture.table()).await.unwrap(),
        files_before
    );
}

#[tokio::test]
async fn a_table_with_too_few_manifests_is_left_alone() {
    // Rewriting one manifest into one manifest costs a snapshot and achieves
    // nothing. Without this the operation would fire every cycle forever.
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")]]).await;

    let commits_before = fixture.committer.commit_count();
    let result = rewrite(&fixture, &manifest_policy(EAGER)).await;

    assert!(
        matches!(result, OperationResult::NoOp { .. }),
        "got {result:?}"
    );
    assert_eq!(
        fixture.committer.commit_count(),
        commits_before,
        "a no-op must not commit"
    );
}

#[tokio::test]
async fn an_empty_table_is_declined() {
    let fixture = TestTable::new().unwrap();
    let result = rewrite(&fixture, &manifest_policy(EAGER)).await;
    assert!(
        matches!(result, OperationResult::NoOp { .. }),
        "got {result:?}"
    );
}

#[tokio::test]
async fn rewriting_is_off_unless_a_rule_asks_for_it() {
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;

    let settings = manifest_policy(
        r#"
        [[rules]]
        match = "prod.db.events"
        "#,
    );
    assert!(!settings.rewrite.value);
}

#[tokio::test]
async fn a_lost_commit_is_re_packed_against_the_table_that_now_exists() {
    // The entries this re-packs are the ones the table had when the attempt
    // began. A concurrent commit changes them, so the retry must reload and
    // re-pack rather than re-offer a manifest set built from a table that has
    // since moved.
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;

    let rows_before = read_all(&fixture.table()).await.unwrap();
    *fixture.committer.fail_next_as_conflict.lock().unwrap() = true;

    let result = rewrite(&fixture, &manifest_policy(EAGER)).await;
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "expected the retry to succeed, got {result:?}"
    );

    // And not one row moved, which is the whole promise of a manifest rewrite.
    assert_eq!(read_all(&fixture.table()).await.unwrap(), rows_before);
}

#[tokio::test]
async fn a_table_that_conflicts_every_time_is_left_untouched() {
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;

    let rows_before = read_all(&fixture.table()).await.unwrap();
    *fixture.committer.always_conflict.lock().unwrap() = true;

    let table = fixture.table();
    let table_ref = TableRef::new("prod", ["db"], "events");
    let loader = fixture.loader();
    let env = common::op_env(
        &table,
        &fixture.ident,
        &loader,
        fixture.committer.as_ref(),
        OperationContext {
            run_id: "test",
            table: &table_ref,
            kind: OperationKind::RewriteManifests,
            matched_rule: "prod.db.events",
            reason: "test",
        },
    );
    let result = manifests::run(&env, &manifest_policy(EAGER))
        .await
        .expect("a conflict is reported, not raised");

    // A conflict must be reported as one, because the operator's response to a
    // conflict is to wait for the next cycle and to anything else is not.
    match &result {
        OperationResult::Conflicted { detail } => {
            assert!(detail.contains("replan"), "{detail}")
        }
        other => panic!("expected a reported conflict, got {other:?}"),
    }
    assert_eq!(read_all(&fixture.table()).await.unwrap(), rows_before);
}

#[tokio::test]
async fn the_rewritten_table_is_still_readable_after_more_writes() {
    // A rewrite that produced subtly wrong sequence numbers would not fail at
    // commit time — it would fail later, when the next writer's data interacted
    // with it. So the table is written to again afterwards and read back.
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;

    rewrite(&fixture, &manifest_policy(EAGER)).await;

    let file = fixture.write_data_file(&[(4, "d")]).await.unwrap();
    fixture.append(vec![file]).await.unwrap();

    let mut rows = read_all(&fixture.table()).await.unwrap();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (1, "a".to_string()),
            (2, "b".to_string()),
            (3, "c".to_string()),
            (4, "d".to_string()),
        ]
    );
}

#[tokio::test]
async fn a_commit_whose_answer_was_lost_is_looked_up_rather_than_guessed() {
    // Both halves see the same 504. Only the table can say which happened.
    for applied in [true, false] {
        let fixture = TestTable::new().unwrap();
        append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;
        let attempts = fixture.committer.attempt_count();
        *fixture.committer.lose_next_answer.lock().unwrap() = Some(applied);

        let result = try_rewrite(&fixture, &manifest_policy(EAGER)).await;
        if applied {
            assert!(
                matches!(result, Ok(OperationResult::Succeeded { .. })),
                "{result:?}"
            );
        } else {
            assert!(
                matches!(result, Err(bergman::Error::CommitUnknown { .. })),
                "{result:?}"
            );
        }
        assert_eq!(
            fixture.committer.attempt_count(),
            attempts + 1,
            "an unanswered commit is never sent again"
        );
    }
}

#[tokio::test]
async fn a_commit_that_lost_to_itself_is_not_a_conflict() {
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;
    *fixture.committer.conflict_after_applying.lock().unwrap() = true;

    let result = rewrite(&fixture, &manifest_policy(EAGER)).await;
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_partition_name_avro_cannot_carry_stops_the_rewrite() {
    use iceberg::spec::Transform;

    for (name, refused) in [("id_part", false), ("id.part", true)] {
        let fixture = TestTable::partitioned_as(name, Transform::Identity).unwrap();
        let result = try_rewrite(&fixture, &manifest_policy(EAGER)).await;
        assert_eq!(
            matches!(result, Err(bergman::Error::Refused { .. })),
            refused,
            "{name}: {result:?}"
        );

        // The producer asks for itself, for a caller that skips the operation.
        let table = fixture.table();
        let produced = bergman::commit::SnapshotProducer::new(&table, 8)
            .rewrite_files(&Default::default())
            .await;
        assert_eq!(produced.is_err(), refused, "{name}");
    }
}

#[tokio::test]
async fn deletes_under_an_all_void_spec_are_noticed_once_another_spec_exists() {
    use bergman::commit::TableCommitter;
    use iceberg::spec::{Transform, UnboundPartitionSpec};

    let fixture = TestTable::partitioned_as("id_void", Transform::Void).unwrap();
    let missed = async || {
        bergman::health::missed_deletes(&fixture.table())
            .await
            .unwrap()
    };

    let delete = fixture.write_equality_delete(&[1]).await.unwrap();
    fixture.append_deletes(vec![delete]).await.unwrap();
    // One spec only: every file is under it, and the delete is applied.
    assert_eq!(missed().await, None);

    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(1, "id", Transform::Identity)
        .unwrap()
        .build();
    fixture
        .committer
        .commit(
            &fixture.ident,
            vec![],
            vec![
                iceberg::TableUpdate::AddSpec { spec },
                iceberg::TableUpdate::SetDefaultSpec { spec_id: -1 },
            ],
            common::fixture_ctx(),
        )
        .await
        .unwrap();
    assert!(missed().await.is_some());
}

/// Append the way a streaming sink does: with its progress in the summary.
async fn append_as_a_sink(fixture: &TestTable, row: i32, progress: &[(&str, &str)]) {
    use iceberg::transaction::{ApplyTransactionAction, Transaction};

    let file = fixture.write_data_file(&[(row, "streamed")]).await.unwrap();
    let transaction = Transaction::new(&fixture.table());
    transaction
        .fast_append()
        .add_data_files(vec![file])
        .set_snapshot_properties(
            progress
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
        .apply(transaction)
        .unwrap()
        .commit(fixture.catalog().as_ref())
        .await
        .unwrap();
}

#[tokio::test]
async fn an_idle_sink_still_finds_its_last_commit_behind_maintenance() {
    const OFFSETS: &str = "kafka.connect.offsets.control.group";
    let fixture = TestTable::new().unwrap();
    append_as_a_sink(&fixture, 1, &[(OFFSETS, "{\"0\":7}")]).await;
    append_as_a_sink(
        &fixture,
        2,
        &[
            ("flink.job-id", "old"),
            ("flink.max-committed-checkpoint-id", "3"),
        ],
    )
    .await;
    append_as_a_sink(
        &fixture,
        3,
        &[
            ("flink.job-id", "new"),
            ("flink.operator-id", "sink"),
            ("flink.max-committed-checkpoint-id", "41"),
        ],
    )
    .await;
    // Somebody else's commit in between carries nothing.
    append_separately(&fixture, &[&[(4, "batch")]]).await;

    let result = rewrite(&fixture, &manifest_policy(EAGER)).await;
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "got {result:?}"
    );

    let table = fixture.table();
    let head = table.metadata().current_snapshot().unwrap();
    let summary = &head.summary().additional_properties;
    let says = |key: &str| summary.get(key).map(String::as_str);
    assert_eq!(says("flink.max-committed-checkpoint-id"), Some("41"));
    assert_eq!(says("flink.job-id"), Some("new"));
    assert_eq!(says("flink.operator-id"), Some("sink"));
    assert_eq!(says(OFFSETS), Some("{\"0\":7}"));
}

#[tokio::test]
async fn a_table_no_sink_writes_gets_no_progress_of_one() {
    let fixture = TestTable::new().unwrap();
    append_separately(&fixture, &[&[(1, "a")], &[(2, "b")], &[(3, "c")]]).await;
    rewrite(&fixture, &manifest_policy(EAGER)).await;

    let table = fixture.table();
    let head = table.metadata().current_snapshot().unwrap();
    assert!(
        !head
            .summary()
            .additional_properties
            .keys()
            .any(|key| key.starts_with("flink.") || key.starts_with("kafka.")),
        "{:?}",
        head.summary()
    );
}

/// What `ALTER TABLE … CREATE BRANCH main RETAIN …` configured outlives a commit
/// that moves the branch.
///
/// The fixture's metadata location names a file that does not exist, which is
/// what an unreadable one looks like: the answer has to come from the metadata
/// the catalog served.
#[tokio::test]
async fn a_rewrite_keeps_the_retention_configured_on_main() {
    use bergman::commit::TableCommitter;
    use iceberg::spec::{FormatVersion, MAIN_BRANCH, SnapshotReference, SnapshotRetention};

    for format in [FormatVersion::V2, FormatVersion::V3] {
        for configured in [None, Some(7)] {
            let fixture = TestTable::with_format(format).unwrap();
            for id in 0..3 {
                let file = fixture.write_data_file(&[(id, "row")]).await.unwrap();
                fixture.append(vec![file]).await.unwrap();
            }
            let head = fixture.table().metadata().current_snapshot_id().unwrap();
            let retention = SnapshotRetention::Branch {
                min_snapshots_to_keep: configured,
                max_snapshot_age_ms: configured.map(|n| i64::from(n) * 86_400_000),
                max_ref_age_ms: None,
            };
            let update = iceberg::TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.into(),
                reference: SnapshotReference::new(head, retention.clone()),
            };
            fixture
                .committer
                .commit(&fixture.ident, vec![], vec![update], common::fixture_ctx())
                .await
                .unwrap();

            let result = rewrite(&fixture, &manifest_policy(EAGER)).await;
            assert!(
                matches!(result, OperationResult::Succeeded { .. }),
                "{result:?}"
            );

            let metadata = serde_json::to_value(fixture.table().metadata()).unwrap();
            let main: SnapshotReference =
                serde_json::from_value(metadata["refs"][MAIN_BRANCH].clone()).unwrap();
            assert_ne!(main.snapshot_id, head, "the rewrite moved the branch");
            assert_eq!(main.retention, retention, "{format:?}");
        }
    }
}

fn summary(fixture: &TestTable) -> std::collections::HashMap<String, String> {
    let table = fixture.table();
    let head = table.metadata().current_snapshot().unwrap();
    head.summary().additional_properties.clone()
}

/// Every writer computes a snapshot's totals from the one before it, so a
/// summary without them ends the count for all that follow.
#[tokio::test]
async fn a_rewrite_carries_the_tables_totals_forward() {
    let fixture = TestTable::new().unwrap();
    for id in 0..3 {
        let file = fixture.write_data_file(&[(id, "a"), (9, "b")]).await;
        fixture.append(vec![file.unwrap()]).await.unwrap();
    }
    let delete = fixture.write_equality_delete(&[1]).await.unwrap();
    fixture.append_deletes(vec![delete]).await.unwrap();
    let delete = fixture.write_equality_delete(&[2]).await.unwrap();
    fixture.append_deletes(vec![delete]).await.unwrap();

    let bytes: u64 = common::live_data_files_with_sizes(&fixture.table())
        .await
        .unwrap()
        .iter()
        .map(|(_, bytes)| bytes)
        .sum();
    rewrite(&fixture, &manifest_policy(EAGER)).await;
    let after = summary(&fixture);
    for (key, expected) in [
        ("total-data-files", "3"),
        ("total-delete-files", "2"),
        ("total-records", "6"),
        ("total-equality-deletes", "2"),
        ("manifests-created", "2"),
        ("manifests-replaced", "5"),
        ("entries-processed", "5"),
    ] {
        assert_eq!(after.get(key).map(String::as_str), Some(expected), "{key}");
    }
    assert!(after["total-files-size"].parse::<u64>().unwrap() > bytes);
}

/// What a rewrite produces is not a reason for the next one, whatever an entry
/// weighs on this table, and one that would not help writes nothing.
#[tokio::test]
async fn a_rewrite_leaves_nothing_for_the_next_one() {
    let fixture = TestTable::new().unwrap();
    for id in 0..40 {
        let file = fixture.write_data_file(&[(id, "a")]).await.unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
    let on_disk = || {
        let metadata = fixture.dir.path().join("metadata");
        std::fs::read_dir(metadata).unwrap().count()
    };
    let one = {
        let path = &manifest_paths(&fixture.table()).await.unwrap()[0];
        std::fs::metadata(path.trim_start_matches("file://"))
            .unwrap()
            .len()
    };
    for target in [one + one / 8, one + one / 2, one * 3] {
        let policy = manifest_policy(&EAGER.replace("8388608", &target.to_string()));
        rewrite(&fixture, &policy).await;
        let sizes: Vec<u64> = manifest_paths(&fixture.table())
            .await
            .unwrap()
            .iter()
            .map(|path| {
                std::fs::metadata(path.trim_start_matches("file://"))
                    .unwrap()
                    .len()
            })
            .collect();
        assert!(
            sizes.len() == 1 || sizes.iter().all(|size| *size >= target),
            "{target}: {sizes:?}"
        );
        let (files, commits) = (on_disk(), fixture.committer.commit_count());
        let again = rewrite(&fixture, &policy).await;
        assert!(
            matches!(again, OperationResult::NoOp { .. }),
            "{target}: {again:?}"
        );
        assert_eq!(on_disk(), files, "{target}: files written for nothing");
        assert_eq!(fixture.committer.commit_count(), commits);
    }
    assert_eq!(read_all(&fixture.table()).await.unwrap().len(), 40);
}

/// A partition value has no type without its source column, and manifests under
/// a spec whose column was dropped stay in the table for good.
#[tokio::test]
async fn manifests_under_a_spec_whose_column_was_dropped_are_rewritten() {
    use bergman::commit::TableCommitter;
    use iceberg::TableUpdate;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type, UnboundPartitionSpec};

    let fixture = TestTable::partitioned().unwrap();
    for id in 0..4 {
        let file = fixture
            .write_partitioned_data_file(&[(id, "a")], id)
            .await
            .unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
    let schema = Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let updates = vec![
        TableUpdate::AddSpec {
            spec: UnboundPartitionSpec::builder().build(),
        },
        TableUpdate::SetDefaultSpec { spec_id: -1 },
        TableUpdate::AddSchema { schema },
        TableUpdate::SetCurrentSchema { schema_id: -1 },
    ];
    fixture
        .committer
        .commit(&fixture.ident, vec![], updates, common::fixture_ctx())
        .await
        .unwrap();

    let result = try_rewrite(&fixture, &manifest_policy(EAGER)).await;
    assert!(
        matches!(result, Ok(OperationResult::Succeeded { .. })),
        "{result:?}"
    );
    assert_eq!(manifest_paths(&fixture.table()).await.unwrap().len(), 1);
}

/// An entry's partition tuple means nothing under another spec, and a manifest
/// carries exactly one. Merged across specs, files are pruned by the wrong
/// values and no query says so.
#[tokio::test]
async fn files_stay_under_the_spec_they_were_written_under() {
    use bergman::commit::TableCommitter;
    use iceberg::TableUpdate;
    use iceberg::spec::UnboundPartitionSpec;
    use std::collections::BTreeMap;

    /// Which spec each live data file is filed under, with its partition.
    async fn filed(fixture: &TestTable) -> BTreeMap<String, (i32, String)> {
        let table = fixture.table();
        let snapshot = table.metadata().current_snapshot().unwrap().clone();
        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let mut filed = BTreeMap::new();
        for manifest in list.entries() {
            let read = table.manifest_reader().read(manifest).await.unwrap();
            for entry in read.entries().iter().filter(|e| e.is_alive()) {
                let file = entry.data_file();
                let partition = format!("{:?}", file.partition());
                filed.insert(
                    file.file_path().to_string(),
                    (manifest.partition_spec_id, partition),
                );
            }
        }
        filed
    }

    let fixture = TestTable::partitioned().unwrap();
    for id in 0..2 {
        let file = fixture
            .write_partitioned_data_file(&[(id, "a")], id)
            .await
            .unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
    let updates = vec![
        TableUpdate::AddSpec {
            spec: UnboundPartitionSpec::builder().build(),
        },
        TableUpdate::SetDefaultSpec { spec_id: -1 },
    ];
    fixture
        .committer
        .commit(&fixture.ident, vec![], updates, common::fixture_ctx())
        .await
        .unwrap();
    append_separately(&fixture, &[&[(2, "b")], &[(3, "b")]]).await;

    let before = filed(&fixture).await;
    let specs: std::collections::BTreeSet<i32> = before.values().map(|(spec, _)| *spec).collect();
    assert_eq!(specs.len(), 2, "the fixture has to hold two specs");
    assert_eq!(manifest_paths(&fixture.table()).await.unwrap().len(), 4);

    rewrite(&fixture, &manifest_policy(EAGER)).await;

    assert_eq!(manifest_paths(&fixture.table()).await.unwrap().len(), 2);
    assert_eq!(filed(&fixture).await, before);
}
