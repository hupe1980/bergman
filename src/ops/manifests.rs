//! Manifest rewriting.
//!
//! Every commit adds manifests and nothing coalesces them, so a table can be
//! well compacted and still plan slowly. This re-packs the same manifest
//! *entries* into fewer, larger manifests. No data file is read or written.
//! Upstream has no action for it, so it commits through [`crate::commit`].
//!
//! # The rules
//!
//! **Entries are packed together only when they share a partition spec and a
//! content type.** An entry's partition tuple is meaningless against any other
//! spec, and merging across specs silently mis-prunes files at query time.
//!
//! **Entries are clustered by partition before they are packed**, as Java's
//! `RewriteManifests` does. A query skips a manifest by its partition *summary*;
//! packing in arrival order gives every manifest a summary spanning the table.

use std::collections::{BTreeMap, HashSet};

use iceberg::spec::{ManifestContentType, ManifestEntryRef, Operation, PartitionSpec, Summary};
use iceberg::table::Table;

use crate::commit::SnapshotProducer;
use crate::commit::snapshot::{Counts, LoadedManifest};
use crate::error::Result;
use crate::ops::{MAX_COMMIT_ATTEMPTS, OpEnv, retry_delay};
use crate::plan::{Changes, OperationResult};
use crate::policy::EffectiveManifests;
use crate::util::human_bytes;

/// Rewrite a table's manifests into fewer, larger ones.
///
/// Retries against a reloaded table on conflict, because the entries this
/// re-packs are the ones the table had when the attempt began — and a
/// concurrent commit changes them.
pub async fn run(env: &OpEnv<'_>, settings: &EffectiveManifests) -> Result<OperationResult> {
    // Re-packing manifests means reading every one of them first.
    env.require_readable_manifests("rewrite-manifests")?;
    env.require_partition_values("rewrite-manifests")?;

    let ident = env.ident;
    let ctx = env.ctx;
    let mut current = env.table.clone();

    for attempt in 0..MAX_COMMIT_ATTEMPTS {
        match attempt_rewrite(&current, env, settings).await {
            Ok(result) => return Ok(result),
            Err(e) if e.is_replan() && attempt + 1 < MAX_COMMIT_ATTEMPTS => {
                tracing::debug!(
                    table = %ctx.table,
                    attempt = attempt + 1,
                    "manifest rewrite lost its commit; reloading and re-packing"
                );
                tokio::time::sleep(retry_delay(attempt)).await;
                current = env.loader.reload(ident).await?;
            }
            Err(e) if e.is_replan() => {
                return Ok(OperationResult::Conflicted {
                    detail: format!(
                        "table moved during {MAX_COMMIT_ATTEMPTS} commit attempts; \
                         will replan next cycle"
                    ),
                });
            }
            Err(e) => return Err(e),
        }
    }

    unreachable!("the loop returns on the final attempt")
}

async fn attempt_rewrite(
    table: &Table,
    env: &OpEnv<'_>,
    settings: &EffectiveManifests,
) -> Result<OperationResult> {
    let metadata = table.metadata();

    let Some(parent) = metadata.current_snapshot() else {
        return Ok(OperationResult::NoOp {
            detail: "the table has never been written to".into(),
        });
    };

    let producer = SnapshotProducer::new(table, env.io_concurrency);
    let loaded = producer.load_manifests(parent).await?;

    let target = settings.target_size.value;
    let before = loaded.len();
    let bytes_before: u64 = loaded.iter().map(length).sum();

    // Only the undersized manifests are worth touching. Rewriting one that is
    // already at target reads and writes it for no gain.
    let undersized = loaded.iter().filter(|m| length(m) < target).count();
    if undersized < settings.min_count_to_merge.value {
        return Ok(OperationResult::NoOp {
            detail: format!(
                "{undersized} of {before} manifests are below {} (need {} to merge)",
                human_bytes(target),
                settings.min_count_to_merge.value
            ),
        });
    }

    let mut manifests = Vec::new();
    let mut buckets: BTreeMap<(i32, bool), Vec<&LoadedManifest>> = BTreeMap::new();
    for m in &loaded {
        if m.entries.is_empty() {
            // Only the record of what an earlier snapshot removed.
        } else if length(m) >= target {
            manifests.push(m.file.clone());
        } else {
            let is_deletes = m.file.content == ManifestContentType::Deletes;
            buckets
                .entry((m.file.partition_spec_id, is_deletes))
                .or_default()
                .push(m);
        }
    }

    // Decided before anything is written: a rewrite that turns out not to help
    // would otherwise leave its manifests behind, every cycle.
    let mut packs = Vec::new();
    for ((spec_id, is_deletes), members) in buckets {
        if let [only] = members[..] {
            manifests.push(only.file.clone());
            continue;
        }
        let content = if is_deletes {
            ManifestContentType::Deletes
        } else {
            ManifestContentType::Data
        };
        let mut entries: Vec<ManifestEntryRef> = members
            .iter()
            .flat_map(|m| m.entries.iter().cloned())
            .collect();
        cluster_by_partition(
            &mut entries,
            &producer.spec_for(spec_id)?,
            table.metadata().current_schema(),
        );
        // Rounded down, so that each manifest comes out at the target or above
        // and the next cycle leaves it alone.
        let bytes = producer.measure(&entries, spec_id, content).await?;
        let count = (bytes / target.max(1)).clamp(1, entries.len() as u64) as usize;
        packs.push((spec_id, content, entries, count));
    }

    let kept = manifests.len();
    let after = kept + packs.iter().map(|(.., count)| count).sum::<usize>();
    if after >= before {
        // Committing anyway would add a snapshot for nothing, every cycle.
        return Ok(OperationResult::NoOp {
            detail: format!(
                "re-packing {before} manifests would produce {after}; not worth a commit"
            ),
        });
    }

    let mut processed = 0;
    for (spec_id, content, entries, count) in &packs {
        processed += entries.len();
        for chunk in entries.chunks(entries.len().div_ceil(*count)) {
            manifests.push(producer.write_carried(chunk, *spec_id, *content).await?);
        }
    }
    let after = manifests.len();

    let mut summary = Counts::of(&loaded, &HashSet::new()).totals(0, 0, 0);
    for (key, count) in [
        ("manifests-created", after - kept),
        ("manifests-kept", kept),
        ("manifests-replaced", before - kept),
        ("entries-processed", processed),
    ] {
        summary.insert(key.into(), count.to_string());
    }
    let summary = Summary {
        // `replace`: the rows are untouched and only their metadata layout
        // differs. Anything else would tell downstream consumers the data
        // changed.
        operation: Operation::Replace,
        additional_properties: summary,
    };

    let (requirements, updates) = producer.install(Some(parent), manifests, summary).await?;
    crate::ops::commit(
        env.committer,
        env.loader,
        env.ident,
        requirements,
        updates,
        env.ctx,
    )
    .await?;

    Ok(OperationResult::Succeeded {
        detail: format!(
            "{before} manifests ({}) re-packed into {after}",
            human_bytes(bytes_before)
        ),
        changes: Changes {
            manifests_before: Some(before as u64),
            manifests_after: Some(after as u64),
            ..Default::default()
        },
    })
}

/// A manifest's size, which the spec stores signed.
fn length(manifest: &LoadedManifest) -> u64 {
    manifest.file.manifest_length.max(0) as u64
}

/// Sort entries so that each packed manifest covers a narrow range of
/// partitions, which is what lets a query skip it.
///
/// Sorted by the rendered partition key, which is [`crate::health`]'s and is
/// injective, so entries of one partition end up adjacent.
///
/// The sort is **stable, and nothing breaks ties**: within a partition the
/// entries keep commit order, and so the locality of a table written in time
/// order.
fn cluster_by_partition(
    entries: &mut [ManifestEntryRef],
    spec: &PartitionSpec,
    schema: &iceberg::spec::Schema,
) {
    // Rendered once per entry rather than inside the comparator: a sort does
    // O(n log n) comparisons and rendering a partition tuple is not free.
    let mut keyed: Vec<(String, ManifestEntryRef)> = entries
        .iter()
        .map(|entry| {
            (
                crate::health::partition_path(spec, schema, entry.data_file().partition()),
                entry.clone(),
            )
        })
        .collect();

    keyed.sort_by(|(a_key, _), (b_key, _)| a_key.cmp(b_key));

    for (slot, (_, entry)) in entries.iter_mut().zip(keyed) {
        *slot = entry;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::{DataContentType, ManifestEntry, ManifestStatus};

    use super::*;

    /// A manifest entry naming a file in a partition, for the clustering test.
    fn entry(partition_value: i32, path: &str) -> ManifestEntryRef {
        use iceberg::spec::{DataFileBuilder, DataFileFormat, Literal, Struct};

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::int(partition_value))]))
            .record_count(1)
            .file_size_in_bytes(1)
            .partition_spec_id(0)
            .build()
            .expect("data file");

        Arc::new(
            ManifestEntry::builder()
                .status(ManifestStatus::Existing)
                .snapshot_id(1)
                .sequence_number(1)
                .file_sequence_number(1)
                .data_file(data_file)
                .build(),
        )
    }

    /// A schema and a spec partitioning it by `day` (identity over an int).
    fn spec_and_schema() -> (PartitionSpec, iceberg::spec::Schema) {
        use iceberg::spec::{
            NestedField, PrimitiveType, Schema, Transform, Type, UnboundPartitionSpec,
        };

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "day", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(1, "day", Transform::Identity)
            .unwrap()
            .build()
            .bind(schema.clone())
            .unwrap();

        (spec, schema)
    }

    #[test]
    fn entries_are_clustered_by_partition_before_packing() {
        // The rule that makes the rewrite worth doing. A manifest list records
        // each manifest's partition summary, and a query prunes on it — so
        // packing entries in commit order produces manifests that each span the
        // whole table, and every query then opens every one of them. Fewer
        // manifests that all have to be read is worse than what the rewrite
        // started with.
        let (spec, schema) = spec_and_schema();

        // Commit order: partitions interleaved, exactly as a table written
        // across several days accumulates them.
        let mut entries = vec![
            entry(3, "c.parquet"),
            entry(1, "a.parquet"),
            entry(2, "b.parquet"),
            entry(1, "d.parquet"),
            entry(3, "e.parquet"),
        ];

        cluster_by_partition(&mut entries, &spec, &schema);

        let order: Vec<&str> = entries.iter().map(|e| e.file_path()).collect();
        assert_eq!(
            order,
            vec![
                "a.parquet",
                "d.parquet",
                "b.parquet",
                "c.parquet",
                "e.parquet"
            ],
            "entries of one partition must end up adjacent"
        );
    }

    #[test]
    fn clustering_moves_only_what_it_has_to() {
        // The sort is stable and nothing breaks ties, so entries of one
        // partition keep the order the parent's manifests had — commit order.
        // A table whose rows arrive in time order keeps that locality, and with
        // it the tight min/max bounds a timestamp column gets from it. An
        // arbitrary second key would reshuffle every entry in every partition to
        // no purpose.
        let (spec, schema) = spec_and_schema();

        let mut entries = vec![
            entry(1, "z.parquet"),
            entry(1, "a.parquet"),
            entry(1, "m.parquet"),
        ];
        cluster_by_partition(&mut entries, &spec, &schema);

        let order: Vec<&str> = entries.iter().map(|e| e.file_path()).collect();
        assert_eq!(
            order,
            vec!["z.parquet", "a.parquet", "m.parquet"],
            "one partition's entries must not be reordered"
        );
    }
}
