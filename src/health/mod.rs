//! Table health: what is actually wrong with a table, measured from metadata.
//!
//! This module reads manifests and nothing else. No data file is opened, no
//! Parquet footer is parsed — every number here comes from the manifest entries
//! Iceberg already maintains. That is what makes it cheap enough to run against
//! thousands of tables on every cycle, which in turn is what makes *triggered*
//! maintenance possible: a healthy table costs a handful of metadata reads and
//! no data I/O at all.
//!
//! The analyzer answers questions, it does not make decisions. Whether a table
//! is worth rewriting is [`crate::plan`]'s judgement, made by comparing these
//! numbers against a resolved policy.

mod analyze;
mod partition;

pub use analyze::analyze;
pub use partition::{Eligible, PartitionHealth, PartitionKey, UNPARTITIONED, partition_path};

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::policy::TableRef;

/// Everything Bergman knows about one table's condition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableHealth {
    /// Which table this describes.
    pub table: TableRef,
    /// The table's Iceberg format version.
    ///
    /// Serializes as the integer the spec uses (1, 2, 3) — it is upstream's own
    /// `repr(u8)` type rather than a plain number, so that code branching on it
    /// matches upstream's own variants instead of carrying a second mapping from
    /// integer to meaning.
    pub format_version: iceberg::spec::FormatVersion,
    /// The table's base location, which bounds every file it may own.
    pub location: String,
    /// The table's `write.format.default`, lower-cased, when it sets one.
    ///
    /// Carried on the health report so the planner can say *before* a cycle that
    /// compaction will never run against this table. Bergman handles Parquet and
    /// only Parquet, in both directions — upstream's `ArrowReader` opens a
    /// Parquet stream whatever a scan task's format field says — and a rewrite
    /// must not silently change a table's format, so a table asking for anything
    /// else is refused. A refusal reported every cycle is noise where an
    /// explanation is wanted, which is why this reaches the plan as a note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_format: Option<String>,
    /// The partition spec new files are written under.
    ///
    /// A table whose spec has evolved holds files under several at once, and
    /// only the current one can be rewritten: output goes out under this spec,
    /// so a commit replacing files partitioned differently would mis-file them.
    #[serde(default)]
    pub current_spec_id: i32,
    /// Snapshot and history condition.
    pub snapshots: SnapshotHealth,
    /// Manifest condition.
    pub manifests: ManifestHealth,
    /// Data and delete file condition, across the whole table.
    pub files: FileHealth,
    /// The same, split by partition — the granularity compaction works at.
    pub partitions: Vec<PartitionHealth>,
    /// Why this table's manifests could not be read, if they could not.
    ///
    /// When set, every figure derived from a manifest — [`Self::files`],
    /// [`Self::manifests`] and [`Self::partitions`] — is **absent rather than
    /// zero**, and every operation that needs one is refused by name rather
    /// than left to fail on an Avro parse error every cycle forever.
    /// [`Self::snapshots`] and the metadata log stay exact, because they come
    /// from `metadata.json` rather than from a manifest.
    ///
    /// Distinguishing "unreadable" from "empty" is the whole point: a table
    /// with no files and a table Bergman cannot read produce the same zeroes,
    /// and one of them is healthy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unreadable: Option<String>,
    /// Why this table's partition values cannot be read back, if they cannot.
    /// See [`misread_partitions`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub misread_partitions: Option<String>,
    /// Why the scan does not see every delete that applies, if it does not. See
    /// [`missed_deletes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missed_deletes: Option<String>,
    /// Why nothing may delete this table's files, if nothing may. See
    /// [`gc_disabled_reason`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc_disabled: Option<String>,
    /// Why expiring this table's snapshots could take one that a tag names, if
    /// it could. See [`hidden_refs`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden_refs: Option<String>,
}

/// Why expiration would not see this table's branches and tags, if it would not.
///
/// `iceberg` 0.11.0 drops the references of a format v1 table when it loads one
/// and puts a bare `main` in their place. Expiration would then take a snapshot
/// that a tag names, or ignore the retention configured on a branch, so it is
/// refused for a v1 table that has either. A v1 table with nothing but a bare
/// `main` loses nothing and is expired.
pub async fn hidden_refs(table: &iceberg::table::Table) -> Option<String> {
    use iceberg::spec::{FormatVersion, MAIN_BRANCH, SnapshotRetention};

    if table.metadata().format_version() != FormatVersion::V1 {
        return None;
    }
    let refs = match crate::catalog::read::refs(table).await {
        Ok(refs) => refs,
        Err(e) => return Some(e.to_string()),
    };
    let bare = SnapshotRetention::Branch {
        min_snapshots_to_keep: None,
        max_snapshot_age_ms: None,
        max_ref_age_ms: None,
    };
    refs.iter()
        .filter(|(name, reference)| *name != MAIN_BRANCH || reference.retention != bare)
        .map(|(name, _)| name.as_str())
        .min()
        .map(|name| {
            format!(
                "the table is format v1 and has a reference expiration would not honour \
                 ({name:?}); upgrading the table to format v2 makes it visible"
            )
        })
}

/// Why this table's partition values cannot be read back, if they cannot.
///
/// Avro allows only letters, digits and underscores in a name, so Java writes a
/// partition field called `user.id_bucket` as `user_x2Eid_bucket`. `iceberg`
/// 0.11.0 looks the original up, does not find it, and returns null for every
/// value in a v1 or v2 manifest. Writing those entries back would make the nulls
/// permanent, and every reader would prune the files. Fixed upstream after
/// 0.11.0 (apache/iceberg-rust#3566, merged 2026-12-14).
///
/// On v3 the same lookup is an error instead, which [`unreadable_reason`]
/// covers.
pub fn misread_partitions(metadata: &iceberg::spec::TableMetadata) -> Option<String> {
    metadata
        .partition_specs_iter()
        .flat_map(|spec| spec.fields())
        .find(|field| !is_avro_name(&field.name))
        .map(|field| {
            format!(
                "partition field {:?} is not a valid Avro name, and iceberg 0.11.0 reads its \
                 values back as null",
                field.name
            )
        })
}

/// Java's `AvroSchemaUtil.validAvroName`.
fn is_avro_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_')
}

/// Why a scan of this table misses deletes that apply, if it does.
///
/// An equality delete stored under an unpartitioned spec applies to the whole
/// table, and a spec whose every field is `void` is unpartitioned — what a v1
/// table is left with when its partitioning is dropped. `iceberg` 0.11.0 counts
/// only a spec with no fields, so such a delete is not applied to files under
/// any other spec, and compacting those would bring its rows back. Fixed
/// upstream after 0.11.0 (apache/iceberg-rust#3449, merged 2026-12-10).
///
/// Reads the manifest list, and only for a table that has such a spec. The list
/// does not say which kind of delete a manifest holds, so a table with only
/// positional ones there is refused as well.
pub async fn missed_deletes(table: &iceberg::table::Table) -> crate::error::Result<Option<String>> {
    let metadata = table.metadata();
    let all_void: Vec<i32> = metadata
        .partition_specs_iter()
        .filter(|spec| spec.is_unpartitioned() && !spec.fields().is_empty())
        .map(|spec| spec.spec_id())
        .collect();
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(None);
    };
    if all_void.is_empty() || metadata.partition_specs_iter().len() < 2 {
        return Ok(None);
    }
    let list = crate::catalog::read::manifest_list(table, snapshot).await?;
    let hidden = list.entries().iter().find(|m| {
        m.content == iceberg::spec::ManifestContentType::Deletes
            && all_void.contains(&m.partition_spec_id)
    });
    Ok(hidden.map(|manifest| {
        format!(
            "delete files are stored under partition spec {}, whose every field is void; they \
             apply to the whole table and iceberg 0.11.0 does not apply them to files under \
             another spec",
            manifest.partition_spec_id
        )
    }))
}

/// Why this table's files and snapshots must be kept, if they must.
///
/// `gc.enabled = false` is how a table's owner says that another table may read
/// the same files — a snapshot or a clone made without copying data — so a file
/// this table no longer names may still be live. Iceberg's own actions refuse
/// both snapshot expiration and orphan removal on such a table.
///
/// Anything but `true` counts as off, which is how Java reads the property and
/// the side to err on: a typo in a safety switch must not switch it off.
pub fn gc_disabled_reason(metadata: &iceberg::spec::TableMetadata) -> Option<String> {
    let value = metadata.properties().get("gc.enabled")?;
    (!value.trim().eq_ignore_ascii_case("true")).then(|| {
        format!(
            "the table sets gc.enabled = {value:?}, which says another table may use its \
             files; nothing it no longer references may be expired or deleted"
        )
    })
}

/// Why Bergman cannot read this table's manifests, if it cannot.
///
/// Either the table is **encrypted**, or it is a v3 table whose partition names
/// fail the read ([`misread_partitions`]). A table declaring `encryption.key-id`
/// has its data files, manifests *and manifest lists* encrypted. Upstream
/// decrypts only with a key-management client, and Bergman configures none.
///
/// This refusal is about legibility, not safety: every manifest walk is
/// all-or-nothing, so an unreadable manifest already aborts the operation.
/// Without the check that shows up as an opaque Avro parse failure every cycle.
pub fn unreadable_reason(metadata: &iceberg::spec::TableMetadata) -> Option<String> {
    let declares_key = metadata
        .properties()
        .get("encryption.key-id")
        .is_some_and(|v| !v.trim().is_empty());

    if declares_key || metadata.encryption_keys_iter().len() > 0 {
        return Some(
            "the table uses Iceberg native encryption (encryption.key-id), so its manifests \
             and manifest lists are encrypted and Bergman cannot read them; only operations \
             that need no manifest can run"
                .to_string(),
        );
    }
    if metadata.format_version() >= iceberg::spec::FormatVersion::V3 {
        return misread_partitions(metadata);
    }
    None
}

/// Snapshot and history condition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SnapshotHealth {
    /// How many snapshots the table retains.
    pub count: usize,
    /// The current snapshot, if the table has ever been written to.
    pub current_snapshot_id: Option<i64>,
    /// Age of the oldest retained snapshot.
    #[serde(with = "humantime_serde::option")]
    pub oldest_age: Option<Duration>,
    /// How many branches and tags the table has, `main` included.
    ///
    /// Each carries its own retention, and a snapshot one of them reaches never
    /// expires however old it is, which is the usual answer to "why did nothing
    /// expire?".
    pub refs: usize,
    /// How many entries the metadata log holds (previous `metadata.json`
    /// files), which grows on every commit and is cleaned separately.
    pub metadata_log_count: usize,
}

/// Manifest condition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ManifestHealth {
    /// Manifests referenced by the current snapshot.
    pub count: usize,
    /// Total size of those manifests.
    pub bytes: u64,
    /// How many are below the target size.
    ///
    /// Fragmented manifests slow down every query's planning phase, and the fix
    /// is pure metadata — which makes it the cheapest real win available.
    pub undersized_count: usize,
    /// How many carry delete-file entries rather than data-file entries.
    pub delete_manifest_count: usize,
}

/// Data and delete file condition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FileHealth {
    /// Live data files.
    pub data_file_count: usize,
    /// Their total size.
    pub data_bytes: u64,
    /// Their total row count.
    pub record_count: u64,
    /// Live positional delete files.
    pub position_delete_count: usize,
    /// Live equality delete files.
    ///
    /// Tracked separately because they cost far more to apply: a positional
    /// delete names a row by file and offset, while an equality delete must be
    /// joined against the data. A table with many of these is the case that
    /// makes Spark run out of memory.
    pub equality_delete_count: usize,
    /// Total size of all delete files.
    pub delete_bytes: u64,
    /// Rows named by delete files.
    ///
    /// An upper bound on rows actually removed, not an exact count: the same
    /// row may be named by more than one delete file, and Iceberg's metadata
    /// does not say whether it was.
    pub delete_record_count: u64,
    /// Sizes of live data files, ascending — the input to every percentile.
    pub file_sizes: Vec<u64>,
}

impl FileHealth {
    /// Fraction of live data files smaller than `threshold`.
    ///
    /// Returns 0 for an empty table: there is nothing to compact, and a ratio
    /// of `NaN` would compare false against every trigger and silently do the
    /// right thing for the wrong reason.
    pub fn small_file_ratio(&self, threshold: u64) -> f64 {
        if self.file_sizes.is_empty() {
            return 0.0;
        }
        let small = self.file_sizes.iter().filter(|&&s| s < threshold).count();
        small as f64 / self.file_sizes.len() as f64
    }

    /// How many live data files are smaller than `threshold`.
    pub fn small_file_count(&self, threshold: u64) -> usize {
        self.file_sizes.iter().filter(|&&s| s < threshold).count()
    }

    /// Rows named by delete files, as a fraction of live rows.
    pub fn delete_ratio(&self) -> f64 {
        if self.record_count == 0 {
            return 0.0;
        }
        self.delete_record_count as f64 / self.record_count as f64
    }

    /// Mean live data file size.
    pub fn average_file_size(&self) -> u64 {
        if self.data_file_count == 0 {
            return 0;
        }
        self.data_bytes / self.data_file_count as u64
    }

    /// The size at the given percentile of live data files.
    ///
    /// `file_sizes` is kept sorted by the analyzer, so this is a lookup. The
    /// percentile is nearest-rank, which needs no interpolation and therefore
    /// always returns a size some file actually has — the right property for a
    /// number an operator will compare against a target file size.
    pub fn percentile(&self, p: f64) -> u64 {
        if self.file_sizes.is_empty() {
            return 0;
        }
        let p = p.clamp(0.0, 1.0);
        let rank = (p * (self.file_sizes.len() - 1) as f64).round() as usize;
        self.file_sizes[rank]
    }
}

impl TableHealth {
    /// Whether the table has ever been written to.
    ///
    /// An empty table is not unhealthy, it is empty — and every operation
    /// should decline rather than fail on it.
    pub fn is_empty(&self) -> bool {
        self.snapshots.current_snapshot_id.is_none()
    }

    /// A one-line summary, for the table view.
    pub fn summary(&self) -> String {
        if self.is_empty() {
            return "empty".to_string();
        }
        format!(
            "{} files / {} / {} snapshots / {} manifests",
            self.files.data_file_count,
            crate::util::human_bytes(self.files.data_bytes),
            self.snapshots.count,
            self.manifests.count,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(sizes: &[u64], records: u64, deletes: u64) -> FileHealth {
        let mut file_sizes = sizes.to_vec();
        file_sizes.sort_unstable();
        FileHealth {
            data_file_count: sizes.len(),
            data_bytes: sizes.iter().sum(),
            record_count: records,
            delete_record_count: deletes,
            file_sizes,
            ..Default::default()
        }
    }

    #[test]
    fn empty_tables_have_no_ratios_rather_than_nan() {
        // A NaN ratio compares false against every threshold, so the table
        // would be skipped for a reason nobody could see in the output.
        let empty = FileHealth::default();
        assert_eq!(empty.small_file_ratio(1000), 0.0);
        assert_eq!(empty.delete_ratio(), 0.0);
        assert_eq!(empty.average_file_size(), 0);
        assert_eq!(empty.percentile(0.5), 0);
    }

    #[test]
    fn small_file_ratio_counts_strictly_below_the_threshold() {
        let h = health(&[100, 100, 100, 1000], 0, 0);
        assert_eq!(h.small_file_ratio(1000), 0.75);
        assert_eq!(h.small_file_count(1000), 3);
        // A file exactly at target is not small; otherwise a perfectly
        // compacted table would compact itself forever.
        assert_eq!(h.small_file_ratio(100), 0.0);
    }

    #[test]
    fn delete_ratio_is_deletes_over_live_rows() {
        let h = health(&[100], 1000, 250);
        assert_eq!(h.delete_ratio(), 0.25);
    }

    #[test]
    fn percentile_returns_a_size_a_file_actually_has() {
        let h = health(&[10, 20, 30, 40, 50], 0, 0);
        assert_eq!(h.percentile(0.0), 10);
        assert_eq!(h.percentile(0.5), 30);
        assert_eq!(h.percentile(1.0), 50);
        // Out-of-range percentiles clamp rather than panic on the index.
        assert_eq!(h.percentile(1.5), 50);
        assert_eq!(h.percentile(-0.5), 10);
    }
}

#[cfg(test)]
mod readability_tests {
    use std::collections::HashMap;

    use iceberg::spec::{
        FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, TableMetadataBuilder, Type,
        UnboundPartitionSpec,
    };

    use super::*;

    fn metadata(properties: HashMap<String, String>) -> iceberg::spec::TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "file:///tmp/t".to_string(),
            FormatVersion::V2,
            properties,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn an_ordinary_table_is_readable() {
        // The control. Without it, the test below passes just as happily
        // against a detector that refuses everything — which is the failure
        // mode a guarded-only test has, and the reason the orphan suite is
        // written in pairs.
        assert!(unreadable_reason(&metadata(HashMap::new())).is_none());

        // And a table that merely mentions encryption in an unrelated property
        // is still readable: the check must key on the spec's own property, not
        // on a substring.
        let mut properties = HashMap::new();
        properties.insert("comment".into(), "encryption.key-id is not set".into());
        assert!(unreadable_reason(&metadata(properties)).is_none());
    }

    #[test]
    fn a_table_declaring_an_encryption_key_is_refused_by_name() {
        let mut properties = HashMap::new();
        properties.insert("encryption.key-id".into(), "kms-key-1".into());

        let reason = unreadable_reason(&metadata(properties)).expect("must be refused");
        assert!(
            reason.contains("encryption.key-id"),
            "the reason must name what to look at: {reason}"
        );
    }

    #[test]
    fn an_empty_encryption_key_is_not_a_declaration() {
        // A property set to the empty string is a configuration mistake, not an
        // encrypted table. Refusing it would take a readable table out of
        // maintenance for a typo.
        let mut properties = HashMap::new();
        properties.insert("encryption.key-id".into(), "   ".into());
        assert!(unreadable_reason(&metadata(properties)).is_none());
    }
}
