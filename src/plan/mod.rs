//! Plans: what maintenance would do, decided before anything is done.
//!
//! Planning is pure. It reads metadata, compares it against a resolved policy,
//! and produces a description — no file is written, no snapshot is committed,
//! nothing is deleted. `bergman plan` and `bergman run` build the identical
//! plan through this code; `run` then executes it. That is the auditability
//! contract: what you were shown is what happens.
//!
//! Every operation carries the *reason* it was planned — the measurement that
//! crossed the threshold, and the threshold it crossed. An operation an
//! operator cannot interrogate is an operation they cannot trust with their
//! data.

mod planner;
mod report;
mod why;

pub(crate) use planner::{Evaluation, evaluate};
pub use planner::{PlanContext, plan_table};
pub use report::{Changes, OperationOutcome, OperationResult, RunReport, TableOutcome};
pub use why::{Evidence, Explanation, Measure, TableWhy, Verdict};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::health::TableHealth;
use crate::policy::{EffectivePolicy, TableRef};

/// A complete maintenance plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaintenancePlan {
    /// When the plan was built. Every table plan is relative to the table state
    /// at this moment, and the world moves on afterwards — which is why
    /// execution re-validates rather than trusting the plan (see
    /// [`crate::ops`]).
    pub generated_at: DateTime<Utc>,
    /// Tables with something to do.
    pub tables: Vec<TablePlan>,
    /// Tables examined and found healthy, or excluded.
    pub uneventful: Vec<Uneventful>,
    /// What could not be examined, and why.
    #[serde(default)]
    pub unexamined: Vec<Unexamined>,
    /// Tables the byte budget could not cover this cycle.
    ///
    /// Carried on the plan rather than logged and forgotten: a run that quietly
    /// maintained a subset would look exactly like one that maintained
    /// everything.
    #[serde(default)]
    pub deferred: Vec<TableRef>,
}

/// A table with nothing to do, and why.
///
/// Reported rather than dropped: "my rule does not match what I thought" and
/// "this table is fine" look identical in a plan that lists only work.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Uneventful {
    /// Which table.
    pub table: TableRef,
    /// Why nothing is planned for it.
    pub reason: UneventfulReason,
}

/// Something in a catalog that could not be looked at: a table, a namespace, or
/// the catalog itself.
///
/// One of these does not stop a cycle — the rest is maintained — and it does
/// make the run need attention, because a table nobody can read is a table
/// nobody is maintaining.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unexamined {
    /// The catalog.
    pub catalog: String,
    /// The namespace; empty when the catalog could not be listed at all.
    pub namespace: Vec<String>,
    /// The table; absent when the namespace could not be listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// What went wrong.
    pub error: String,
}

impl Unexamined {
    /// A table that could not be read.
    pub fn table(table: &TableRef, error: impl std::fmt::Display) -> Self {
        Self {
            catalog: table.catalog.clone(),
            namespace: table.namespace.clone(),
            table: Some(table.name.clone()),
            error: error.to_string(),
        }
    }

    /// Whether `table` is this, or inside it.
    pub fn covers(&self, table: &TableRef) -> bool {
        table.catalog == self.catalog
            && match &self.table {
                Some(name) => table.namespace == self.namespace && table.name == *name,
                None => table.namespace.starts_with(&self.namespace),
            }
    }
}

impl std::fmt::Display for Unexamined {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.catalog)?;
        for part in self.namespace.iter().chain(&self.table) {
            write!(f, ".{part}")?;
        }
        Ok(())
    }
}

/// The condition of a catalog's tables, as `bergman inspect` reports it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Inspection {
    /// Every table examined, in table order.
    pub tables: Vec<TableHealth>,
    /// What could not be examined, and why.
    pub unexamined: Vec<Unexamined>,
}

/// Why a table has no work planned.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "kebab-case")]
pub enum UneventfulReason {
    /// No rule matched it.
    Unmatched,
    /// A rule matched and excluded it.
    Skipped {
        /// The pattern that excluded it.
        pattern: String,
    },
    /// Policy matched, but no trigger fired.
    Healthy,
    /// Compaction is due, and every partition it is due for is still being
    /// written. A table that never pauses for `min_file_age` stays here.
    Settling,
    /// The table has never been written to.
    Empty,
}

/// What maintenance would do to one table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TablePlan {
    /// Which table.
    pub table: TableRef,
    /// Its measured condition.
    pub health: TableHealth,
    /// The policy in force, with each value's provenance.
    pub policy: Box<EffectivePolicy>,
    /// The operations to perform, in execution order.
    pub operations: Vec<Operation>,
    /// Work policy asked for that this table cannot receive, and why.
    ///
    /// An operation the policy enabled but the table's own shape forbids — a v3
    /// table's row lineage, a partition under a superseded spec — would
    /// otherwise read as "healthy". A note is not a failure: the table is fine,
    /// some of the configured maintenance simply does not apply to it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl TablePlan {
    /// Whether this entry describes work rather than only an explanation.
    pub fn has_work(&self) -> bool {
        !self.operations.is_empty()
    }

    /// This entry in a run report, with what its operations came to.
    pub(crate) fn outcome(&self, operations: Vec<OperationOutcome>) -> TableOutcome {
        TableOutcome {
            table: self.table.clone(),
            matched_rule: self.policy.matched_rule.clone(),
            operations,
            notes: self.notes.clone(),
        }
    }
}

/// One maintenance operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Operation {
    /// What kind of work this is.
    pub kind: OperationKind,
    /// Why it was planned: the measurement, and the threshold it crossed.
    pub reason: String,
    /// The partitions this operation acts on, where it is partition-grained.
    ///
    /// Carried on the plan rather than recomputed at execution time, so that
    /// `run` acts on exactly what `plan` displayed. Empty for table-wide
    /// operations.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<Target>,
    /// Whether a rewrite takes every file of its targets rather than the ones
    /// whose size or deletes call for it (see [`PlanContext::rewrite_all`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rewrite_all: bool,
    /// What it is expected to change.
    pub estimate: Estimate,
}

/// One partition a rewrite acts on, and what that costs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Target {
    /// Which partition.
    pub partition: crate::health::PartitionKey,
    /// Files the rewrite reads there.
    pub input_files: usize,
    /// Their size.
    pub input_bytes: u64,
    /// Files it leaves.
    pub output_files: usize,
}

/// The kinds of maintenance Bergman performs.
///
/// Order matters and is enforced per table per cycle: compacting first lets
/// expiration reclaim the superseded small files, and expiring before the
/// orphan scan shrinks the reachable set legitimately rather than leaving
/// garbage that the scanner would have to be trusted to delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OperationKind {
    /// Rewrite small files and apply delete files.
    Compact,
    /// Coalesce fragmented manifests.
    RewriteManifests,
    /// Remove snapshots beyond their retention.
    ExpireSnapshots,
    /// Delete files no retained snapshot references.
    RemoveOrphans,
}

impl OperationKind {
    /// Whether this operation reads and writes **data** files.
    ///
    /// What `limits.max_rewrite_bytes_per_run` bounds, and only compaction
    /// does: manifest rewriting re-packs the same entries into fewer Avro
    /// files, expiration edits metadata, orphan removal commits nothing.
    /// See [`MaintenancePlan::apply_budget`] for why that distinction matters.
    pub fn reads_data_files(&self) -> bool {
        matches!(self, Self::Compact)
    }

    /// The operation's name, as it appears in output and audit records.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::RewriteManifests => "rewrite-manifests",
            Self::ExpireSnapshots => "expire-snapshots",
            Self::RemoveOrphans => "remove-orphans",
        }
    }
}

impl std::fmt::Display for OperationKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What an operation is expected to change.
///
/// Estimates, and named as such. Exact figures for a rewrite are not knowable
/// without reading the data, and a plan that presented a guess as a measurement
/// would be worse than one that admitted the difference.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Estimate {
    /// Files the operation reads or removes.
    pub input_files: usize,
    /// Bytes it reads or reclaims.
    pub input_bytes: u64,
    /// Files it produces.
    pub output_files: usize,
    /// Snapshots it removes.
    pub snapshots_removed: usize,
}

impl MaintenancePlan {
    /// Total operations across every table.
    pub fn operation_count(&self) -> usize {
        self.tables.iter().map(|t| t.operations.len()).sum()
    }

    /// Bytes of **data** every planned rewrite would read.
    ///
    /// The figure `limits.max_rewrite_bytes_per_run` bounds, so it counts the
    /// same operations that budget charges — see
    /// [`OperationKind::reads_data_files`]. A manifest rewrite's Avro bytes are
    /// on its own estimate, where they belong, and not in this total, where
    /// they would make a metadata-only cycle look like a data rewrite.
    pub fn total_input_bytes(&self) -> u64 {
        self.tables
            .iter()
            .flat_map(|t| &t.operations)
            .filter(|op| op.kind.reads_data_files())
            .map(|op| op.estimate.input_bytes)
            .sum()
    }

    /// Whether this plan would do anything.
    ///
    /// Operations, not entries. A table can appear in `tables` carrying only a
    /// note — work its policy asked for that it cannot receive — and that is an
    /// explanation rather than a plan.
    pub fn is_empty(&self) -> bool {
        self.operation_count() == 0
    }

    /// Explanations attached to tables, with no work planned for them.
    ///
    /// Separate from [`Self::is_empty`] because a cycle that will do nothing and
    /// a cycle that will do nothing *for a reason worth reading* are different
    /// answers, and only one of them wants an operator's attention.
    pub fn notes(&self) -> impl Iterator<Item = (&TableRef, &str)> {
        self.tables
            .iter()
            .flat_map(|t| t.notes.iter().map(move |note| (&t.table, note.as_str())))
    }

    /// Keep only the operations of these kinds, dropping the rest.
    ///
    /// For the operator who needs one thing done now — "reclaim storage
    /// tonight, rewrite nothing" — without editing a policy file and putting it
    /// back afterwards. `bergman run --only remove-orphans` is this method.
    ///
    /// **Any subset is safe**, which is why this can be a filter rather than a
    /// separate planning mode: per-table ordering is a correctness property and
    /// filtering preserves relative order, while dropping compaction only means
    /// expiration reclaims less and dropping expiration only means the orphan
    /// scan sees a *larger* reachable set.
    ///
    /// Tables left with no operations keep their notes and stay in the plan, as
    /// in [`Self::apply_budget`].
    pub fn retain_operations(&mut self, kinds: &[OperationKind]) {
        // The budget holds back rewrites, and nothing else is waiting for it.
        if !kinds.iter().any(OperationKind::reads_data_files) {
            self.deferred.clear();
        }
        for table in &mut self.tables {
            table.operations.retain(|op| kinds.contains(&op.kind));
        }
        self.tables
            .retain(|table| !table.operations.is_empty() || !table.notes.is_empty());
    }

    /// Apply a global byte budget, deferring the rewrites that do not fit.
    ///
    /// Tables are ordered most-fragmented-first, and what does not fit is
    /// returned rather than dropped.
    ///
    /// **Partition by partition**, because that is what a rewrite commits: a table
    /// larger than the budget is worked through over several cycles. A single
    /// partition larger than the budget cannot be, and its note says so.
    ///
    /// **Charged only to the operations that read data files.** Deferring the
    /// whole table would let its manifests and history grow *because* it was too
    /// fragmented to compact. See [`OperationKind::reads_data_files`].
    pub fn apply_budget(&mut self, max_bytes: u64) -> Vec<TableRef> {
        // Most-fragmented first. Small files are the metric because they are
        // what a rewrite actually fixes; a large table already at target size
        // gains nothing from being first.
        self.tables.sort_by(|a, b| {
            fragmentation_score(b)
                .partial_cmp(&fragmentation_score(a))
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        let mut spent = 0u64;
        let mut deferred = Vec::new();
        let mut kept = Vec::with_capacity(self.tables.len());

        for mut table in std::mem::take(&mut self.tables) {
            let mut waiting = 0;
            let mut total = 0;
            let mut oversized = Vec::new();
            table.operations.retain_mut(|op| {
                if !op.kind.reads_data_files() || op.targets.is_empty() {
                    return true;
                }
                total += op.targets.len();
                op.targets.retain(|target| {
                    let fits = spent.saturating_add(target.input_bytes) <= max_bytes;
                    if fits {
                        spent += target.input_bytes;
                    } else if target.input_bytes > max_bytes {
                        oversized.push(target.clone());
                    } else {
                        waiting += 1;
                    }
                    fits
                });
                op.estimate = Estimate {
                    input_files: op.targets.iter().map(|t| t.input_files).sum(),
                    input_bytes: op.targets.iter().map(|t| t.input_bytes).sum(),
                    output_files: op.targets.iter().map(|t| t.output_files).sum(),
                    ..op.estimate
                };
                !op.targets.is_empty()
            });

            // Never silent, even when the table stays in the plan: an operator
            // reading the run report has to be able to tell "compacted" from
            // "partly compacted, the rest is waiting".
            if waiting > 0 {
                table.notes.push(format!(
                    "compaction of {waiting} of {total} partitions deferred to a later cycle: \
                     limits.max_rewrite_bytes_per_run is spent"
                ));
            }
            if let Some(first) = oversized.first() {
                table.notes.push(format!(
                    "{} of {total} partitions can never be compacted: partition {} alone would \
                     read {}, and limits.max_rewrite_bytes_per_run is {}",
                    oversized.len(),
                    first.partition,
                    crate::util::human_bytes(first.input_bytes),
                    crate::util::human_bytes(max_bytes),
                ));
            }
            if waiting > 0 || !oversized.is_empty() {
                deferred.push(table.table.clone());
            }

            // A table left with nothing to do still carries its notes, and they
            // are the reason it is worth keeping in the plan.
            if !table.operations.is_empty() || !table.notes.is_empty() {
                kept.push(table);
            }
        }

        self.tables = kept;
        deferred
    }
}

/// How much a table would gain from a rewrite.
///
/// Small-file ratio weighted by file count: a table with 10 000 small files
/// matters more than one with 5, and both matter more than one with none.
fn fragmentation_score(plan: &TablePlan) -> f64 {
    let threshold = plan.policy.compaction.small_file_threshold();
    let small = plan.health.files.small_file_count(threshold) as f64;
    let ratio = plan.health.files.small_file_ratio(threshold);
    small * ratio
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::{FileHealth, ManifestHealth, SnapshotHealth, TableHealth};

    fn target(value: &str, input_bytes: u64) -> Target {
        Target {
            partition: crate::health::PartitionKey {
                spec_id: 0,
                value: value.into(),
            },
            input_files: 1,
            input_bytes,
            output_files: 1,
        }
    }

    fn plan_with(name: &str, ops: Vec<(OperationKind, u64)>) -> TablePlan {
        let table = TableRef::new("prod", ["db"], name);
        let policy = crate::policy::Policy::compile(
            &crate::policy::Config::from_toml("[[rules]]\nmatch = \"prod.**\"\n").unwrap(),
        )
        .unwrap();
        let crate::policy::Decision::Maintain(effective) =
            policy.decide(&table, &crate::policy::TableFacts::unknown())
        else {
            panic!("expected the table to be maintained");
        };

        TablePlan {
            table: table.clone(),
            health: TableHealth {
                table,
                format_version: iceberg::spec::FormatVersion::V2,
                write_format: None,
                location: "s3://b/wh/db/t".into(),
                current_spec_id: 0,
                snapshots: SnapshotHealth::default(),
                manifests: ManifestHealth::default(),
                files: FileHealth::default(),
                partitions: Vec::new(),
                unreadable: None,
                misread_partitions: None,
                missed_deletes: None,
                gc_disabled: None,
                hidden_refs: None,
            },
            policy: effective,
            operations: ops
                .into_iter()
                .map(|(kind, input_bytes)| Operation {
                    kind,
                    reason: "test".into(),
                    targets: if kind == OperationKind::Compact {
                        vec![target("only", input_bytes)]
                    } else {
                        Vec::new()
                    },
                    rewrite_all: false,
                    estimate: Estimate {
                        input_bytes,
                        ..Default::default()
                    },
                })
                .collect(),
            notes: Vec::new(),
        }
    }

    #[test]
    fn a_spent_budget_defers_the_rewrite_and_keeps_the_metadata_work() {
        // The failure this exists to prevent: a table too fragmented to fit the
        // budget would also stop expiring snapshots, so it would grow history
        // without bound *because* it needed compaction. A byte ceiling bounds
        // the cost of rewriting data; it is not a reason to stop reading
        // metadata.
        let mut plan = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![plan_with(
                "t",
                vec![
                    (OperationKind::Compact, 1_000),
                    (OperationKind::ExpireSnapshots, 0),
                ],
            )],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };

        let deferred = plan.apply_budget(10);

        assert_eq!(deferred.len(), 1, "the deferral must be reported");
        let kept = &plan.tables[0];
        assert_eq!(
            kept.operations.iter().map(|op| op.kind).collect::<Vec<_>>(),
            vec![OperationKind::ExpireSnapshots],
            "metadata-only work is not charged against a rewrite budget"
        );
        assert!(
            kept.notes[0].contains("can never be compacted"),
            "one partition over the whole budget is not merely waiting: {:?}",
            kept.notes
        );
    }

    #[test]
    fn a_table_larger_than_the_budget_is_worked_through_partition_by_partition() {
        // Charged as one piece it would be deferred every cycle, forever.
        let mut table = plan_with("t", vec![(OperationKind::Compact, 0)]);
        table.operations[0].targets = vec![target("a", 60), target("b", 60), target("c", 30)];
        let mut plan = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![table],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };

        let deferred = plan.apply_budget(100);

        assert_eq!(deferred.len(), 1);
        let op = &plan.tables[0].operations[0];
        assert_eq!(op.targets.len(), 2, "`a` and `c` fit; `b` waits");
        assert_eq!(op.estimate.input_bytes, 90, "the estimate is what will run");
        let notes = &plan.tables[0].notes;
        assert!(notes[0].contains("1 of 3 partitions deferred"), "{notes:?}");
    }

    #[test]
    fn naming_operations_keeps_those_and_their_order() {
        // `bergman run --only remove-orphans`. Per-table ordering is a
        // correctness property, so a filter must preserve relative order rather
        // than reorder what survives.
        let mut plan = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![plan_with(
                "t",
                vec![
                    (OperationKind::Compact, 1_000),
                    (OperationKind::ExpireSnapshots, 0),
                    (OperationKind::RemoveOrphans, 0),
                ],
            )],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };

        plan.retain_operations(&[OperationKind::RemoveOrphans, OperationKind::Compact]);

        assert_eq!(
            plan.tables[0]
                .operations
                .iter()
                .map(|op| op.kind)
                .collect::<Vec<_>>(),
            vec![OperationKind::Compact, OperationKind::RemoveOrphans],
        );
    }

    #[test]
    fn a_table_filtered_down_to_nothing_leaves_the_plan_unless_it_explains_something() {
        // Same rule the byte budget follows: an entry carrying only a note is
        // an explanation, and explanations are worth keeping.
        let mut bare = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![plan_with("t", vec![(OperationKind::Compact, 1_000)])],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };
        bare.retain_operations(&[OperationKind::ExpireSnapshots]);
        assert!(bare.tables.is_empty());
        assert!(bare.is_empty());

        let mut annotated = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![plan_with("t", vec![(OperationKind::Compact, 1_000)])],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };
        annotated.tables[0]
            .notes
            .push("compaction cannot run: format v3".into());
        annotated.retain_operations(&[OperationKind::ExpireSnapshots]);

        assert_eq!(annotated.tables.len(), 1);
        assert!(!annotated.tables[0].has_work());
        assert_eq!(annotated.notes().count(), 1);
    }

    #[test]
    fn a_manifest_rewrite_is_not_charged_to_a_data_rewrite_budget() {
        // Re-packing manifest entries reads and writes only Avro metadata, and
        // it is the cheapest real win Iceberg maintenance has. Charging its
        // bytes against `max_rewrite_bytes_per_run` would let one fragmented
        // table's compaction stop every other table's manifests coalescing —
        // so a table too fragmented to compact would also start planning
        // slowly, *because* it needed compacting.
        let mut plan = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![plan_with(
                "t",
                vec![
                    (OperationKind::Compact, 1_000),
                    (OperationKind::RewriteManifests, 8_000_000),
                ],
            )],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };

        // A budget large enough for the rewrite and far too small for the
        // manifests' byte figure.
        let deferred = plan.apply_budget(2_000);

        assert!(deferred.is_empty(), "nothing should have been deferred");
        assert_eq!(
            plan.tables[0]
                .operations
                .iter()
                .map(|op| op.kind)
                .collect::<Vec<_>>(),
            vec![OperationKind::Compact, OperationKind::RewriteManifests],
        );
        assert_eq!(
            plan.total_input_bytes(),
            1_000,
            "only data-plane bytes count toward the rewrite total"
        );
    }

    #[test]
    fn a_budget_that_covers_everything_defers_nothing() {
        let mut plan = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![plan_with("t", vec![(OperationKind::Compact, 1_000)])],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };

        assert!(plan.apply_budget(10_000).is_empty());
        assert_eq!(plan.tables[0].operations.len(), 1);
        assert!(plan.tables[0].notes.is_empty());
    }

    #[test]
    fn the_budget_is_spent_across_tables_most_fragmented_first() {
        let mut plan = MaintenancePlan {
            generated_at: Utc::now(),
            tables: vec![
                plan_with("a", vec![(OperationKind::Compact, 100)]),
                plan_with("b", vec![(OperationKind::Compact, 100)]),
                plan_with("c", vec![(OperationKind::Compact, 100)]),
            ],
            uneventful: Vec::new(),
            unexamined: Vec::new(),
            deferred: Vec::new(),
        };

        // Two fit, the third does not — and the third is still in the plan,
        // carrying the note that says why nothing happened to it.
        let deferred = plan.apply_budget(250);
        assert_eq!(deferred.len(), 1);
        assert_eq!(plan.tables.iter().filter(|t| t.has_work()).count(), 2);
    }

    #[test]
    fn operations_order_compact_before_cleanup() {
        // The ordering is a correctness property, not a preference: compacting
        // first is what lets expiration reclaim the files compaction
        // superseded.
        let mut kinds = vec![
            OperationKind::RemoveOrphans,
            OperationKind::ExpireSnapshots,
            OperationKind::Compact,
            OperationKind::RewriteManifests,
        ];
        kinds.sort();
        assert_eq!(
            kinds,
            vec![
                OperationKind::Compact,
                OperationKind::RewriteManifests,
                OperationKind::ExpireSnapshots,
                OperationKind::RemoveOrphans,
            ]
        );
    }
}
