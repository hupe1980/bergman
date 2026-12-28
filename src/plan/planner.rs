//! Turning a policy plus a health report into a list of operations.
//!
//! Every decision here is a comparison between something measured and
//! something configured, and every operation records both. There is no
//! heuristic that cannot be printed.

use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::health::{Eligible, PartitionHealth, TableHealth};
use crate::plan::{
    Estimate, Evidence, Explanation, Measure, Operation, OperationKind, TablePlan, TableWhy,
    Target, Verdict,
};
use crate::policy::{EffectiveCompaction, EffectivePolicy, OrphanMode, Provenance, TableRef};
use crate::util::{human_bytes, human_duration, human_ratio};

/// What the caller knows about a table beyond its metadata.
///
/// Orphan removal needs the most here, because it is the one
/// operation whose cost cannot be judged from metadata: the only way to know
/// whether a table has orphans is to list its whole location.
#[derive(Debug, Clone, Copy, Default)]
pub struct PlanContext {
    /// When this process last scanned the table for orphans, if it has.
    ///
    /// Deliberately per-process rather than persisted. A one-shot `bergman run`
    /// *is* the schedule — the cron entry that invoked it already decided the
    /// cadence — so it scans. A daemon on a five-minute cycle must not list
    /// every table's whole location every five minutes, and "since this process
    /// started" is exactly the right scope for that: losing it on restart costs
    /// one extra scan, which is harmless, and persisting it would mean state
    /// that has to survive a crash, which is the thing Bergman does not have.
    pub last_orphan_scan: Option<DateTime<Utc>>,
    /// Rewrite every data file of every settled partition, whatever its size.
    ///
    /// For a change no trigger can see: a new sort order or codec to apply to
    /// files already at target size, or files whose metadata has to be written
    /// again.
    pub rewrite_all: bool,
}

/// Plan one table.
///
/// Returns `None` when there is genuinely nothing to say — a table already
/// healthy under its policy, and nothing about its shape that stops the policy
/// applying. A plan with no operations but a note is still returned, because
/// "your compaction rule can never run against this table" is information an
/// operator needs and silence is not.
pub fn plan_table(
    health: &TableHealth,
    policy: &EffectivePolicy,
    context: PlanContext,
    now: DateTime<Utc>,
) -> Option<TablePlan> {
    evaluate(health, policy, context, now).into_plan(health, policy)
}

/// One table, judged once: what the plan does and why it does nothing else are
/// two readings of this.
pub(crate) struct Evaluation {
    findings: Vec<(OperationKind, Finding)>,
    /// Refusals, which `why` shows as verdicts instead.
    notes: Vec<String>,
    /// What no verdict says, and both readings carry.
    remarks: Vec<String>,
}

/// What evaluating one operation found.
struct Finding {
    partition: Option<String>,
    evidence: Vec<Evidence>,
    outcome: Result<Operation, Verdict>,
}

impl Finding {
    fn no(verdict: Verdict) -> Self {
        Self {
            partition: None,
            evidence: Vec::new(),
            outcome: Err(verdict),
        }
    }

    fn refused(reason: impl Into<String>) -> Self {
        Self::no(Verdict::Refused {
            reason: reason.into(),
        })
    }

    fn untriggered(reason: impl Into<String>) -> Self {
        Self::no(Verdict::NotTriggered {
            reason: reason.into(),
        })
    }

    fn disabled(setting: &str, from: &Provenance) -> Self {
        Self::no(Verdict::Disabled {
            setting: setting.into(),
            from: from.clone(),
        })
    }
}

impl Evaluation {
    pub(crate) fn into_plan(
        self,
        health: &TableHealth,
        policy: &EffectivePolicy,
    ) -> Option<TablePlan> {
        // `evaluate` lists the kinds in the order they must run in; see
        // `OperationKind`.
        let operations: Vec<Operation> = self
            .findings
            .into_iter()
            .filter_map(|(_, finding)| finding.outcome.ok())
            .collect();
        // The policy's own warnings are notes: a property that could not be
        // read matters just as much on a day with nothing else to do.
        let mut notes = self.notes;
        notes.extend(self.remarks);
        notes.extend(policy.warnings.iter().cloned());
        if operations.is_empty() && notes.is_empty() {
            return None;
        }
        Some(TablePlan {
            table: health.table.clone(),
            health: health.clone(),
            policy: Box::new(policy.clone()),
            operations,
            notes,
        })
    }

    pub(crate) fn into_why(self, table: &TableRef, policy: &EffectivePolicy) -> TableWhy {
        TableWhy {
            table: table.clone(),
            matched_rule: Some(policy.matched_rule.clone()),
            not_maintained: None,
            operations: self
                .findings
                .into_iter()
                .map(|(kind, finding)| Explanation {
                    kind,
                    partition: finding.partition,
                    evidence: finding.evidence,
                    verdict: match finding.outcome {
                        Ok(op) => Verdict::Planned { reason: op.reason },
                        Err(verdict) => verdict,
                    },
                })
                .collect(),
            notes: self
                .remarks
                .into_iter()
                .chain(policy.warnings.iter().cloned())
                .collect(),
        }
    }

    /// Say something no verdict does.
    pub(crate) fn note(&mut self, remark: String) {
        self.remarks.push(remark);
    }

    /// Whether this operation is planned.
    pub(crate) fn plans(&self, wanted: OperationKind) -> bool {
        self.findings
            .iter()
            .any(|(kind, finding)| *kind == wanted && finding.outcome.is_ok())
    }

    /// Whether compaction is due and held back only because every partition it
    /// is due for is still being written.
    pub(crate) fn is_settling(&self) -> bool {
        self.findings.iter().any(|(kind, finding)| {
            *kind == OperationKind::Compact
                && matches!(finding.outcome, Err(Verdict::Waiting { .. }))
        })
    }
}

/// Judge every operation for one table.
pub(crate) fn evaluate(
    health: &TableHealth,
    policy: &EffectivePolicy,
    context: PlanContext,
    now: DateTime<Utc>,
) -> Evaluation {
    let mut notes = Vec::new();

    let (compact, manifests, expire, orphans);
    if health.is_empty() && health.unreadable.is_none() {
        // A table with no snapshots has no data to compact, no manifests to
        // re-pack and no snapshots to expire — but it can still hold files: a
        // first write that died between staging its data and committing leaves
        // them under the table location with nothing to reference them, and
        // nothing but the orphan scanner will ever reclaim them.
        let never = || Finding::untriggered("the table has never been written to");
        (compact, manifests, expire) = (never(), never(), never());
        orphans = plan_orphan_removal(health, policy, context, now);
    } else if let Some(reason) = &health.unreadable {
        // A table whose manifests Bergman cannot read — today that means an
        // encrypted one ([`crate::health::unreadable_reason`]). Everything that
        // needs a manifest is refused here, by name and once, rather than
        // failing on an Avro parse error every cycle with `bergman plan` unable
        // to say why.
        //
        // Snapshot expiration is deliberately *not* refused: upstream's action
        // works from `metadata.json` alone, so a table nobody can otherwise
        // maintain still has its history bounded — which is the most common
        // Iceberg health problem there is. Its file-cleanup half does need
        // reachability, and `crate::ops::expire` skips exactly that half and
        // says so.
        notes.push(format!(
            "{reason}. Compaction, manifest rewriting and orphan removal are refused; \
             snapshot expiration still runs, metadata-only"
        ));
        let refused = || Finding::refused(reason.clone());
        (compact, manifests, orphans) = (refused(), refused(), refused());
        expire = plan_expiration(health, policy);
    } else {
        compact = plan_compaction(health, policy, context, now, &mut notes);
        manifests = plan_manifest_rewrite(health, policy);
        expire = plan_expiration(health, policy);
        orphans = plan_orphan_removal(health, policy, context, now);
    }

    // Said once, however many of the two operations it stops. A table with
    // neither enabled was never going to delete anything.
    if let Some(reason) = &health.gc_disabled
        && (policy.snapshots.enabled.value || policy.orphans.enabled.value)
    {
        notes.push(format!(
            "{reason}. Snapshot expiration and orphan removal are refused"
        ));
    }

    if let Some(reason) = policy
        .snapshots
        .unusable
        .as_ref()
        .or(health.hidden_refs.as_ref())
        && policy.snapshots.enabled.value
    {
        notes.push(format!("snapshot expiration is refused: {reason}"));
    }

    Evaluation {
        findings: vec![
            (OperationKind::Compact, compact),
            (OperationKind::RewriteManifests, manifests),
            (OperationKind::ExpireSnapshots, expire),
            (OperationKind::RemoveOrphans, orphans),
        ],
        notes,
        remarks: Vec::new(),
    }
}

/// One partition held against the compaction triggers.
struct Judged<'a> {
    partition: &'a PartitionHealth,
    evidence: Vec<Evidence>,
    /// What a rewrite of it would read.
    eligible: Eligible,
    output_files: usize,
    /// Why it should be rewritten, if it should.
    due: Option<String>,
    /// How near the nearest trigger is, 1 being there. Ranks the partitions
    /// that did not make it.
    nearness: f64,
}

fn judge<'a>(
    partition: &'a PartitionHealth,
    settings: &EffectiveCompaction,
    rewrite_all: bool,
) -> Judged<'a> {
    let small_threshold = settings.small_file_threshold();
    let large_threshold = settings.large_file_threshold();
    let target = settings.target_file_size.value;

    let small_files = partition.small_file_count(small_threshold);
    let small_ratio = partition.small_file_ratio(small_threshold);
    let delete_ratio = partition.delete_ratio();

    // Three independent reasons to rewrite, and they select different sets
    // of files. Size triggers read only the files whose size is the
    // problem; the delete trigger reads the whole partition, because a
    // partition-scoped delete can apply to a file of any size and the
    // manifests do not say which.
    let size_eligible = partition.size_eligible(small_threshold, large_threshold);

    let enough_small = small_ratio >= settings.small_file_ratio.value;
    let enough_input = size_eligible.count >= settings.min_input_files.value;
    let by_small_files = enough_small && enough_input;
    // No minimum count: one file that no reader can split is already a
    // problem, and splitting it is unambiguously worth a commit.
    let by_oversized = size_eligible.oversized > 0;
    let by_deletes =
        delete_ratio >= settings.delete_ratio.value && partition.delete_file_count() > 0;

    // What a rewrite of this partition would actually read — and it must be
    // a **superset** of what the executor will choose, or `bergman plan`
    // promises less than `bergman run` does and the cycle's byte budget is
    // charged for less than it spends.
    //
    // The executor reads a file when its size is a problem *or* a delete
    // applies to it, and it knows which files carry deletes because a
    // `FileScanTask` names them. The planner reads manifests, which record
    // delete files but not which data file each one covers — so it cannot
    // narrow, and must not pretend to.
    //
    // The condition is therefore "this partition has any delete file at
    // all", not "its delete ratio crossed the trigger": a partition holding
    // a few deletes below the ratio still has at-target files the executor
    // will rewrite.
    let eligible = if rewrite_all || partition.delete_file_count() > 0 {
        partition.all_eligible()
    } else {
        size_eligible
    };
    let output_files = partition.output_file_estimate(eligible, target);

    let due = if rewrite_all && !eligible.is_empty() {
        Some(format!(
            "every file, as asked: {} of them",
            partition.data_file_count
        ))
    } else if by_deletes {
        Some(format!(
            "{} of {} rows deleted ({} ≥ {}) across {} delete files",
            partition.delete_record_count,
            partition.record_count,
            human_ratio(delete_ratio),
            human_ratio(settings.delete_ratio.value),
            partition.delete_file_count(),
        ))
    } else if by_small_files && (by_oversized || output_files < eligible.count) {
        // Rewriting N files into N files spends I/O to achieve nothing. Without
        // the second half a table just below the target size would be rewritten
        // every cycle, forever.
        //
        // Not asked of the other two triggers, and for opposite reasons:
        // splitting an oversized file is *meant* to produce more files than it
        // consumed, and retiring a delete file is worth a commit however the
        // file count lands.
        Some(format!(
            "{small_files} of {} files below {} ({} ≥ {})",
            partition.data_file_count,
            human_bytes(small_threshold),
            human_ratio(small_ratio),
            human_ratio(settings.small_file_ratio.value),
        ))
    } else if by_oversized {
        Some(format!(
            "{} of {} files above {}, which no reader can split",
            size_eligible.oversized,
            partition.data_file_count,
            human_bytes(large_threshold),
        ))
    } else {
        None
    };

    let share = |measured: f64, needed: f64| {
        if needed > 0.0 {
            (measured / needed).min(1.0)
        } else {
            1.0
        }
    };
    let nearness = share(small_ratio, settings.small_file_ratio.value)
        .min(share(
            size_eligible.count as f64,
            settings.min_input_files.value as f64,
        ))
        .max(if partition.delete_file_count() > 0 {
            share(delete_ratio, settings.delete_ratio.value)
        } else {
            0.0
        });

    let largest = partition.file_sizes.last().copied().unwrap_or(0);
    let evidence = vec![
        Evidence {
            what: format!("files below {}", human_bytes(small_threshold)),
            measured: Measure::Ratio(small_ratio),
            needed: Measure::Ratio(settings.small_file_ratio.value),
            met: enough_small,
            setting: "compaction.trigger.small_file_ratio".into(),
            from: settings.small_file_ratio.from.clone(),
        },
        Evidence {
            what: "files a rewrite would read".into(),
            measured: Measure::Count(size_eligible.count as u64),
            needed: Measure::Count(settings.min_input_files.value as u64),
            met: enough_input,
            setting: "compaction.trigger.min_input_files".into(),
            from: settings.min_input_files.from.clone(),
        },
        Evidence {
            what: "largest file".into(),
            measured: Measure::Bytes(largest),
            needed: Measure::Bytes(large_threshold),
            met: by_oversized,
            setting: "compaction.trigger.max_file_size_ratio".into(),
            from: settings.max_file_size_ratio.from.clone(),
        },
        Evidence {
            what: "rows deleted".into(),
            measured: Measure::Ratio(delete_ratio),
            needed: Measure::Ratio(settings.delete_ratio.value),
            met: by_deletes,
            setting: "compaction.trigger.delete_ratio".into(),
            from: settings.delete_ratio.from.clone(),
        },
    ];

    Judged {
        partition,
        evidence,
        eligible,
        output_files,
        due,
        nearness,
    }
}

fn plan_compaction(
    health: &TableHealth,
    policy: &EffectivePolicy,
    context: PlanContext,
    now: DateTime<Utc>,
    notes: &mut Vec<String>,
) -> Finding {
    let settings = &policy.compaction;
    if !settings.enabled.value {
        if context.rewrite_all {
            notes.push(format!(
                "a rewrite of every file was asked for, and compaction is off: \
                 compaction.enabled is false ({})",
                settings.enabled.from
            ));
        }
        return Finding::disabled("compaction.enabled", &settings.enabled.from);
    }
    // Bergman reads and writes only Parquet, so a table asking for anything
    // else would have its format silently changed by a rewrite. The executor
    // refuses it too — and checks the files themselves, which this cannot see;
    // saying so here turns a refusal reported every cycle into an explanation
    // given once.
    if let Some(format) = health.write_format.as_deref()
        && format != "parquet"
    {
        let reason = format!(
            "compaction is enabled but cannot run: the table's \
             write.format.default is {format:?}, and Bergman writes only Parquet — \
             a rewrite must not silently change a table's format"
        );
        notes.push(reason.clone());
        return Finding::refused(reason);
    }
    if let Some(reason) = health
        .misread_partitions
        .as_ref()
        .or(health.missed_deletes.as_ref())
    {
        let reason = format!("compaction is enabled but cannot run: {reason}");
        notes.push(reason.clone());
        return Finding::refused(reason);
    }

    let now_ms = now.timestamp_millis();

    // Partition-grained, because that is the granularity a rewrite commits at
    // and because a table can look healthy on average while one partition is
    // in a bad state.
    let mut triggered: Vec<(Judged<'_>, String)> = Vec::new();
    let mut settling: Vec<Judged<'_>> = Vec::new();
    let mut superseded: Vec<Judged<'_>> = Vec::new();
    let mut nearest: Option<Judged<'_>> = None;
    for partition in &health.partitions {
        let mut judged = judge(partition, settings, context.rewrite_all);
        let Some(reason) = judged.due.take() else {
            if nearest
                .as_ref()
                .is_none_or(|best| judged.nearness > best.nearness)
            {
                nearest = Some(judged);
            }
            continue;
        };

        // A partition still receiving writes will lose the compare-and-swap to
        // the very next micro-batch, spending a full read and write of the data
        // to achieve nothing — repeatedly. Waiting for it to settle is strictly
        // cheaper than competing with the writer for it, and this is the single
        // most common way a naive compactor burns a cycle.
        if !partition.has_settled(settings.min_file_age.value, now_ms) {
            settling.push(judged);
            continue;
        }

        // Output is written under the table's current spec, so a partition of an
        // older one cannot be rewritten. The executor refuses these too; counting
        // them here keeps the plan from being silent about them.
        //
        // Asked *after* the triggers, because the note matters only when the
        // partition would otherwise have been rewritten: a spec-evolved table's
        // history is mostly old partitions that are perfectly healthy.
        if partition.key.spec_id != health.current_spec_id {
            superseded.push(judged);
            continue;
        }

        triggered.push((judged, reason));
    }

    let refusal = (!superseded.is_empty()).then(|| {
        format!(
            "{} partitions need compacting but are under a superseded partition \
             spec (current is {}), so they are never rewritten: output goes out under the \
             current spec, and a commit claiming it replaces files partitioned differently \
             would mis-file every row in it. Migrating them to the current spec is a \
             migration tool's job",
            superseded.len(),
            health.current_spec_id,
        )
    });
    notes.extend(refusal.clone());

    let because = |judged: Judged<'_>, verdict| Finding {
        partition: Some(judged.partition.key.to_string()),
        evidence: judged.evidence,
        outcome: Err(verdict),
    };

    if triggered.is_empty() {
        // Waiting before refused: the wait ends by itself, and a table with
        // both has work coming.
        if !settling.is_empty() {
            let age = |j: &Judged<'_>| {
                let newest = j.partition.newest_file_ms.unwrap_or(i64::MIN);
                Duration::from_millis(u64::try_from(now_ms.saturating_sub(newest)).unwrap_or(0))
            };
            settling.sort_by_key(|j| std::cmp::Reverse(age(j)));
            let count = settling.len();
            let oldest = settling.swap_remove(0);
            let quiet_for = age(&oldest);
            let mut finding = because(
                oldest,
                Verdict::Waiting {
                    reason: format!(
                        "due, and still being written in {count} of {} partitions; a \
                         rewrite would lose its commit to the next append",
                        health.partitions.len()
                    ),
                },
            );
            finding.evidence.push(Evidence {
                what: "newest file's age".into(),
                measured: Measure::age(quiet_for),
                needed: Measure::age(settings.min_file_age.value),
                met: false,
                setting: "compaction.trigger.min_file_age".into(),
                from: settings.min_file_age.from.clone(),
            });
            return finding;
        }
        if let Some(reason) = refusal {
            return because(superseded.swap_remove(0), Verdict::Refused { reason });
        }
        return match nearest {
            Some(judged) => {
                let both = judged.evidence[0].met && judged.evidence[1].met;
                let reason = if both {
                    // The thresholds are met and `judge` still said no.
                    format!(
                        "{} small files would come out as {} again",
                        judged.eligible.count, judged.output_files
                    )
                } else {
                    format!(
                        "no trigger fired in {}; this one is nearest",
                        crate::util::plural(health.partitions.len(), "partition")
                    )
                };
                because(judged, Verdict::NotTriggered { reason })
            }
            None => Finding::untriggered("the table holds no data files"),
        };
    }

    // The *eligible* files, not the partitions' totals. This figure is what the
    // cycle's byte budget is charged, so charging a partition's untouched
    // two-thirds against it would defer real work to pay for work nobody does.
    let input_files: usize = triggered.iter().map(|(j, _)| j.eligible.count).sum();
    let input_bytes: u64 = triggered.iter().map(|(j, _)| j.eligible.bytes).sum();
    let output_files: usize = triggered.iter().map(|(j, _)| j.output_files).sum();

    let (first, why) = &triggered[0];
    let reason = if triggered.len() == 1 {
        format!("partition {}: {why}", first.partition.key)
    } else {
        format!(
            "{} partitions; e.g. {}: {why}",
            triggered.len(),
            first.partition.key
        )
    };

    Finding {
        partition: Some(first.partition.key.to_string()),
        evidence: first.evidence.clone(),
        outcome: Ok(Operation {
            kind: OperationKind::Compact,
            reason,
            // The exact partitions the triggers fired on. Carried on the operation
            // so `run` rewrites precisely what `plan` displayed, rather than
            // re-deciding against a table that has moved since.
            targets: triggered
                .iter()
                .map(|(j, _)| Target {
                    partition: j.partition.key.clone(),
                    input_files: j.eligible.count,
                    input_bytes: j.eligible.bytes,
                    output_files: j.output_files,
                })
                .collect(),
            rewrite_all: context.rewrite_all,
            estimate: Estimate {
                input_files,
                input_bytes,
                output_files,
                snapshots_removed: 0,
            },
        }),
    }
}

fn plan_manifest_rewrite(health: &TableHealth, policy: &EffectivePolicy) -> Finding {
    let settings = &policy.manifests;
    if !settings.rewrite.value {
        return Finding::disabled("manifests.rewrite", &settings.rewrite.from);
    }
    if let Some(reason) = &health.misread_partitions {
        return Finding::refused(reason.clone());
    }

    let undersized = health.manifests.undersized_count;
    let target = settings.target_size.value;
    let needed = settings.min_count_to_merge.value;
    let due = undersized >= needed;
    let evidence = vec![Evidence {
        what: format!("manifests below {}", human_bytes(target)),
        measured: Measure::Count(undersized as u64),
        needed: Measure::Count(needed as u64),
        met: due,
        setting: "manifests.min_count_to_merge".into(),
        from: settings.min_count_to_merge.from.clone(),
    }];

    let outcome = if due {
        Ok(Operation {
            kind: OperationKind::RewriteManifests,
            targets: Vec::new(),
            rewrite_all: false,
            reason: format!(
                "{undersized} of {} manifests below {} (≥ {needed} to merge)",
                health.manifests.count,
                human_bytes(target),
            ),
            estimate: Estimate {
                input_files: health.manifests.count,
                input_bytes: health.manifests.bytes,
                output_files: health.manifests.bytes.div_ceil(target).max(1) as usize,
                snapshots_removed: 0,
            },
        })
    } else {
        Err(Verdict::NotTriggered {
            reason: format!("the table has {} manifests", health.manifests.count),
        })
    };
    Finding {
        partition: None,
        evidence,
        outcome,
    }
}

fn plan_expiration(health: &TableHealth, policy: &EffectivePolicy) -> Finding {
    let settings = &policy.snapshots;
    if !settings.enabled.value {
        return Finding::disabled("snapshots.enabled", &settings.enabled.from);
    }
    if let Some(reason) = health
        .gc_disabled
        .as_ref()
        .or(settings.unusable.as_ref())
        .or(health.hidden_refs.as_ref())
    {
        return Finding::refused(reason.clone());
    }

    // Bergman does not compute which snapshots expire — upstream's
    // `ExpireSnapshotsAction` does, following Java's `RemoveSnapshots`
    // including per-branch ancestry and per-ref retention. Reimplementing that
    // selection here to produce a prettier estimate would create a second
    // implementation of the subtlest rule in the system, and the two would
    // drift. So the trigger is the coarse, honest one: are there more
    // snapshots than the floor, and is the oldest older than the cutoff?
    let count = health.snapshots.count;
    let floor = settings.min_to_keep.value;
    let expirable = count.saturating_sub(floor);
    let oldest = health.snapshots.oldest_age.unwrap_or_default();
    let old_enough = oldest > settings.max_age.value;

    let evidence = vec![
        Evidence {
            what: "snapshots".into(),
            measured: Measure::Count(count as u64),
            needed: Measure::Count(floor as u64 + 1),
            met: expirable > 0,
            setting: "snapshots.min_to_keep".into(),
            from: settings.min_to_keep.from.clone(),
        },
        Evidence {
            what: "oldest snapshot's age".into(),
            measured: Measure::age(oldest),
            needed: Measure::age(settings.max_age.value),
            met: old_enough,
            setting: "snapshots.max_age".into(),
            from: settings.max_age.from.clone(),
        },
    ];

    let outcome = if expirable > 0 && old_enough {
        Ok(Operation {
            kind: OperationKind::ExpireSnapshots,
            targets: Vec::new(),
            rewrite_all: false,
            reason: format!(
                "oldest snapshot is {} old (> {}), {count} snapshots retained (keeping at least {floor})",
                human_duration(oldest),
                human_duration(settings.max_age.value),
            ),
            estimate: Estimate {
                input_files: 0,
                input_bytes: 0,
                output_files: 0,
                // An upper bound: upstream decides the exact set at commit time,
                // and a shared ancestor reachable from a retained branch survives.
                snapshots_removed: expirable,
            },
        })
    } else {
        Err(Verdict::NotTriggered {
            reason: "every snapshot is within retention".into(),
        })
    };
    Finding {
        partition: None,
        evidence,
        outcome,
    }
}

fn plan_orphan_removal(
    health: &TableHealth,
    policy: &EffectivePolicy,
    context: PlanContext,
    now: DateTime<Utc>,
) -> Finding {
    let settings = &policy.orphans;
    if !settings.enabled.value {
        return Finding::disabled("orphans.enabled", &settings.enabled.from);
    }
    if let Some(reason) = &health.gc_disabled {
        return Finding::refused(reason.clone());
    }

    // The one operation that is scheduled rather than triggered. Every other
    // operation decides from metadata Bergman has already read; this one cannot
    // know whether a table has orphans without listing its whole location, and
    // that listing *is* the cost. Running it on every cycle would make a
    // five-minute cadence mean a full object-store listing of every table every
    // five minutes — real money on S3, and it finds nothing almost every time.
    if let Some(last) = context.last_orphan_scan {
        let elapsed = now.signed_duration_since(last).to_std().unwrap_or_default();
        if elapsed < settings.min_interval.value {
            let mut finding = Finding::no(Verdict::Waiting {
                reason: "this process scanned the table recently".into(),
            });
            finding.evidence.push(Evidence {
                what: "since the last scan".into(),
                measured: Measure::age(elapsed),
                needed: Measure::age(settings.min_interval.value),
                met: false,
                setting: "orphans.min_interval".into(),
                from: settings.min_interval.from.clone(),
            });
            return finding;
        }
    }

    // Listing is the expensive part, so the plan cannot estimate what it will
    // find. It says what it will *do*, which is the honest thing a plan can
    // promise here.
    let action = match settings.mode.value {
        OrphanMode::DryRun => "report",
        OrphanMode::Delete => "delete",
    };

    Finding {
        partition: None,
        evidence: Vec::new(),
        outcome: Ok(Operation {
            kind: OperationKind::RemoveOrphans,
            targets: Vec::new(),
            rewrite_all: false,
            reason: format!(
                "scan {} and {action} files older than {} that no retained snapshot references",
                health.location,
                human_duration(settings.older_than.value),
            ),
            estimate: Estimate::default(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::health::{
        FileHealth, ManifestHealth, PartitionHealth, PartitionKey, SnapshotHealth,
    };
    use crate::policy::{Config, Decision, Policy, TableFacts, TableRef};

    /// Every plan these tests make also checks that `why` says the same.
    fn plan_table(
        health: &TableHealth,
        policy: &EffectivePolicy,
        context: PlanContext,
        now: DateTime<Utc>,
    ) -> Option<TablePlan> {
        let plan = super::plan_table(health, policy, context, now);
        let why = why(health, policy, context, now);
        let kinds: Vec<_> = why.operations.iter().map(|op| op.kind).collect();
        assert_eq!(
            kinds,
            [
                OperationKind::Compact,
                OperationKind::RewriteManifests,
                OperationKind::ExpireSnapshots,
                OperationKind::RemoveOrphans,
            ],
            "each operation has exactly one verdict"
        );
        let planned: Vec<_> = plan
            .iter()
            .flat_map(|p| &p.operations)
            .map(|op| (op.kind, op.reason.clone()))
            .collect();
        let said: Vec<_> = why
            .operations
            .into_iter()
            .filter_map(|op| match op.verdict {
                Verdict::Planned { reason } => Some((op.kind, reason)),
                _ => None,
            })
            .collect();
        assert_eq!(said, planned);
        plan
    }

    fn why(
        health: &TableHealth,
        policy: &EffectivePolicy,
        context: PlanContext,
        now: DateTime<Utc>,
    ) -> TableWhy {
        evaluate(health, policy, context, now).into_why(&health.table, policy)
    }

    fn effective(toml: &str) -> EffectivePolicy {
        let config = Config::from_toml(toml).unwrap();
        let policy = Policy::compile(&config).unwrap();
        match policy.decide(&TableRef::new("prod", ["db"], "t"), &TableFacts::unknown()) {
            Decision::Maintain(e) => *e,
            other => panic!("expected Maintain, got {other:?}"),
        }
    }

    fn health_with(partitions: Vec<PartitionHealth>, snapshots: SnapshotHealth) -> TableHealth {
        let mut files = FileHealth::default();
        for p in &partitions {
            files.data_file_count += p.data_file_count;
            files.data_bytes += p.data_bytes;
            files.record_count += p.record_count;
            files.delete_record_count += p.delete_record_count;
            files.file_sizes.extend(p.file_sizes.iter().copied());
        }
        files.file_sizes.sort_unstable();

        TableHealth {
            table: TableRef::new("prod", ["db"], "t"),
            format_version: iceberg::spec::FormatVersion::V2,
            write_format: None,
            location: "s3://bucket/wh/db/t".into(),
            current_spec_id: 0,
            snapshots,
            manifests: ManifestHealth::default(),
            files,
            partitions,
            unreadable: None,
            misread_partitions: None,
            missed_deletes: None,
            gc_disabled: None,
            hidden_refs: None,
        }
    }

    fn partition(
        name: &str,
        sizes: &[u64],
        records: u64,
        deletes: u64,
        delete_files: usize,
    ) -> PartitionHealth {
        let mut p = PartitionHealth::new(PartitionKey {
            spec_id: 0,
            value: name.into(),
        });
        p.data_file_count = sizes.len();
        p.data_bytes = sizes.iter().sum();
        p.record_count = records;
        p.delete_record_count = deletes;
        p.equality_delete_count = delete_files;
        p.file_sizes = sizes.to_vec();
        p.file_sizes.sort_unstable();
        p
    }

    fn snapshots(count: usize, oldest: Duration) -> SnapshotHealth {
        SnapshotHealth {
            count,
            current_snapshot_id: Some(1),
            oldest_age: Some(oldest),
            refs: 1,
            metadata_log_count: 0,
        }
    }

    const COMPACT_ON: &str = r#"
        [[rules]]
        match = "prod.db.t"
        [rules.compaction]
        enabled = true
        target_file_size = 1000
    "#;

    #[test]
    fn a_policy_warning_is_reported_on_a_day_with_nothing_else_to_do() {
        // A table property Bergman could not read. The control is the same
        // table without one, which is not in the plan at all.
        let health = health_with(
            vec![partition("d=1", &[1000, 1000, 1000, 1000], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        let mut policy = effective(COMPACT_ON);
        policy
            .warnings
            .push("history.expire.x is not a number".into());
        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now())
            .expect("a warning keeps the table in the plan");
        assert!(plan.operations.is_empty());
        assert_eq!(plan.notes, policy.warnings);
    }

    #[test]
    fn healthy_table_gets_no_plan() {
        // Four files already at target: nothing to do, and the whole point of
        // trigger-based maintenance is that this costs no data I/O.
        let health = health_with(
            vec![partition("d=1", &[1000, 1000, 1000, 1000], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        assert!(
            plan_table(
                &health,
                &effective(COMPACT_ON),
                PlanContext::default(),
                Utc::now()
            )
            .is_none()
        );
    }

    #[test]
    fn small_files_trigger_compaction_with_a_legible_reason() {
        let health = health_with(
            vec![partition("d=1", &[10, 10, 10, 10, 10, 10], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .unwrap();
        let op = &plan.operations[0];

        assert_eq!(op.kind, OperationKind::Compact);
        assert!(
            op.reason.contains("6 of 6 files below"),
            "got: {}",
            op.reason
        );
        assert_eq!(op.estimate.input_files, 6);
        assert_eq!(op.estimate.output_files, 1);
    }

    #[test]
    fn too_few_small_files_does_not_trigger() {
        // `min_input_files` defaults to 5, matching Spark. Four tiny files are
        // not worth a commit.
        let health = health_with(
            vec![partition("d=1", &[10, 10, 10, 10], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        assert!(
            plan_table(
                &health,
                &effective(COMPACT_ON),
                PlanContext::default(),
                Utc::now()
            )
            .is_none()
        );
    }

    #[test]
    fn only_the_eligible_files_are_charged_to_the_plan() {
        // The estimate is what the cycle's byte budget is charged, so it has to
        // be what a rewrite reads. This partition is ten at-target files plus
        // forty tiny ones; charging the whole partition would bill the budget
        // ten thousand times the rewrite's actual cost and defer real work
        // elsewhere to pay for work nobody does.
        let mut sizes = vec![1000u64; 10];
        sizes.extend(std::iter::repeat_n(10u64, 40));

        let health = health_with(
            vec![partition("d=1", &sizes, 1000, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .unwrap();

        let op = &plan.operations[0];
        assert_eq!(op.kind, OperationKind::Compact);
        assert_eq!(
            op.estimate.input_files, 40,
            "the at-target files are not read"
        );
        assert_eq!(op.estimate.input_bytes, 400);
    }

    #[test]
    fn one_oversized_file_triggers_a_rewrite_on_its_own() {
        // The half a small-file-only compactor forgets. A file no reader can
        // split is a task that cannot be parallelised, and nothing but a
        // rewrite ever splits it — so there is no minimum count to reach and
        // the "N in, N out" guard must not veto producing more files than it
        // consumed, which is the entire point.
        let health = health_with(
            vec![partition("d=1", &[5000, 1000, 1000], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .unwrap();

        let op = &plan.operations[0];
        assert_eq!(op.kind, OperationKind::Compact);
        assert!(
            op.reason.contains("no reader can split"),
            "got: {}",
            op.reason
        );
        assert_eq!(
            op.estimate.input_files, 1,
            "only the oversized file is read"
        );
        assert_eq!(op.estimate.output_files, 5, "and it is split");
    }

    #[test]
    fn a_partition_of_healthy_files_is_left_alone_at_both_ends() {
        // Between the two thresholds is the band a rewrite cannot improve. A
        // planner that read this partition would rewrite a healthy table every
        // cycle forever.
        let health = health_with(
            vec![partition("d=1", &[750, 900, 1000, 1500, 1800], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        assert!(
            plan_table(
                &health,
                &effective(COMPACT_ON),
                PlanContext::default(),
                Utc::now()
            )
            .is_none()
        );
    }

    #[test]
    fn deletes_trigger_compaction_even_when_file_sizes_are_fine() {
        // The case the whole delete-aware design exists for: a streaming target
        // whose files are the right size but whose reads are amplified by
        // delete files.
        let health = health_with(
            vec![partition("d=1", &[1000, 1000, 1000], 1000, 500, 12)],
            snapshots(1, Duration::from_secs(60)),
        );
        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .unwrap();
        let op = &plan.operations[0];

        assert_eq!(op.kind, OperationKind::Compact);
        assert!(op.reason.contains("rows deleted"), "got: {}", op.reason);
        assert!(op.reason.contains("12 delete files"), "got: {}", op.reason);
    }

    #[test]
    fn compaction_is_executable_and_names_its_partitions() {
        // The plan must carry the partitions it will rewrite, so `run` acts on
        // what `plan` displayed rather than re-deciding against a table that
        // has moved since.
        let health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .unwrap();

        let op = &plan.operations[0];
        assert_eq!(
            op.targets
                .iter()
                .map(|k| k.partition.value.as_str())
                .collect::<Vec<_>>(),
            vec!["d=1"]
        );
    }

    #[test]
    fn table_wide_operations_carry_no_partition_targets() {
        // Expiration and orphan removal act on the whole table, so a target
        // list would be a promise about granularity they do not have.
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.snapshots]
            max_age = "7d"
            min_to_keep = 1
            [rules.orphans]
            enabled = true
            "#,
        );
        let health = health_with(
            vec![partition("d=1", &[1000], 100, 0, 0)],
            snapshots(10, Duration::from_secs(30 * 86400)),
        );
        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        assert!(plan.operations.iter().all(|op| op.targets.is_empty()));
    }

    #[test]
    fn expiration_triggers_on_age_and_is_executable() {
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.snapshots]
            max_age = "7d"
            min_to_keep = 2
            "#,
        );
        let health = health_with(
            vec![partition("d=1", &[1000], 100, 0, 0)],
            snapshots(10, Duration::from_secs(30 * 86400)),
        );
        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        let op = &plan.operations[0];

        assert_eq!(op.kind, OperationKind::ExpireSnapshots);
        assert_eq!(op.estimate.snapshots_removed, 8);
        assert!(op.reason.contains("30d old"), "got: {}", op.reason);
    }

    #[test]
    fn expiration_respects_the_retention_floor() {
        // Two snapshots and a floor of two: nothing may go, however old.
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.snapshots]
            max_age = "1s"
            min_to_keep = 2
            "#,
        );
        let health = health_with(
            vec![partition("d=1", &[1000], 100, 0, 0)],
            snapshots(2, Duration::from_secs(30 * 86400)),
        );
        assert!(plan_table(&health, &policy, PlanContext::default(), Utc::now()).is_none());
    }

    #[test]
    fn operations_are_ordered_compact_then_expire_then_orphans() {
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.compaction]
            enabled = true
            target_file_size = 1000
            [rules.snapshots]
            max_age = "7d"
            min_to_keep = 1
            [rules.orphans]
            enabled = true
            "#,
        );
        let health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(10, Duration::from_secs(30 * 86400)),
        );
        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();

        let kinds: Vec<_> = plan.operations.iter().map(|op| op.kind).collect();
        assert_eq!(
            kinds,
            vec![
                OperationKind::Compact,
                OperationKind::ExpireSnapshots,
                OperationKind::RemoveOrphans,
            ]
        );
    }

    #[test]
    fn a_partition_still_being_written_is_not_compacted() {
        // The guard against fighting the streaming writer for the hot
        // partition. A rewrite of it loses its compare-and-swap to the very
        // next micro-batch, having already spent a full read and write of the
        // data — repeatedly, every cycle.
        let now = Utc::now();
        let mut hot = partition("d=1", &[10; 10], 100, 0, 0);
        hot.newest_file_ms = Some(now.timestamp_millis() - 60_000);

        let health = health_with(vec![hot], snapshots(1, Duration::from_secs(60)));
        assert!(plan_table(&health, &effective(COMPACT_ON), PlanContext::default(), now).is_none());
    }

    #[test]
    fn a_partition_that_has_settled_is_compacted() {
        // The other side of the same rule: waiting forever would be no better
        // than never waiting.
        let now = Utc::now();
        let mut cold = partition("d=1", &[10; 10], 100, 0, 0);
        cold.newest_file_ms = Some(now.timestamp_millis() - 7_200_000);

        let health = health_with(vec![cold], snapshots(1, Duration::from_secs(60)));
        let plan =
            plan_table(&health, &effective(COMPACT_ON), PlanContext::default(), now).unwrap();
        assert_eq!(plan.operations[0].kind, OperationKind::Compact);
    }

    #[test]
    fn a_partition_under_a_superseded_spec_is_not_compacted() {
        // Output is written under the table's current spec. A commit claiming
        // it replaces files partitioned by an older one mis-files every row in
        // it, so the plan must not promise the rewrite either.
        let mut old = partition("d=1", &[10; 10], 100, 0, 0);
        old.key.spec_id = 0;

        let mut health = health_with(vec![old], snapshots(1, Duration::from_secs(60)));
        health.current_spec_id = 1;

        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .expect("a partition that can never be rewritten is not silence");

        assert!(!plan.has_work(), "nothing may be planned for it");
        // ...but the operator has to learn why, or a fragmented partition reads
        // as a healthy one forever.
        assert_eq!(plan.notes.len(), 1);
        assert!(
            plan.notes[0].contains("superseded partition spec"),
            "got: {}",
            plan.notes[0]
        );
    }

    #[test]
    fn a_healthy_partition_under_an_old_spec_is_not_worth_a_note() {
        // The other half of the same rule, and the one that decides whether the
        // note above is ever read. A table whose spec evolved keeps every old
        // partition it ever had, and almost all of them are at target size and
        // want nothing. Counting those would put a paragraph about mis-filed
        // rows on every plan of every spec-evolved table, every cycle — and a
        // warning that appears when nothing is wrong is a warning nobody reads
        // when something is.
        let mut healthy = partition("d=1", &[1000, 1000, 1000], 100, 0, 0);
        healthy.key.spec_id = 0;

        let mut health = health_with(vec![healthy], snapshots(1, Duration::from_secs(60)));
        health.current_spec_id = 1;

        assert!(
            plan_table(
                &health,
                &effective(COMPACT_ON),
                PlanContext::default(),
                Utc::now()
            )
            .is_none(),
            "a healthy old partition is silence, not a warning"
        );
    }

    #[test]
    fn a_non_parquet_table_says_why_compaction_will_never_run() {
        // Bergman reads and writes only Parquet, so a rewrite of an ORC table
        // would silently change its format. The executor refuses it; planning
        // it anyway would report that refusal every cycle forever, and planning
        // nothing silently would look exactly like a healthy table.
        let mut health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        health.write_format = Some("orc".into());

        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .expect("a table whose policy cannot apply is not silence");

        assert!(!plan.has_work());
        assert!(plan.notes[0].contains("orc"), "got: {}", plan.notes[0]);
    }

    #[test]
    fn a_parquet_table_is_compacted_normally() {
        // The other direction: an explicit `write.format.default = "parquet"`
        // must not be mistaken for a refusal.
        let mut health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        health.write_format = Some("parquet".into());

        let plan = plan_table(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        )
        .unwrap();
        assert_eq!(plan.operations[0].kind, OperationKind::Compact);
        assert!(plan.notes.is_empty());
    }

    #[test]
    fn an_unreadable_table_keeps_only_the_operation_that_needs_no_manifest() {
        // The guarded half of the pair. An encrypted table's manifests cannot
        // be read, so compaction, manifest rewriting and orphan removal are all
        // refused — but expiration works from `metadata.json` alone and is the
        // one thing that still bounds a table nobody can otherwise maintain.
        let policy = effective(UNREADABLE_POLICY);
        let mut health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(10, Duration::from_secs(30 * 86400)),
        );
        health.unreadable = Some("encrypted".into());

        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        assert_eq!(
            plan.operations.iter().map(|op| op.kind).collect::<Vec<_>>(),
            vec![OperationKind::ExpireSnapshots],
            "only the metadata-only operation may survive an unreadable table"
        );
        assert!(
            plan.notes.iter().any(|n| n.contains("refused")),
            "the refusal must be stated, not merely acted on: {:?}",
            plan.notes
        );
    }

    #[test]
    fn the_same_table_read_normally_gets_everything() {
        // The control. Identical health with `unreadable` cleared must plan the
        // operations the test above asserts are absent — otherwise that test
        // would pass just as happily against a fixture that never triggered
        // anything, which is the failure mode a guarded-only test has.
        let policy = effective(UNREADABLE_POLICY);
        let health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(10, Duration::from_secs(30 * 86400)),
        );
        assert!(health.unreadable.is_none());

        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        let kinds: Vec<_> = plan.operations.iter().map(|op| op.kind).collect();
        assert!(
            kinds.contains(&OperationKind::Compact),
            "the fixture must be one compaction would otherwise run on: {kinds:?}"
        );
        assert!(
            kinds.contains(&OperationKind::RemoveOrphans),
            "and one orphan removal would otherwise run on: {kinds:?}"
        );
    }

    /// A policy that turns on everything an unreadable table must lose, so the
    /// pair above compares like with like.
    const UNREADABLE_POLICY: &str = r#"
        [[rules]]
        match = "prod.db.t"
        [rules.compaction]
        enabled = true
        [rules.compaction.trigger]
        small_file_ratio = 0.1
        min_input_files = 2
        [rules.snapshots]
        max_age = "7d"
        min_to_keep = 1
        [rules.orphans]
        enabled = true
        older_than = "7d"
        "#;

    #[test]
    fn a_v3_table_is_planned_like_any_other() {
        // Row lineage survives a rewrite now (every row keeps its `_row_id`
        // physically), so a v3 table earns compaction for the same reasons a
        // v2 table does and the plan carries no refusal to explain.
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.compaction]
            enabled = true
            [rules.snapshots]
            max_age = "7d"
            min_to_keep = 1
            "#,
        );
        let mut health = health_with(
            vec![partition("d=1", &[10; 10], 100, 0, 0)],
            snapshots(10, Duration::from_secs(30 * 86400)),
        );
        health.format_version = iceberg::spec::FormatVersion::V3;

        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        let mut kinds: Vec<_> = plan.operations.iter().map(|op| op.kind).collect();
        kinds.sort_by_key(|k| format!("{k:?}"));
        assert_eq!(
            kinds,
            vec![OperationKind::Compact, OperationKind::ExpireSnapshots],
            "{:?}",
            plan.notes
        );
        assert!(plan.notes.is_empty(), "{:?}", plan.notes);
    }

    #[test]
    fn an_empty_table_is_still_scanned_for_orphans() {
        // A first write that died between staging its data and committing left
        // files under the table location that nothing references and nothing
        // else will ever reclaim. Skipping the table because it has no
        // snapshots leaks them forever.
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.orphans]
            enabled = true
            "#,
        );
        let mut health = health_with(vec![], snapshots(0, Duration::from_secs(0)));
        health.snapshots.current_snapshot_id = None;
        assert!(health.is_empty());

        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        assert_eq!(
            plan.operations.iter().map(|op| op.kind).collect::<Vec<_>>(),
            vec![OperationKind::RemoveOrphans]
        );
    }

    #[test]
    fn an_empty_table_with_no_orphan_rule_is_left_alone() {
        let mut health = health_with(vec![], snapshots(0, Duration::from_secs(0)));
        health.snapshots.current_snapshot_id = None;
        assert!(
            plan_table(
                &health,
                &effective(COMPACT_ON),
                PlanContext::default(),
                Utc::now()
            )
            .is_none()
        );
    }

    #[test]
    fn orphan_scanning_is_not_repeated_inside_its_interval() {
        // The one operation that cannot be triggered from metadata: knowing
        // whether a table has orphans means listing its whole location, and
        // that listing is the cost. On a five-minute cadence, running it every
        // cycle would list every table every five minutes and find nothing
        // almost every time.
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.orphans]
            enabled = true
            min_interval = "24h"
            "#,
        );
        let health = health_with(
            vec![partition("d=1", &[1000], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );
        let now = Utc::now();

        let recent = PlanContext {
            last_orphan_scan: Some(now - chrono::Duration::hours(1)),
            ..Default::default()
        };
        assert!(plan_table(&health, &policy, recent, now).is_none());

        let stale = PlanContext {
            last_orphan_scan: Some(now - chrono::Duration::hours(48)),
            ..Default::default()
        };
        let plan = plan_table(&health, &policy, stale, now).unwrap();
        assert_eq!(plan.operations[0].kind, OperationKind::RemoveOrphans);
    }

    #[test]
    fn a_process_that_has_never_scanned_scans() {
        // A one-shot `bergman run` *is* the schedule — the cron entry that
        // invoked it already decided the cadence — so it must not skip the scan
        // for want of a memory it could never have.
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.orphans]
            enabled = true
            "#,
        );
        let health = health_with(
            vec![partition("d=1", &[1000], 100, 0, 0)],
            snapshots(1, Duration::from_secs(60)),
        );

        let plan = plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap();
        assert_eq!(plan.operations[0].kind, OperationKind::RemoveOrphans);
    }

    #[test]
    fn why_names_the_wait_that_a_settled_table_does_not_have() {
        let now = Utc::now();
        let written_ago = |seconds: i64| {
            let mut p = partition("d=1", &[10; 10], 100, 0, 0);
            p.newest_file_ms = Some(now.timestamp_millis() - seconds * 1000);
            health_with(vec![p], snapshots(1, Duration::from_secs(60)))
        };
        let policy = effective(COMPACT_ON);
        let context = PlanContext::default();

        let evaluation = evaluate(&written_ago(7200), &policy, context, now);
        assert!(!evaluation.is_settling());
        let compact = &evaluation
            .into_why(&written_ago(7200).table, &policy)
            .operations[0];
        assert_eq!(compact.verdict.as_str(), "planned");

        let evaluation = evaluate(&written_ago(60), &policy, context, now);
        assert!(evaluation.is_settling());
        let compact = &evaluation
            .into_why(&written_ago(60).table, &policy)
            .operations[0];
        assert_eq!(compact.verdict.as_str(), "waiting");
        assert_eq!(compact.partition.as_deref(), Some("d=1"));
        let wait = compact.evidence.last().unwrap();
        assert_eq!(wait.measured, Measure::Seconds(60));
        assert_eq!(wait.needed, Measure::Seconds(3600));
        assert_eq!(wait.from, Provenance::BergmanDefault);
        assert!(!wait.met);
        assert!(wait.setting.ends_with("min_file_age"), "{}", wait.setting);
    }

    #[test]
    fn why_picks_the_partition_nearest_to_a_trigger() {
        let health = health_with(
            vec![
                partition("d=1", &[1000; 10], 100, 0, 0),
                partition("d=2", &[10, 10, 1000, 1000, 1000, 1000], 100, 0, 0),
                partition("d=3", &[1000; 10], 100, 0, 0),
            ],
            snapshots(1, Duration::from_secs(60)),
        );
        let why = why(
            &health,
            &effective(COMPACT_ON),
            PlanContext::default(),
            Utc::now(),
        );
        let compact = &why.operations[0];
        assert_eq!(compact.verdict.as_str(), "not triggered");
        assert_eq!(compact.partition.as_deref(), Some("d=2"));
        // Enough of its files are small; there are too few of them to merge.
        assert_eq!(
            compact.evidence.iter().map(|e| e.met).collect::<Vec<_>>(),
            [true, false, false, false]
        );
        // The rule set the target size and nothing else.
        assert_eq!(compact.evidence[0].from, Provenance::BergmanDefault);
    }

    #[test]
    fn why_says_what_is_disabled_and_who_disabled_it() {
        let health = health_with(vec![], snapshots(1, Duration::ZERO));
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.snapshots]
            enabled = false
            "#,
        );
        let why = why(&health, &policy, PlanContext::default(), Utc::now());
        let Verdict::Disabled { setting, from } = &why.operations[2].verdict else {
            panic!("{:?}", why.operations[2])
        };
        assert_eq!(setting, "snapshots.enabled");
        assert_ne!(*from, Provenance::BergmanDefault);
    }

    #[test]
    fn a_table_that_forbids_collection_keeps_its_history_and_its_files() {
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.snapshots]
            max_age = "1h"
            min_to_keep = 1
            [rules.orphans]
            enabled = true
            mode = "delete"
            "#,
        );
        let plan = |gc_disabled: Option<String>| {
            let mut health = health_with(Vec::new(), snapshots(9, Duration::from_secs(86_400)));
            health.gc_disabled = gc_disabled;
            plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap()
        };

        let kinds: Vec<_> = plan(None).operations.iter().map(|o| o.kind).collect();
        assert_eq!(
            kinds,
            [OperationKind::ExpireSnapshots, OperationKind::RemoveOrphans]
        );

        let refused = plan(Some("gc.enabled is false".into()));
        assert!(refused.operations.is_empty(), "{:?}", refused.operations);
        assert_eq!(refused.notes.len(), 1, "{:?}", refused.notes);
    }

    #[test]
    fn retention_the_table_misspelled_stops_expiration_unless_a_rule_decides() {
        let config = |retention: &str| {
            Config::from_toml(&format!(
                "[[rules]]\nmatch = \"prod.db.t\"\n[rules.snapshots]\nenabled = true\n{retention}"
            ))
            .unwrap()
        };
        let plan = |age: &str, retention: &str| {
            let properties = std::collections::HashMap::from([(
                "history.expire.max-snapshot-age-ms".to_string(),
                age.to_string(),
            )]);
            let policy = Policy::compile(&config(retention)).unwrap();
            let Decision::Maintain(policy) = policy.decide(
                &TableRef::new("prod", ["db"], "t"),
                &TableFacts {
                    properties,
                    ..TableFacts::unknown()
                },
            ) else {
                panic!("maintained");
            };
            let health = health_with(Vec::new(), snapshots(9, Duration::from_secs(86_400 * 30)));
            plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap()
        };

        // Readable, and older than it: expired.
        assert_eq!(plan("3600000", "").operations.len(), 1);
        // "90d" plainly means "keep it", and the default is five days.
        let refused = plan("90d", "");
        assert!(refused.operations.is_empty(), "{:?}", refused.operations);
        assert!(refused.notes[0].contains("90d"), "{:?}", refused.notes);
        // A rule that says how long makes the property irrelevant.
        assert_eq!(plan("90d", "max_age = \"7d\"").operations.len(), 1);
    }

    #[test]
    fn partition_values_that_read_back_as_null_are_not_written_back() {
        let policy = effective(
            r#"
            [[rules]]
            match = "prod.db.t"
            [rules.compaction]
            enabled = true
            [rules.compaction.trigger]
            min_file_age = "0s"
            "#,
        );
        let plan = |misread: Option<&str>, missed: Option<&str>| {
            let mut health = health_with(
                vec![partition("d=1", &[1; 50], 50, 0, 0)],
                snapshots(1, Duration::from_secs(60)),
            );
            health.misread_partitions = misread.map(Into::into);
            health.missed_deletes = missed.map(Into::into);
            plan_table(&health, &policy, PlanContext::default(), Utc::now()).unwrap()
        };
        assert_eq!(plan(None, None).operations.len(), 1);
        for refused in [plan(Some("bad name"), None), plan(None, Some("void spec"))] {
            assert!(refused.operations.is_empty());
            assert_eq!(refused.notes.len(), 1, "{:?}", refused.notes);
        }
    }

    #[test]
    fn rewriting_all_plans_the_healthy_partition_and_still_waits_for_a_busy_one() {
        let now = Utc::now();
        let mut busy = partition("d=2", &[1000; 4], 100, 0, 0);
        busy.newest_file_ms = Some(now.timestamp_millis());
        let health = health_with(
            vec![partition("d=1", &[1000; 4], 100, 0, 0), busy],
            snapshots(1, Duration::from_secs(60)),
        );
        let policy = effective(COMPACT_ON);
        assert!(plan_table(&health, &policy, PlanContext::default(), now).is_none());

        let all = PlanContext {
            rewrite_all: true,
            ..Default::default()
        };
        let plan = plan_table(&health, &policy, all, now).unwrap();
        let compact = &plan.operations[0];
        assert!(compact.rewrite_all);
        assert_eq!(compact.targets.len(), 1);
        assert_eq!(compact.targets[0].partition.value, "d=1");
        assert_eq!(compact.estimate.input_bytes, 4000);
    }
}
