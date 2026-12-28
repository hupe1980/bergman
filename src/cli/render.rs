//! Terminal and JSON rendering.

use comfy_table::{Cell, Table, presets};

use crate::cli::Format;
use crate::engine::PolicyExplanation;
use crate::error::Result;
use crate::plan::{Inspection, MaintenancePlan, OperationResult, RunReport, TableWhy, Unexamined};
use crate::policy::{Decision, TableRef};
use crate::util::{human_bytes, human_duration, human_ratio, plural};

fn table() -> Table {
    let mut t = Table::new();
    // A borderless preset: output that survives being piped into a paste, a
    // ticket, or a chat message without turning into line-noise.
    t.load_preset(presets::NOTHING);
    t
}

/// Render `bergman inspect`.
pub fn inspect(inspection: &Inspection, format: Format) -> Result<()> {
    if format == Format::Json {
        outln!(
            "{}",
            serde_json::to_string_pretty(inspection).unwrap_or_default()
        );
        return Ok(());
    }

    let health = &inspection.tables;
    if health.is_empty() {
        outln!("No tables matched.");
        out!("{}", unexamined_text(&inspection.unexamined));
        return Ok(());
    }

    let mut t = table();
    t.set_header(vec![
        "TABLE",
        "FILES",
        "SIZE",
        "FILE SIZE p50/p95",
        "DELETES",
        "SNAPSHOTS",
        "MANIFESTS",
    ]);

    for h in health {
        if h.is_empty() {
            t.add_row(vec![
                Cell::new(h.table.to_string()),
                Cell::new("—"),
                Cell::new("empty"),
                Cell::new("—"),
                Cell::new("—"),
                Cell::new(h.snapshots.count.to_string()),
                Cell::new("—"),
            ]);
            continue;
        }

        let deletes = h.files.position_delete_count + h.files.equality_delete_count;
        t.add_row(vec![
            Cell::new(h.table.to_string()),
            Cell::new(h.files.data_file_count.to_string()),
            Cell::new(human_bytes(h.files.data_bytes)),
            // The median beside the 95th percentile rather than a mean.
            // A mean hides the two shapes that matter and that pull it in
            // opposite directions: a thousand tiny files with one huge one
            // averages out to "healthy". The spread between these two numbers
            // is the small-file problem and the unsplittable-file problem at a
            // glance, and neither needs a configured threshold to be visible.
            Cell::new(format!(
                "{} / {}",
                human_bytes(h.files.percentile(0.5)),
                human_bytes(h.files.percentile(0.95))
            )),
            // Delete files and the share of rows they name: the pair that says
            // whether a table's reads are amplified, which file counts alone do
            // not.
            Cell::new(if deletes == 0 {
                "—".to_string()
            } else {
                format!("{deletes} ({})", human_ratio(h.files.delete_ratio()))
            }),
            Cell::new(format!(
                "{}{}",
                h.snapshots.count,
                h.snapshots
                    .oldest_age
                    .map(|a| format!(" / {}", human_duration(a)))
                    .unwrap_or_default()
            )),
            Cell::new(if h.manifests.undersized_count > 0 {
                format!(
                    "{} ({} small)",
                    h.manifests.count, h.manifests.undersized_count
                )
            } else {
                h.manifests.count.to_string()
            }),
        ]);
    }

    outln!("{t}");
    out!("{}", unexamined_text(&inspection.unexamined));
    Ok(())
}

/// One line for each thing that could not be examined.
fn unexamined_text(unexamined: &[Unexamined]) -> String {
    unexamined
        .iter()
        .map(|u| format!("  [XX] {u} could not be examined: {}\n", u.error))
        .collect()
}

/// Render `bergman plan`.
pub fn plan(plan: &MaintenancePlan, format: Format) -> Result<()> {
    if format == Format::Json {
        outln!("{}", serde_json::to_string_pretty(plan).unwrap_or_default());
        return Ok(());
    }

    // A plan with no operations and no notes is genuinely quiet. One with notes
    // is not: those are the tables whose configured maintenance can never run,
    // and printing "nothing to do" over them is exactly the silence the whole
    // notes mechanism exists to prevent.
    if plan.is_empty() && plan.notes().next().is_none() {
        outln!(
            "Nothing to do. {} examined.",
            plural(plan.uneventful.len(), "table")
        );
        out!("{}", uneventful_text(plan));
        out!("{}", unexamined_text(&plan.unexamined));
        return Ok(());
    }

    for table_plan in &plan.tables {
        outln!("\n{}", table_plan.table);
        outln!("  rule: {}", table_plan.policy.matched_rule);

        // Work the policy asked for that this table cannot receive. Printed
        // whether or not anything else is planned, because a table that appears
        // with no operations and no explanation reads as a healthy one.
        for note in &table_plan.notes {
            outln!("  note: {note}");
        }

        for op in &table_plan.operations {
            outln!("  -> {}", op.kind);
            outln!("     why: {}", op.reason);

            if op.estimate.input_files > 0 {
                outln!(
                    "     reads {} ({}), writes ~{}",
                    plural(op.estimate.input_files, "file"),
                    human_bytes(op.estimate.input_bytes),
                    plural(op.estimate.output_files, "file")
                );
            }
            if op.estimate.snapshots_removed > 0 {
                outln!(
                    "     removes up to {}",
                    plural(op.estimate.snapshots_removed, "snapshot")
                );
            }
        }
    }

    // Tables with work, not entries in the list: a table that appears only to
    // explain why its policy cannot apply is not a table being maintained, and
    // counting it as one would overstate what the cycle will do.
    outln!(
        "\n{}, {}, {} to read",
        plural(plan.tables.iter().filter(|t| t.has_work()).count(), "table"),
        plural(plan.operation_count(), "operation"),
        human_bytes(plan.total_input_bytes()),
    );
    out!("{}", uneventful_text(plan));
    out!("{}", unexamined_text(&plan.unexamined));
    Ok(())
}

/// The tables with no work that are not simply fine: ones that could not be
/// examined, and ones whose compaction keeps waiting for a pause in writes.
fn uneventful_text(plan: &MaintenancePlan) -> String {
    use crate::plan::UneventfulReason;
    use std::fmt::Write;

    let mut out = String::new();
    for u in &plan.uneventful {
        let _ = match &u.reason {
            UneventfulReason::Settling => writeln!(
                out,
                "  {} is due and still being written; see `bergman why {}`",
                u.table, u.table
            ),
            _ => Ok(()),
        };
    }
    out
}

/// Render `bergman why`.
pub fn why(why: &TableWhy, format: Format) -> Result<()> {
    if format == Format::Json {
        outln!("{}", serde_json::to_string_pretty(why).unwrap_or_default());
        return Ok(());
    }
    out!("{}", why_text(why));
    Ok(())
}

/// One paragraph per operation: the verdict, then each measurement beside what
/// it had to reach and who said so.
fn why_text(why: &TableWhy) -> String {
    use crate::plan::{UneventfulReason, Verdict};
    use std::fmt::Write;

    let mut out = String::new();
    let _ = write!(out, "{}", why.table);
    let _ = match (&why.not_maintained, &why.matched_rule) {
        (Some(UneventfulReason::Skipped { pattern }), _) => {
            writeln!(out, ": excluded by rule \"{pattern}\"")
        }
        (Some(_), _) => writeln!(out, ": no rule matches; not maintained"),
        (None, Some(rule)) => writeln!(out, "  (rule \"{rule}\")"),
        (None, None) => writeln!(out),
    };

    for op in &why.operations {
        let because = match &op.verdict {
            Verdict::Planned { reason }
            | Verdict::Refused { reason }
            | Verdict::Waiting { reason }
            | Verdict::NotTriggered { reason } => reason.clone(),
            Verdict::Disabled { setting, from } => format!("{setting} = false, from {from}"),
        };
        let _ = writeln!(out, "\n{}: {}", op.kind, op.verdict.as_str());
        let _ = writeln!(out, "  {because}");
        if let Some(partition) = &op.partition {
            let _ = writeln!(out, "  partition {partition}");
        }
        if op.evidence.is_empty() {
            continue;
        }
        let mut t = table();
        t.set_header(vec!["", "MEASURED", "", "NEEDS", "SETTING", "FROM"]);
        for e in &op.evidence {
            t.add_row(vec![
                Cell::new(if e.met { "✓" } else { "·" }),
                Cell::new(&e.what),
                Cell::new(e.measured.to_string()),
                Cell::new(e.needed.to_string()),
                Cell::new(&e.setting),
                Cell::new(e.from.to_string()),
            ]);
        }
        for line in t.to_string().lines() {
            let _ = writeln!(out, "  {}", line.trim_end());
        }
    }

    for note in &why.notes {
        let _ = writeln!(out, "\nnote: {note}");
    }
    out
}

/// Render `bergman run`.
pub fn report(report: &RunReport, format: Format) -> Result<()> {
    if format == Format::Json {
        outln!(
            "{}",
            serde_json::to_string_pretty(report).unwrap_or_default()
        );
        return Ok(());
    }

    for table_outcome in &report.tables {
        outln!("\n{}", table_outcome.table);
        for note in &table_outcome.notes {
            outln!("  note: {note}");
        }
        for op in &table_outcome.operations {
            let (marker, detail) = match &op.result {
                OperationResult::Succeeded { detail, .. } => ("ok", detail.clone()),
                OperationResult::NoOp { detail } => ("--", detail.clone()),
                OperationResult::Refused { reason } => ("XX", reason.clone()),
                OperationResult::Conflicted { detail } => ("<>", detail.clone()),
                OperationResult::Failed { error } => ("XX", error.clone()),
            };
            outln!("  [{marker}] {}: {detail}", op.kind);
        }
    }

    if !report.unexamined.is_empty() {
        out!("\n{}", unexamined_text(&report.unexamined));
    }

    outln!("\n{report}");
    Ok(())
}

/// Render one of a daemon's cycles: as `run` does, except that JSON is one line
/// per cycle, which is what a log pipeline splits on.
pub fn cycle(report: &RunReport, format: Format) {
    match format {
        Format::Json => outln!("{}", serde_json::to_string(report).unwrap_or_default()),
        Format::Text => {
            let _ = self::report(report, format);
        }
    }
}

/// Render `bergman policy explain`.
pub fn explain(explanation: &PolicyExplanation, format: Format) -> Result<()> {
    if format == Format::Json {
        outln!(
            "{}",
            serde_json::to_string_pretty(explanation).unwrap_or_default()
        );
        return Ok(());
    }

    let table = &explanation.table;
    if let Some(error) = &explanation.unread {
        outln!(
            "note: {table} could not be read, so its own properties and any catalog policy \
             are missing from this answer: {error}\n"
        );
    }

    match &explanation.decision {
        Decision::Unmatched => {
            outln!("{table}: no rule matches. Not maintained.");
        }
        Decision::Skip { pattern } => {
            outln!("{table}: excluded by rule \"{pattern}\".");
        }
        Decision::Maintain(policy) => {
            outln!("{table}");
            outln!("  matched rule: {}\n", policy.matched_rule);

            // Every resolved setting, not a selection. The command exists to
            // answer "why is it *that*", and a knob missing from the table is a
            // knob whose answer the operator has to go and guess.
            let mut t = table_with_provenance();
            let c = &policy.compaction;
            add(
                &mut t,
                "compaction.enabled",
                &c.enabled.value.to_string(),
                &c.enabled.from.to_string(),
            );
            add(
                &mut t,
                "compaction.target_file_size",
                &human_bytes(c.target_file_size.value),
                &c.target_file_size.from.to_string(),
            );
            match &c.sort {
                Some(sort) => add(
                    &mut t,
                    "compaction.sort",
                    &sort
                        .value
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", "),
                    &sort.from.to_string(),
                ),
                // Absence is a resolved answer too, and the one an operator is
                // most likely to be surprised by.
                None => add(&mut t, "compaction.sort", "(unsorted)", "nothing asked"),
            }
            add(
                &mut t,
                "compaction.trigger.small_file_ratio",
                &format!("{:.2}", c.small_file_ratio.value),
                &c.small_file_ratio.from.to_string(),
            );
            add(
                &mut t,
                "compaction.trigger.min_file_size_ratio",
                &format!("{:.2}", c.min_file_size_ratio.value),
                &c.min_file_size_ratio.from.to_string(),
            );
            add(
                &mut t,
                "compaction.trigger.max_file_size_ratio",
                &format!("{:.2}", c.max_file_size_ratio.value),
                &c.max_file_size_ratio.from.to_string(),
            );
            add(
                &mut t,
                "compaction.trigger.min_input_files",
                &c.min_input_files.value.to_string(),
                &c.min_input_files.from.to_string(),
            );
            add(
                &mut t,
                "compaction.trigger.delete_ratio",
                &format!("{:.2}", c.delete_ratio.value),
                &c.delete_ratio.from.to_string(),
            );
            add(
                &mut t,
                "compaction.trigger.min_file_age",
                &human_duration(c.min_file_age.value),
                &c.min_file_age.from.to_string(),
            );
            add(
                &mut t,
                "compaction.max_sort_memory",
                &human_bytes(c.max_sort_memory.value),
                &c.max_sort_memory.from.to_string(),
            );
            add(
                &mut t,
                "compaction.max_group_bytes",
                &human_bytes(c.max_group_bytes.value),
                &c.max_group_bytes.from.to_string(),
            );
            add(
                &mut t,
                "compaction.max_input_files",
                &c.max_input_files.value.to_string(),
                &c.max_input_files.from.to_string(),
            );

            let s = &policy.snapshots;
            add(
                &mut t,
                "snapshots.enabled",
                &s.enabled.value.to_string(),
                &s.enabled.from.to_string(),
            );
            add(
                &mut t,
                "snapshots.max_age",
                &human_duration(s.max_age.value),
                &s.max_age.from.to_string(),
            );
            add(
                &mut t,
                "snapshots.min_to_keep",
                &s.min_to_keep.value.to_string(),
                &s.min_to_keep.from.to_string(),
            );
            add(
                &mut t,
                "snapshots.delete_files",
                &s.delete_files.value.to_string(),
                &s.delete_files.from.to_string(),
            );

            let m = &policy.manifests;
            add(
                &mut t,
                "manifests.rewrite",
                &m.rewrite.value.to_string(),
                &m.rewrite.from.to_string(),
            );
            add(
                &mut t,
                "manifests.target_size",
                &human_bytes(m.target_size.value),
                &m.target_size.from.to_string(),
            );
            add(
                &mut t,
                "manifests.min_count_to_merge",
                &m.min_count_to_merge.value.to_string(),
                &m.min_count_to_merge.from.to_string(),
            );

            let o = &policy.orphans;
            add(
                &mut t,
                "orphans.enabled",
                &o.enabled.value.to_string(),
                &o.enabled.from.to_string(),
            );
            add(
                &mut t,
                "orphans.mode",
                match o.mode.value {
                    crate::policy::OrphanMode::DryRun => "dry-run",
                    crate::policy::OrphanMode::Delete => "delete",
                },
                &o.mode.from.to_string(),
            );
            add(
                &mut t,
                "orphans.older_than",
                &human_duration(o.older_than.value),
                &o.older_than.from.to_string(),
            );
            add(
                &mut t,
                "orphans.min_interval",
                &human_duration(o.min_interval.value),
                &o.min_interval.from.to_string(),
            );

            if let Some(schedule) = &policy.schedule {
                add(
                    &mut t,
                    "schedule",
                    &schedule.value,
                    &schedule.from.to_string(),
                );
            }

            outln!("{t}");

            for warning in &policy.warnings {
                outln!("\nwarning: {warning}");
            }
        }
    }
    Ok(())
}

/// Render `bergman policy match`.
pub fn matches(matches: &[(TableRef, Decision)], format: Format) -> Result<()> {
    if format == Format::Json {
        let json: Vec<_> = matches
            .iter()
            .map(|(t, d)| serde_json::json!({ "table": t.to_string(), "decision": d }))
            .collect();
        outln!(
            "{}",
            serde_json::to_string_pretty(&json).unwrap_or_default()
        );
        return Ok(());
    }

    let mut t = table();
    t.set_header(vec!["TABLE", "DECISION", "RULE"]);
    for (table_ref, decision) in matches {
        let (verdict, rule) = match decision {
            Decision::Unmatched => ("unmatched", String::new()),
            Decision::Skip { pattern } => ("skipped", pattern.clone()),
            Decision::Maintain(p) => ("maintained", p.matched_rule.clone()),
        };
        t.add_row(vec![
            Cell::new(table_ref.to_string()),
            Cell::new(verdict),
            Cell::new(rule),
        ]);
    }
    outln!("{t}");
    Ok(())
}

fn table_with_provenance() -> Table {
    let mut t = table();
    t.set_header(vec!["SETTING", "VALUE", "FROM"]);
    t
}

fn add(t: &mut Table, setting: &str, value: &str, from: &str) {
    t.add_row(vec![Cell::new(setting), Cell::new(value), Cell::new(from)]);
}

/// Render `bergman status`.
#[cfg(feature = "metrics")]
pub fn status(status: &crate::sched::DaemonStatus, format: Format) -> Result<()> {
    if format == Format::Json {
        outln!(
            "{}",
            serde_json::to_string_pretty(status).unwrap_or_default()
        );
        return Ok(());
    }
    out!("{}", status_text(status, chrono::Utc::now()));
    Ok(())
}

/// The text form of a daemon's status, as of `now`.
///
/// Ordered by what an operator came to find out: what needs them first, then
/// what cannot apply, then what went fine. A daemon with nothing to say says so
/// in one line rather than printing an empty frame.
#[cfg(feature = "metrics")]
fn status_text(s: &crate::sched::DaemonStatus, now: chrono::DateTime<chrono::Utc>) -> String {
    use std::fmt::Write;

    let ago =
        |at: chrono::DateTime<chrono::Utc>| human_duration((now - at).to_std().unwrap_or_default());
    let clock = |at: chrono::DateTime<chrono::Utc>| at.format("%H:%M UTC").to_string();

    let mut out = String::new();
    let _ = write!(
        out,
        "daemon up {}, {} finished",
        ago(s.started_at),
        plural(s.cycles as usize, "cycle")
    );
    match (&s.running, &s.next) {
        (Some(r), _) => {
            let _ = write!(
                out,
                "; cycle {} running ({}) for {}",
                r.number,
                r.trigger,
                ago(r.since)
            );
        }
        (None, Some(n)) => {
            let wait = human_duration((n.at - now).to_std().unwrap_or_default());
            let _ = write!(out, "; next at {} ({}, in {wait})", clock(n.at), n.trigger);
        }
        (None, None) => {}
    }
    out.push('\n');

    if let Some(c) = &s.last_cycle {
        let _ = writeln!(
            out,
            "last cycle {} ({}) at {}: {}",
            c.number,
            c.trigger,
            clock(c.finished_at),
            c.summary
        );
        if !c.deferred.is_empty() {
            let names: Vec<String> = c.deferred.iter().map(ToString::to_string).collect();
            let why = match &c.outside_window {
                Some(window) => format!("outside the maintenance window {window}"),
                None => "by the byte budget".into(),
            };
            let _ = writeln!(out, "deferred {why}: {}", names.join(", "));
        }
    }

    if !s.unexamined.is_empty() {
        let _ = write!(out, "\n{}", unexamined_text(&s.unexamined));
    }

    let attention: Vec<_> = s.tables.iter().filter(|t| t.needs_attention()).collect();
    let noted: Vec<_> = s
        .tables
        .iter()
        .filter(|t| !t.needs_attention() && !t.outcome.notes.is_empty())
        .collect();
    let rest: Vec<_> = s
        .tables
        .iter()
        .filter(|t| !t.needs_attention() && t.outcome.notes.is_empty())
        .collect();

    for (heading, group) in [
        ("needs attention", &attention),
        ("cannot apply", &noted),
        ("maintained", &rest),
    ] {
        if group.is_empty() {
            continue;
        }
        let _ = writeln!(out, "\n{heading}");
        for t in group.iter() {
            let _ = writeln!(
                out,
                "  {}  (cycle {}, {})",
                t.outcome.table,
                t.cycle,
                clock(t.at)
            );
            for note in &t.outcome.notes {
                let _ = writeln!(out, "    note: {note}");
            }
            for op in &t.outcome.operations {
                let (marker, detail) = match &op.result {
                    OperationResult::Succeeded { detail, .. } => ("ok", detail),
                    OperationResult::NoOp { detail } => ("--", detail),
                    OperationResult::Refused { reason } => ("XX", reason),
                    OperationResult::Conflicted { detail } => ("<>", detail),
                    OperationResult::Failed { error } => ("XX", error),
                };
                let _ = writeln!(out, "    [{marker}] {}: {detail}", op.kind);
            }
        }
    }

    out.push('\n');
    if !s.needs_attention() {
        out.push_str(if s.cycles == 0 {
            "No cycle has finished yet.\n"
        } else {
            "Nothing needs attention.\n"
        });
    } else {
        let mut parts = Vec::new();
        if !attention.is_empty() {
            let verb = if attention.len() == 1 {
                "needs"
            } else {
                "need"
            };
            parts.push(format!(
                "{} {verb} attention",
                plural(attention.len(), "table")
            ));
        }
        if !s.unexamined.is_empty() {
            parts.push(format!("{} could not be examined", s.unexamined.len()));
        }
        let _ = writeln!(out, "{}.", parts.join(", "));
    }
    out
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use super::*;
    use crate::plan::{OperationKind, OperationOutcome, TableOutcome};
    use crate::sched::{CycleRecord, DaemonStatus, TableStatus};

    fn at(h: u32, m: u32) -> chrono::DateTime<chrono::Utc> {
        use chrono::TimeZone;
        chrono::Utc.with_ymd_and_hms(2026, 11, 20, h, m, 0).unwrap()
    }

    fn entry(name: &str, result: OperationResult, notes: Vec<String>) -> TableStatus {
        TableStatus {
            cycle: 3,
            at: at(9, 0),
            outcome: TableOutcome {
                table: TableRef::new("prod", ["db"], name),
                matched_rule: "prod.**".into(),
                notes,
                operations: vec![OperationOutcome {
                    kind: OperationKind::Compact,
                    reason: "small files".into(),
                    result,
                    duration: std::time::Duration::ZERO,
                }],
            },
        }
    }

    #[test]
    fn what_needs_attention_is_printed_before_what_went_fine() {
        // The table order on the board is alphabetical; the output must not
        // be, or a refusal on `z` scrolls below a hundred healthy tables.
        let status = DaemonStatus {
            started_at: at(8, 0),
            cycles: 3,
            running: None,
            next: None,
            last_cycle: Some(CycleRecord {
                number: 3,
                trigger: "interval".into(),
                finished_at: at(9, 0),
                summary: "2 tables, 1 operation succeeded in 4s".into(),
                outside_window: None,
                deferred: vec![],
            }),
            unexamined: vec![],
            tables: vec![
                entry(
                    "a",
                    OperationResult::Succeeded {
                        detail: "12 files into 1".into(),
                        changes: Default::default(),
                    },
                    vec![],
                ),
                entry(
                    "z",
                    OperationResult::Refused {
                        reason: "cross-spec rewrite".into(),
                    },
                    vec![],
                ),
            ],
        };
        let text = status_text(&status, at(9, 30));
        let refused = text.find("cross-spec rewrite").expect(&text);
        let fine = text.find("12 files into 1").expect(&text);
        assert!(refused < fine, "{text}");
        assert!(text.contains("needs attention\n  prod.db.z"), "{text}");
        assert!(text.ends_with("1 table needs attention.\n"), "{text}");
        assert!(status.needs_attention());
    }

    #[test]
    fn a_catalog_nobody_can_read_is_reported_even_with_no_table_in_trouble() {
        let status = DaemonStatus {
            started_at: at(8, 0),
            cycles: 1,
            running: None,
            next: None,
            last_cycle: Some(CycleRecord {
                number: 1,
                trigger: "interval".into(),
                finished_at: at(8, 1),
                summary: "0 tables, 0 operations succeeded in 0s".into(),
                deferred: vec![],
                outside_window: None,
            }),
            unexamined: vec![Unexamined {
                catalog: "prod".into(),
                namespace: vec![],
                table: None,
                error: "connection refused".into(),
            }],
            tables: vec![],
        };
        let text = status_text(&status, at(8, 2));
        assert!(text.contains("connection refused"), "{text}");
        assert!(text.ends_with("\n1 could not be examined.\n"), "{text}");
        assert!(status.needs_attention());
    }

    #[test]
    fn why_shows_each_measurement_beside_what_it_needed_and_who_said_so() {
        use crate::plan::{Evidence, Explanation, Measure, Verdict};
        use crate::policy::Provenance;

        let why = TableWhy {
            table: TableRef::new("prod", ["db"], "events"),
            matched_rule: Some("prod.**".into()),
            not_maintained: None,
            operations: vec![Explanation {
                kind: OperationKind::Compact,
                verdict: Verdict::NotTriggered {
                    reason: "no trigger fired in 3 partitions; this one is nearest".into(),
                },
                partition: Some("day=2026-11-20".into()),
                evidence: vec![Evidence {
                    what: "files below 384 MiB".into(),
                    measured: Measure::Ratio(0.25),
                    needed: Measure::Ratio(0.3),
                    met: false,
                    setting: "compaction.trigger.small_file_ratio".into(),
                    from: Provenance::IcebergDefault,
                }],
            }],
            notes: vec![],
        };
        let text = why_text(&why);
        assert!(text.contains("compact: not triggered"), "{text}");
        assert!(text.contains("partition day=2026-11-20"), "{text}");
        let row = text.lines().find(|l| l.contains("384 MiB")).unwrap();
        for cell in ["·", "25%", "30%", "compaction.trigger.small_file_ratio"] {
            assert!(row.contains(cell), "{cell} is not in {row}");
        }

        // The same facts as fields.
        let json = serde_json::to_value(&why).unwrap();
        let op = &json["operations"][0];
        assert_eq!(op["verdict"], "not-triggered");
        assert_eq!(op["evidence"][0]["measured"]["value"], 0.25);
    }

    #[test]
    fn a_plan_with_nothing_to_do_still_names_the_table_that_keeps_waiting() {
        use crate::plan::{Uneventful, UneventfulReason};
        let plan = |reason| MaintenancePlan {
            uneventful: vec![Uneventful {
                table: TableRef::new("prod", ["db"], "events"),
                reason,
            }],
            generated_at: at(9, 0),
            tables: vec![],
            deferred: vec![],
            unexamined: vec![],
        };
        assert_eq!(uneventful_text(&plan(UneventfulReason::Healthy)), "");
        let text = uneventful_text(&plan(UneventfulReason::Settling));
        assert!(text.contains("bergman why prod.db.events"), "{text}");
    }
}
