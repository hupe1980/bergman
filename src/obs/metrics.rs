//! Prometheus metrics, wired as a [`MaintenanceObserver`].
//!
//! # Cardinality
//!
//! Every label is bounded: catalog, namespace, operation, outcome. The **table**
//! and the **policy rule** are absent on purpose — fifty thousand tables would
//! mean fifty thousand series per metric. Per-table facts live in the audit
//! trail.
//!
//! `namespace` is capped, because one namespace per tenant or per day is a common
//! layout. The first [`MAX_NAMESPACE_SERIES`] a process observes keep their own
//! series and later ones fold into [`OVERFLOW_NAMESPACE`], reported once. A
//! namespace never moves between the two, so a counter cannot appear to stop.

use std::sync::Arc;

use prometheus_client::encoding::{EncodeLabelSet, text::encode};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

use crate::obs::{MaintenanceObserver, OperationContext};
use crate::plan::{Changes, OperationResult, RunReport};

/// The labels an operation metric carries.
///
/// Bounded by construction — see the module docs for why the table name is not
/// among them.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct OperationLabels {
    /// The catalog, as named in configuration.
    pub catalog: String,
    /// The namespace the table lives in, dotted.
    ///
    /// The finest grain that can be kept bounded — a warehouse has orders of
    /// magnitude fewer namespaces than tables — and it *is* kept bounded, by
    /// [`MAX_NAMESPACE_SERIES`] rather than by hoping. Past the cap this reads
    /// [`OVERFLOW_NAMESPACE`].
    pub namespace: String,
    /// `compact`, `expire-snapshots`, …
    pub operation: String,
    /// `succeeded`, `no-op`, `refused`, `conflicted`, `failed`.
    pub outcome: String,
}

/// The labels the counters of work done carry.
///
/// No `outcome`: only what an operation changed is counted, and a deletion is
/// counted when it is *announced*, which has no outcome of its own. Reusing the operation label set and inventing a value
/// for it would put a series under `outcome="attempted"` alongside the real
/// outcomes, where it would silently corrupt any `sum by (outcome)` an operator
/// writes.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct WorkLabels {
    /// The catalog, as named in configuration.
    pub catalog: String,
    /// The namespace the table lives in, dotted.
    pub namespace: String,
    /// Which operation did it.
    pub operation: String,
}

/// How many distinct namespaces get a series of their own.
///
/// Every namespace beyond this shares [`OVERFLOW_NAMESPACE`]. Sized for the
/// worst case rather than the typical one: the duration histogram is the
/// expensive family, and a namespace reaching every operation and outcome costs
/// `4 × 5 × 14` series on its own.
pub const MAX_NAMESPACE_SERIES: usize = 128;

/// The namespace label every namespace past the cap is folded into.
///
/// Angle brackets because no Iceberg namespace can be spelled this way, so it
/// cannot collide with a real one.
pub const OVERFLOW_NAMESPACE: &str = "<over-cardinality-cap>";

type NoLabels = [(String, String); 0];

/// Metrics for a maintenance process.
#[derive(Debug)]
pub struct Metrics {
    operations: Family<OperationLabels, Counter>,
    duration: Family<OperationLabels, Histogram>,
    files_deleted: Family<WorkLabels, Counter>,
    /// One counter per figure in [`Changes`].
    changes: Vec<(Figure, Family<WorkLabels, Counter>)>,
    /// Families without labels, so that neither is exposed before a cycle has
    /// finished: a timestamp of zero would read as a daemon stuck since 1970.
    unexamined: Family<NoLabels, Gauge>,
    last_cycle: Family<NoLabels, Gauge>,
    /// The namespaces that have a series of their own, and whether the cap has
    /// already been reported.
    ///
    /// A lock per operation, which is a handful per table per cycle against work
    /// measured in manifest reads.
    namespaces: std::sync::Mutex<(std::collections::HashSet<String>, bool)>,
    registry: Arc<std::sync::Mutex<Registry>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// Build the metric families and register them.
    pub fn new() -> Self {
        let mut registry = Registry::default();

        let operations = Family::<OperationLabels, Counter>::default();
        registry.register(
            "bergman_operations",
            "Maintenance operations by catalog, namespace, operation and outcome",
            operations.clone(),
        );

        let duration = Family::<OperationLabels, Histogram>::new_with_constructor(|| {
            // One second to two hours: a metadata-only expiration to a large
            // rewrite, in twelve buckets an operator can read.
            Histogram::new([
                1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0,
            ])
        });
        registry.register(
            "bergman_operation_duration_seconds",
            "How long each maintenance operation took",
            duration.clone(),
        );

        let files_deleted = Family::<WorkLabels, Counter>::default();
        registry.register(
            "bergman_files_deletion_announced",
            "Files a maintenance deletion was announced for, counted before the \
             first delete so a run that died mid-delete still shows the attempt",
            files_deleted.clone(),
        );

        let unexamined = Family::<NoLabels, Gauge>::default();
        registry.register(
            "bergman_unexamined",
            "Tables, namespaces and catalogs the last cycle could not read",
            unexamined.clone(),
        );
        let last_cycle = Family::<NoLabels, Gauge>::default();
        registry.register(
            "bergman_last_cycle_timestamp_seconds",
            "When the last cycle finished, in seconds since the epoch",
            last_cycle.clone(),
        );

        let changes = CHANGES
            .iter()
            .map(|(name, help, figure)| {
                let family = Family::<WorkLabels, Counter>::default();
                registry.register(*name, *help, family.clone());
                (*figure, family)
            })
            .collect();

        Self {
            operations,
            duration,
            files_deleted,
            changes,
            unexamined,
            last_cycle,
            namespaces: std::sync::Mutex::new((std::collections::HashSet::new(), false)),
            registry: Arc::new(std::sync::Mutex::new(registry)),
        }
    }

    /// The label value a namespace is recorded under.
    ///
    /// Its own name while the cap has room, and [`OVERFLOW_NAMESPACE`] after —
    /// see the module docs for why the cap is enforced rather than assumed.
    fn namespace_label(&self, namespace: String) -> String {
        let mut guard = self
            .namespaces
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (seen, reported) = &mut *guard;

        if seen.contains(&namespace) {
            return namespace;
        }
        if seen.len() < MAX_NAMESPACE_SERIES {
            seen.insert(namespace.clone());
            return namespace;
        }
        if !*reported {
            *reported = true;
            // Once, not per operation: a warning repeated per table would be
            // the same cardinality problem moved into the log.
            tracing::warn!(
                cap = MAX_NAMESPACE_SERIES,
                first_folded = %namespace,
                "more namespaces than the metric cardinality cap; the rest share \
                 the {OVERFLOW_NAMESPACE} label. Per-namespace facts beyond the cap \
                 are in the audit trail, which has no cardinality budget"
            );
        }
        OVERFLOW_NAMESPACE.to_string()
    }

    /// Record what no single operation shows: that a cycle finished, and how
    /// much it could not read. A table nobody can read runs no operation, so
    /// without this every other metric stays quiet about it.
    pub fn cycle_finished(&self, report: &RunReport) {
        self.unexamined
            .get_or_create(&[])
            .set(report.unexamined.len() as i64);
        self.last_cycle
            .get_or_create(&[])
            .set(report.finished_at.timestamp());
    }

    /// Render the current values in Prometheus text format.
    pub fn encode(&self) -> String {
        let mut out = String::new();
        let registry = self
            .registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if encode(&mut out, &registry).is_err() {
            // Encoding writes into a `String`, so this cannot fail for I/O
            // reasons. Returning empty beats panicking in a scrape handler.
            return String::new();
        }
        out
    }

    fn labels(&self, ctx: OperationContext<'_>, outcome: &str) -> OperationLabels {
        OperationLabels {
            catalog: ctx.table.catalog.clone(),
            namespace: self.namespace_label(ctx.table.namespace.join(".")),
            operation: ctx.kind.as_str().to_string(),
            outcome: outcome.to_string(),
        }
    }

    fn work_labels(&self, ctx: OperationContext<'_>) -> WorkLabels {
        WorkLabels {
            catalog: ctx.table.catalog.clone(),
            namespace: self.namespace_label(ctx.table.namespace.join(".")),
            operation: ctx.kind.as_str().to_string(),
        }
    }
}

/// A figure's metric name, help text, and where to read it.
type ChangeMetric = (&'static str, &'static str, Figure);
type Figure = fn(&Changes) -> Option<u64>;

/// What maintenance bought. Counted from what an operation committed and
/// deleted; the exposition adds `_total`.
const CHANGES: &[ChangeMetric] = &[
    (
        "bergman_data_files_read",
        "Data files a rewrite replaced",
        |c| c.data_files_read,
    ),
    (
        "bergman_data_read_bytes",
        "Size of the data files a rewrite replaced",
        |c| c.data_bytes_read,
    ),
    (
        "bergman_data_files_written",
        "Data files a rewrite added",
        |c| c.data_files_written,
    ),
    (
        "bergman_data_written_bytes",
        "Size of the data files a rewrite added",
        |c| c.data_bytes_written,
    ),
    (
        "bergman_delete_files_retired",
        "Delete files and deletion vectors tables no longer carry",
        |c| c.delete_files_retired,
    ),
    (
        "bergman_manifests_merged",
        "Manifests a manifest rewrite did away with",
        |c| Some(c.manifests_before?.saturating_sub(c.manifests_after?)),
    ),
    ("bergman_snapshots_expired", "Snapshots expired", |c| {
        c.snapshots_expired
    }),
    ("bergman_files_deleted", "Files removed from storage", |c| {
        c.files_deleted
    }),
    (
        "bergman_deleted_bytes",
        "Size of the files removed from storage, manifest lists excepted",
        |c| c.bytes_deleted,
    ),
];

/// Every name [`outcome_label`] gives.
const OUTCOMES: [&str; 5] = ["succeeded", "no-op", "refused", "conflicted", "failed"];

/// The outcome name a metric is labelled with.
fn outcome_label(result: &OperationResult) -> &'static str {
    match result {
        OperationResult::Succeeded { .. } => "succeeded",
        OperationResult::NoOp { .. } => "no-op",
        OperationResult::Refused { .. } => "refused",
        OperationResult::Conflicted { .. } => "conflicted",
        OperationResult::Failed { .. } => "failed",
    }
}

#[async_trait::async_trait]
impl MaintenanceObserver for Metrics {
    async fn operation_finished(
        &self,
        ctx: OperationContext<'_>,
        result: &OperationResult,
        elapsed: std::time::Duration,
    ) {
        // Every outcome is exposed from the first one on. `increase()` cannot
        // see a series that starts at 1, which would hide a first failure.
        for outcome in OUTCOMES {
            let _ = self.operations.get_or_create(&self.labels(ctx, outcome));
        }
        let labels = self.labels(ctx, outcome_label(result));
        self.operations.get_or_create(&labels).inc();
        self.duration
            .get_or_create(&labels)
            .observe(elapsed.as_secs_f64());

        if let OperationResult::Succeeded { changes, .. } = result {
            let labels = self.work_labels(ctx);
            for (figure, family) in &self.changes {
                if let Some(n) = figure(changes) {
                    family.get_or_create(&labels).inc_by(n);
                }
            }
        }
    }

    async fn deleting_files(
        &self,
        ctx: OperationContext<'_>,
        paths: &[String],
    ) -> crate::Result<()> {
        // Counted when the deletion is announced rather than after it, so a run
        // that died mid-delete still shows the attempt — which is the number
        // worth alerting on.
        self.files_deleted
            .get_or_create(&self.work_labels(ctx))
            .inc_by(paths.len() as u64);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use crate::plan::OperationKind;
    use crate::policy::TableRef;

    fn ctx<'a>(table: &'a TableRef) -> OperationContext<'a> {
        OperationContext {
            run_id: "run-1",
            table,
            kind: OperationKind::Compact,
            matched_rule: "prod.**",
            reason: "small files",
        }
    }

    #[test]
    fn a_finished_cycle_says_when_and_what_it_could_not_read() {
        let metrics = Metrics::new();
        let now = chrono::Utc::now();
        metrics.cycle_finished(&RunReport {
            started_at: now,
            finished_at: now,
            tables: Vec::new(),
            deferred: Vec::new(),
            outside_window: None,
            unexamined: vec![crate::plan::Unexamined::table(
                &TableRef::new("prod", ["db"], "t"),
                "403",
            )],
        });
        let text = metrics.encode();
        assert!(text.contains("bergman_unexamined{} 1\n"), "{text}");
        let at = format!(
            "bergman_last_cycle_timestamp_seconds{{}} {}\n",
            now.timestamp()
        );
        assert!(text.contains(&at), "{text}");
    }

    #[tokio::test]
    async fn every_outcome_gets_its_own_series() {
        // An operator alerting on failures needs them separable from no-ops,
        // and a run that lost a commit is neither.
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["db"], "t");

        for result in [
            OperationResult::Succeeded {
                detail: "ok".into(),
                changes: Default::default(),
            },
            OperationResult::Failed {
                error: "boom".into(),
            },
            OperationResult::Conflicted {
                detail: "moved".into(),
            },
        ] {
            metrics
                .operation_finished(ctx(&table), &result, Duration::from_secs(2))
                .await;
        }

        let encoded = metrics.encode();
        assert!(encoded.contains(r#"outcome="succeeded""#), "{encoded}");
        assert!(encoded.contains(r#"outcome="failed""#), "{encoded}");
        assert!(encoded.contains(r#"outcome="conflicted""#), "{encoded}");
        // Durations land in the histogram now rather than in a method nobody
        // called.
        assert!(
            encoded.contains("bergman_operation_duration_seconds"),
            "{encoded}"
        );
    }

    #[tokio::test]
    async fn deletions_are_counted_when_announced() {
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["db"], "t");

        metrics
            .deleting_files(ctx(&table), &["a".into(), "b".into(), "c".into()])
            .await
            .unwrap();

        let encoded = metrics.encode();
        assert!(
            encoded.contains("bergman_files_deletion_announced"),
            "{encoded}"
        );
        assert!(encoded.contains("3"), "{encoded}");
    }

    #[tokio::test]
    async fn the_namespace_label_is_capped_rather_than_trusted() {
        // "A deployment has tens of namespaces" is an assumption, and it is
        // wrong for exactly the layouts that need maintenance most — a
        // namespace per tenant or per day. Unbounded, this label reproduces the
        // table-label outage one level up.
        let metrics = Metrics::new();

        for i in 0..(MAX_NAMESPACE_SERIES + 50) {
            let table = TableRef::new("prod", [format!("tenant_{i}")], "events");
            metrics
                .operation_finished(
                    ctx(&table),
                    &OperationResult::Succeeded {
                        detail: "ok".into(),
                        changes: Default::default(),
                    },
                    Duration::from_secs(1),
                )
                .await;
        }

        let encoded = metrics.encode();
        let distinct = encoded
            .lines()
            .filter(|line| line.starts_with("bergman_operations_total{"))
            .filter(|line| line.contains(r#"outcome="succeeded""#))
            .count();
        assert_eq!(
            distinct,
            MAX_NAMESPACE_SERIES + 1,
            "the cap plus one shared overflow series, got {distinct}"
        );

        // The first namespaces keep their own identity...
        assert!(encoded.contains(r#"namespace="tenant_0""#), "{encoded}");
        // ...and the ones past the cap share a label no real namespace can
        // collide with, rather than silently disappearing.
        assert!(
            encoded.contains(&format!(r#"namespace="{OVERFLOW_NAMESPACE}""#)),
            "{encoded}"
        );
    }

    #[tokio::test]
    async fn a_namespace_never_moves_between_its_series_and_the_shared_one() {
        // First-come is arbitrary, but it has to be *stable*: a namespace that
        // drifted into the overflow bucket partway through would make its own
        // counter appear to stop.
        let metrics = Metrics::new();
        let early = TableRef::new("prod", ["first"], "t");

        let record = async |table: &TableRef| {
            metrics
                .operation_finished(
                    ctx(table),
                    &OperationResult::Succeeded {
                        detail: "ok".into(),
                        changes: Default::default(),
                    },
                    Duration::from_secs(1),
                )
                .await;
        };

        record(&early).await;
        for i in 0..(MAX_NAMESPACE_SERIES + 50) {
            record(&TableRef::new("prod", [format!("later_{i}")], "t")).await;
        }
        record(&early).await;

        let encoded = metrics.encode();
        let line = encoded
            .lines()
            .find(|l| l.contains(r#"namespace="first""#) && l.contains(r#""succeeded""#))
            .unwrap_or_else(|| panic!("the early namespace lost its series:\n{encoded}"));
        assert!(
            line.trim_end().ends_with(" 2"),
            "both observations must land on the same series: {line}"
        );
    }

    #[tokio::test]
    async fn the_output_is_openmetrics_text_format() {
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["db"], "t");
        metrics
            .operation_finished(
                ctx(&table),
                &OperationResult::Succeeded {
                    detail: "ok".into(),
                    changes: Default::default(),
                },
                Duration::from_secs(1),
            )
            .await;

        let encoded = metrics.encode();
        assert!(encoded.contains("# HELP bergman_operations"), "{encoded}");
        assert!(encoded.contains("# TYPE bergman_operations"), "{encoded}");
        // OpenMetrics requires the terminator, and a scraper rejects an
        // exposition without it.
        assert!(encoded.trim_end().ends_with("# EOF"), "{encoded}");
    }

    #[test]
    fn an_empty_registry_is_still_a_valid_exposition() {
        // A family with no series emits no HELP or TYPE — that is Prometheus
        // behaviour, not a bug — so a scrape before the first cycle is a
        // well-formed empty document rather than an error.
        let encoded = Metrics::new().encode();
        assert_eq!(encoded.trim_end(), "# EOF");
    }

    #[tokio::test]
    async fn no_label_is_unbounded() {
        // The property the whole module is designed around. A time series is
        // created per label combination and kept forever, so an unbounded label
        // is an outage of the monitoring system caused by the tool that was
        // supposed to be watching. Both tempting ones — the table and the rule —
        // are absent, and their facts live in the audit trail instead.
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["analytics", "web"], "events");

        metrics
            .operation_finished(
                ctx(&table),
                &OperationResult::Succeeded {
                    detail: "ok".into(),
                    changes: Default::default(),
                },
                Duration::from_secs(1),
            )
            .await;
        metrics
            .deleting_files(ctx(&table), &["a".into()])
            .await
            .unwrap();

        let encoded = metrics.encode();
        assert!(
            !encoded.contains(r#"table="#),
            "table is unbounded: {encoded}"
        );
        assert!(!encoded.contains("matched_rule"), "{encoded}");
        assert!(!encoded.contains("prod.analytics.web.events"), "{encoded}");

        // The bounded grain survives, and it is the one an alert groups by.
        assert!(encoded.contains(r#"catalog="prod""#), "{encoded}");
        assert!(
            encoded.contains(r#"namespace="analytics.web""#),
            "{encoded}"
        );
    }

    #[tokio::test]
    async fn the_deletion_counter_does_not_invent_an_outcome() {
        // Files announced for deletion have no outcome of their own. Putting
        // them under `outcome="attempted"` alongside the real outcomes would
        // silently corrupt any `sum by (outcome)` an operator writes.
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["db"], "t");
        metrics
            .deleting_files(ctx(&table), &["a".into()])
            .await
            .unwrap();

        let encoded = metrics.encode();
        assert!(
            encoded.contains("bergman_files_deletion_announced"),
            "{encoded}"
        );
        assert!(!encoded.contains("attempted"), "{encoded}");
    }

    #[tokio::test]
    async fn a_first_failure_is_an_increase_and_not_a_new_series() {
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["db"], "t");
        let ok = OperationResult::NoOp { detail: "".into() };
        metrics
            .operation_finished(ctx(&table), &ok, Duration::from_secs(1))
            .await;
        let encoded = metrics.encode();
        for outcome in OUTCOMES {
            let count = u8::from(outcome == "no-op");
            let line = format!(r#"operation="compact",outcome="{outcome}"}} {count}"#);
            assert!(encoded.contains(&line), "{line} is not in\n{encoded}");
        }
    }

    /// One succeeded operation carrying every figure, each a different number.
    async fn recorded() -> String {
        let metrics = Metrics::new();
        let result = OperationResult::Succeeded {
            detail: "ok".into(),
            changes: Changes {
                data_files_read: Some(101),
                data_bytes_read: Some(102),
                data_files_written: Some(103),
                data_bytes_written: Some(104),
                delete_files_retired: Some(105),
                manifests_before: Some(116),
                manifests_after: Some(10),
                snapshots_expired: Some(107),
                files_deleted: Some(108),
                bytes_deleted: Some(109),
            },
        };
        let table = TableRef::new("prod", ["db"], "orders");
        metrics
            .operation_finished(ctx(&table), &result, Duration::from_secs(1))
            .await;
        metrics.encode()
    }

    #[tokio::test]
    async fn every_figure_an_operation_reports_is_counted_without_naming_the_table() {
        let encoded = recorded().await;
        for (n, (name, ..)) in (101..).zip(CHANGES) {
            let line =
                format!(r#"{name}_total{{catalog="prod",namespace="db",operation="compact"}} {n}"#);
            assert!(encoded.contains(&line), "{line} is not in\n{encoded}");
        }
        assert!(!encoded.contains("orders"), "{encoded}");
    }

    #[tokio::test]
    async fn a_figure_an_operation_does_not_have_is_absent_rather_than_zero() {
        let metrics = Metrics::new();
        let table = TableRef::new("prod", ["db"], "t");
        let result = OperationResult::Succeeded {
            detail: "ok".into(),
            changes: Changes {
                snapshots_expired: Some(2),
                ..Default::default()
            },
        };
        metrics
            .operation_finished(ctx(&table), &result, Duration::from_secs(1))
            .await;
        let encoded = metrics.encode();
        assert!(encoded.contains("bergman_snapshots_expired_total{"));
        assert!(!encoded.contains("bergman_data_files_read_total{"));
    }

    /// The shipped dashboard: a panel over a metric that was renamed is blank
    /// rather than broken, and nobody notices a blank panel.
    #[tokio::test]
    async fn the_grafana_dashboard_queries_only_what_the_exposition_has() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/packaging/grafana/bergman.json"
        );
        let text = std::fs::read_to_string(path).unwrap();
        let dashboard: serde_json::Value = serde_json::from_str(&text).unwrap();
        let encoded = recorded().await;

        let mut queries: Vec<&str> = dashboard["templating"]["list"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["definition"].as_str())
            .collect();
        for panel in dashboard["panels"].as_array().unwrap() {
            for target in panel["targets"].as_array().unwrap() {
                queries.push(target["expr"].as_str().unwrap());
            }
        }

        let mut names = 0;
        for query in queries {
            assert!(
                !query.contains("table=") && !query.contains("(table"),
                "{query}"
            );
            for name in query
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .filter(|word| word.starts_with("bergman_"))
            {
                names += 1;
                assert!(
                    encoded.contains(&format!("{name}{{")),
                    "{name} is queried and not exposed"
                );
            }
        }
        assert!(names > 10, "found only {names} metric names to check");
    }
}
