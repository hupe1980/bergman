//! The engine: the public entry point the CLI and every embedder drive.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt};
use iceberg::Catalog;
use uuid::Uuid;

use crate::catalog::{CatalogConfig, DiscoveredTable, Discovery};
use crate::commit::TableCommitter;
use crate::error::{Error, Result};
use crate::health::TableHealth;
use crate::obs::{MaintenanceObserver, NoopObserver, OperationContext};
use crate::ops::store::{ObjectStore, OpendalStore};
use crate::plan::{
    Evaluation, Inspection, MaintenancePlan, OperationKind, OperationOutcome, OperationResult,
    PlanContext, RunReport, TableOutcome, TablePlan, TableWhy, Uneventful, UneventfulReason,
    Unexamined, evaluate,
};
use crate::policy::{Cadence, Config, Decision, EffectivePolicy, Policy, TableFacts, TableRef};

/// A configured maintenance engine.
///
/// Holds connected catalogs and a compiled policy. Construction connects; every
/// method after that is a plain `async fn` on the caller's runtime.
#[derive(Debug)]
pub struct Bergman {
    policy: Policy,
    catalogs: Vec<ConnectedCatalog>,
    observer: Arc<dyn MaintenanceObserver>,
    /// What this process remembers of each table it has examined.
    ///
    /// The only mutable state the engine holds, and none of it is needed for
    /// correctness: losing it costs one extra listing per table.
    known: Mutex<HashMap<TableRef, Known>>,
}

/// What one process remembers of one table.
#[derive(Debug, Default)]
struct Known {
    /// Where it lives, for the *cheap half* of orphan removal's nested-table
    /// check (see [`crate::ops::orphans`], check 5).
    ///
    /// Structurally incomplete: a table no rule matches, one a rule skips, or
    /// one that failed to load is absent, and a deliberately excluded table is
    /// the one most likely to be nested somewhere it should not be. The check
    /// that has to hold is [`crate::ops::orphans::nested_table_root`], which
    /// reads the listing the scan is walking anyway; this one can only refuse
    /// before a single object is listed.
    location: Option<String>,
    /// When it was last scanned for orphans; see
    /// [`PlanContext::last_orphan_scan`].
    scanned_at: Option<DateTime<Utc>>,
    /// Why that scan was refused or failed. The next one is a day away by
    /// default, and until then nothing else would say so.
    scan_problem: Option<String>,
}

#[derive(Debug)]
struct ConnectedCatalog {
    config: CatalogConfig,
    /// The read client. It and `committer` present one token from one source
    /// (see [`crate::catalog::CatalogConnection`]).
    client: Arc<dyn Catalog>,
    /// Bergman's own commit path, for the operations `iceberg::Transaction`
    /// cannot express (see [`crate::commit`]).
    committer: Arc<dyn TableCommitter>,
    /// The catalog's own maintenance policy, when it is a policy source.
    policy: Option<Arc<crate::catalog::polaris::PolarisPolicies>>,
}

/// Which of a catalog's tables a plan covers.
///
/// The ways a cycle is scoped, named here so `plan_where` is one function
/// rather than four.
enum Selection {
    /// Every table the catalogs hold.
    All,
    /// Every table one pattern matches.
    Matching(crate::policy::TableMatcher),
    /// Every table evaluated at one of these cadences.
    Due(BTreeSet<Cadence>),
    /// Exactly these.
    Named(BTreeSet<TableRef>),
}

impl Selection {
    fn keep(&self, table: &TableRef, policy: &Policy) -> bool {
        match self {
            Self::All => true,
            Self::Matching(matcher) => matcher.matches(table),
            Self::Due(due) => policy.cadence(table).is_some_and(|c| due.contains(&c)),
            Self::Named(wanted) => wanted.contains(table),
        }
    }
}

/// What one table's examination concluded.
enum Outcome {
    /// There is work to do.
    Work(Box<TablePlan>),
    /// There is not, and this is why.
    Nothing(UneventfulReason),
    /// It could not be examined.
    Failed(Error),
}

/// One table's effective policy, as `bergman policy explain` reports it.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PolicyExplanation {
    /// The table asked about.
    pub table: TableRef,
    /// What policy says about it.
    pub decision: Decision,
    /// Why the table's own properties, and its catalog's policy, are not in
    /// the answer. `None` when they are.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unread: Option<String>,
}

/// How a table that failed to examine is reported: not at all when the catalog
/// says it no longer exists, since dropping a table is not a fault in it.
fn unexamined(table: &TableRef, error: &Error) -> Option<Unexamined> {
    (!error.is_not_found()).then(|| Unexamined::table(table, error))
}

/// Builder for [`Bergman`].
#[derive(Debug)]
pub struct BergmanBuilder {
    config: Config,
    observer: Arc<dyn MaintenanceObserver>,
}

impl BergmanBuilder {
    /// Start from a configuration.
    pub fn new(config: Config) -> Self {
        Self {
            config,
            observer: Arc::new(NoopObserver),
        }
    }

    /// Attach an observer.
    ///
    /// This is the extension point: metrics, approval gates, an event bus.
    /// See [`crate::obs::MaintenanceObserver`].
    pub fn with_observer(mut self, observer: Arc<dyn MaintenanceObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Validate the configuration and connect to every catalog.
    pub async fn build(self) -> Result<Bergman> {
        let policy = self.config.validate()?;

        let mut catalogs = Vec::with_capacity(self.config.catalogs.len());
        for config in &self.config.catalogs {
            let connection = config.connect().await?;
            catalogs.push(ConnectedCatalog {
                config: config.clone(),
                client: connection.client,
                committer: connection.committer,
                policy: connection.policy,
            });
        }

        Ok(Bergman {
            policy,
            catalogs,
            observer: self.observer,
            known: Mutex::new(HashMap::new()),
        })
    }
}

impl Bergman {
    /// Connect with the default observer.
    pub async fn new(config: Config) -> Result<Self> {
        BergmanBuilder::new(config).build().await
    }

    /// Start a builder.
    pub fn builder(config: Config) -> BergmanBuilder {
        BergmanBuilder::new(config)
    }

    /// The compiled policy.
    pub fn policy(&self) -> &Policy {
        &self.policy
    }

    /// The names of the configured catalogs.
    pub fn catalogs(&self) -> impl Iterator<Item = &str> {
        self.catalogs.iter().map(|c| c.config.name.as_str())
    }

    /// Examine every discovered table. Reads only.
    ///
    /// Useful before Bergman is trusted to write anything: it answers "what is
    /// wrong with my tables" without changing one.
    pub async fn inspect(&self) -> Inspection {
        self.inspect_where(&Selection::All).await
    }

    /// Examine only the tables a pattern matches. Reads only.
    ///
    /// Scopes the *examination*, not the output. A table the pattern excludes
    /// is never read at all, which is what makes "what is wrong with this one
    /// namespace" cost a namespace's manifests rather than the warehouse's.
    pub async fn inspect_matching(&self, pattern: &str) -> Result<Inspection> {
        let matcher = crate::policy::TableMatcher::new(pattern)
            .map_err(|e| Error::config(format!("{pattern:?}: {e}")))?;
        Ok(self.inspect_where(&Selection::Matching(matcher)).await)
    }

    async fn inspect_where(&self, selection: &Selection) -> Inspection {
        // One reading for the whole sweep, so two tables examined a minute apart
        // are still reported as of the same moment.
        let now = Utc::now();
        let mut out = Inspection::default();
        let limit = self.policy.limits().max_parallel_tables.max(1);

        for catalog in &self.catalogs {
            let discovered = self.select(catalog, selection).await;
            out.unexamined.extend(discovered.unexamined);

            // Same bounded concurrency `plan` uses: this is the same burst of
            // small metadata reads, and doing them one table at a time would
            // make inspecting a large catalog take minutes for no reason.
            let examined: Vec<(TableRef, Result<TableHealth>)> = stream::iter(discovered.tables)
                .map(|d| async move {
                    let health = self
                        .examine(catalog, &d.table, now)
                        .await
                        .map(|(health, _)| health);
                    (d.table, health)
                })
                .buffer_unordered(limit)
                .collect()
                .await;

            for (table, health) in examined {
                match health {
                    Ok(health) => out.tables.push(health),
                    // One unreadable table does not stop the sweep. A tool that
                    // aborted on the first permission error would never finish
                    // in a real deployment.
                    Err(e) => out.unexamined.extend(unexamined(&table, &e)),
                }
            }
        }

        // Completion order is whatever the concurrency produced; sorting makes
        // `bergman inspect` stable between runs.
        out.tables.sort_by(|a, b| a.table.cmp(&b.table));
        out
    }

    /// The tables of one catalog a selection covers.
    ///
    /// Named tables are addressed directly, so reacting to one commit costs no
    /// listing. `namespaces` still applies: it says which subtree this
    /// deployment maintains, however a table came to its attention.
    async fn select(&self, catalog: &ConnectedCatalog, selection: &Selection) -> Discovery {
        let Selection::Named(wanted) = selection else {
            let mut found = crate::catalog::discover(&catalog.config, &catalog.client).await;
            // Dropped and renamed tables are forgotten, or a renamed one would
            // forever count as another table at its own location. Only a whole
            // listing says a table is gone.
            if found.unexamined.is_empty() {
                let listed: HashSet<&TableRef> = found.tables.iter().map(|d| &d.table).collect();
                self.known().retain(|table, _| {
                    table.catalog != catalog.config.name || listed.contains(table)
                });
            }
            found
                .tables
                .retain(|d| selection.keep(&d.table, &self.policy));
            return found;
        };

        let mut found = Discovery::default();
        for table in wanted {
            if table.catalog != catalog.config.name || !catalog.config.holds(&table.namespace) {
                continue;
            }
            match crate::catalog::to_table_ident(table) {
                Ok(ident) => found.tables.push(DiscoveredTable {
                    table: table.clone(),
                    ident,
                }),
                Err(e) => found.unexamined.push(Unexamined::table(table, e)),
            }
        }
        found
    }

    /// Every table the configured catalogs hold.
    ///
    /// Discovery only — no table's metadata is read. That is the difference
    /// between this and [`Bergman::inspect`], and it is the whole point:
    /// answering "which tables does my policy match" should cost a catalog
    /// listing, not a manifest walk of every table in the warehouse.
    ///
    /// An error when any namespace could not be listed: a short list would read
    /// as the whole one.
    pub async fn tables(&self) -> Result<Vec<TableRef>> {
        let mut out = Vec::new();
        for catalog in &self.catalogs {
            let discovered = crate::catalog::discover(&catalog.config, &catalog.client).await;
            if let Some(missed) = discovered.unexamined.first() {
                return Err(Error::config(format!(
                    "{missed} could not be listed: {}",
                    missed.error
                )));
            }
            out.extend(discovered.tables.into_iter().map(|d| d.table));
        }
        out.sort();
        Ok(out)
    }

    /// Build a maintenance plan. Reads only.
    ///
    /// `plan` and [`Bergman::run`] build the identical plan through this method;
    /// `run` then executes it. That is what makes `bergman plan` a true preview
    /// rather than a separate code path that might disagree.
    pub async fn plan(&self) -> MaintenancePlan {
        self.plan_where(&Selection::All, false).await
    }

    /// Plan only the tables evaluated at one of these cadences.
    ///
    /// What a daemon's timer means. A rule asking to be evaluated every five
    /// minutes should cost five-minute evaluation of *its* tables, not of every
    /// table a deployment holds.
    pub async fn plan_due(&self, due: BTreeSet<Cadence>) -> MaintenancePlan {
        self.plan_where(&Selection::Due(due), false).await
    }

    /// Plan only the tables a pattern matches.
    pub async fn plan_matching(&self, pattern: &str) -> Result<MaintenancePlan> {
        let matcher = crate::policy::TableMatcher::new(pattern)
            .map_err(|e| Error::policy(format!("{pattern:?}: {e}")))?;
        Ok(self.plan_where(&Selection::Matching(matcher), false).await)
    }

    /// Plan only the tables named.
    ///
    /// What an event-driven cycle wants: reacting to one table's commit should
    /// not list a catalog of thousands, and does not. A table the catalog no
    /// longer has is absent from the plan.
    pub async fn plan_tables(&self, tables: &[TableRef]) -> MaintenancePlan {
        let wanted = Selection::Named(tables.iter().cloned().collect());
        self.plan_where(&wanted, false).await
    }

    /// Plan the tables a pattern matches, with compaction rewriting **every**
    /// file of every settled partition rather than the ones a trigger selects.
    ///
    /// For what no trigger can see: applying a new sort order or codec to files
    /// already at target size, or replacing files whose metadata is wrong. The
    /// policy still decides whether a table is compacted at all, and the byte
    /// budget still applies. Repeating it repeats the work.
    pub async fn plan_rewriting_all(&self, pattern: &str) -> Result<MaintenancePlan> {
        let matcher = crate::policy::TableMatcher::new(pattern)
            .map_err(|e| Error::policy(format!("{pattern:?}: {e}")))?;
        Ok(self.plan_where(&Selection::Matching(matcher), true).await)
    }

    /// Say why each operation is, or is not, planned for one table: the
    /// measurement, the threshold it was held against, and the layer that set
    /// it. Reads only.
    ///
    /// The verdicts come from the evaluation [`Self::plan`] builds its
    /// operations from, so the two cannot disagree.
    pub async fn why(&self, table: &TableRef) -> Result<TableWhy> {
        let catalog = self.catalog_holding(table)?;
        let not_maintained = |reason| TableWhy {
            table: table.clone(),
            matched_rule: None,
            not_maintained: Some(reason),
            operations: Vec::new(),
            notes: Vec::new(),
        };

        let now = Utc::now();
        let (health, decision) = self.examine(catalog, table, now).await?;
        let policy = match decision {
            Decision::Unmatched => return Ok(not_maintained(UneventfulReason::Unmatched)),
            Decision::Skip { pattern } => {
                return Ok(not_maintained(UneventfulReason::Skipped { pattern }));
            }
            Decision::Maintain(policy) => policy,
        };

        let mut why = self
            .evaluate(&health, &policy, false, now)
            .into_why(table, &policy);
        if !self.policy.window_is_open(now)
            && let Some(window) = self.policy.window()
        {
            why.notes.push(format!(
                "nothing runs now: outside the maintenance window {window}"
            ));
        }
        if let Some(budget) = self.policy.limits().max_rewrite_bytes_per_run {
            why.notes.push(format!(
                "compaction shares limits.max_rewrite_bytes_per_run ({}) with every other \
                 table in the cycle, most fragmented first",
                crate::util::human_bytes(budget)
            ));
        }
        Ok(why)
    }

    /// Judge one table, with what this process remembers about it.
    fn evaluate(
        &self,
        health: &TableHealth,
        policy: &EffectivePolicy,
        rewrite_all: bool,
        now: DateTime<Utc>,
    ) -> Evaluation {
        let known = self.known();
        let known = known.get(&health.table);
        let context = PlanContext {
            last_orphan_scan: known.and_then(|k| k.scanned_at),
            rewrite_all,
        };
        let mut evaluation = evaluate(health, policy, context, now);
        if let Some(problem) = known.and_then(|k| k.scan_problem.as_ref())
            && !evaluation.plans(OperationKind::RemoveOrphans)
        {
            evaluation.note(format!(
                "the last orphan scan removed nothing, and the next one is \
                 orphans.min_interval after it: {problem}"
            ));
        }
        evaluation
    }

    fn known(&self) -> MutexGuard<'_, HashMap<TableRef, Known>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn plan_where(&self, selection: &Selection, rewrite_all: bool) -> MaintenancePlan {
        let now = Utc::now();
        let mut tables = Vec::new();
        let mut uneventful = Vec::new();
        let mut missed = Vec::new();

        for catalog in &self.catalogs {
            let discovered = self.select(catalog, selection).await;
            missed.extend(discovered.unexamined);

            // Bounded concurrency across tables: the analysis is a burst of
            // small metadata reads, and doing them one table at a time would
            // make a large catalog take minutes for no reason.
            let limit = self.policy.limits().max_parallel_tables.max(1);

            // One pass. Each table is discovered once and examined at most
            // once, and the same examination answers both "is there work?" and
            // "if not, why not?" — the two questions are the same metadata
            // read, and asking twice would double the cost of every healthy
            // table, which is most of them.
            let outcomes: Vec<(TableRef, Outcome)> = stream::iter(discovered.tables)
                .map(|d| async move {
                    let outcome = self
                        .examine_for_plan(catalog, &d.table, now, rewrite_all)
                        .await;
                    (d.table, outcome)
                })
                .buffer_unordered(limit)
                .collect()
                .await;

            for (table, outcome) in outcomes {
                match outcome {
                    Outcome::Work(plan) => tables.push(*plan),
                    Outcome::Nothing(reason) => uneventful.push(Uneventful { table, reason }),
                    // One unreadable table does not stop the sweep, and the
                    // reason reaches the plan rather than only a log line.
                    Outcome::Failed(e) => missed.extend(unexamined(&table, &e)),
                }
            }
        }

        // Sorted rather than left in completion order, so two plans of an
        // unchanged catalog are identical and a diff between them reads as a
        // change in the world.
        tables.sort_by(|a, b| a.table.cmp(&b.table));
        uneventful.sort_by(|a, b| a.table.cmp(&b.table));

        let mut plan = MaintenancePlan {
            generated_at: now,
            tables,
            uneventful,
            unexamined: missed,
            deferred: Vec::new(),
        };

        if let Some(budget) = self.policy.limits().max_rewrite_bytes_per_run {
            let deferred = plan.apply_budget(budget);
            if !deferred.is_empty() {
                // Never silent: a truncated plan that said nothing would read
                // as a complete one.
                tracing::info!(
                    deferred = deferred.len(),
                    budget,
                    "byte budget exhausted; some tables deferred to the next cycle"
                );
            }
            plan.deferred = deferred;
        }

        plan
    }

    /// Execute a plan.
    ///
    /// The first method that writes anything.
    ///
    /// Nothing that goes wrong with one table stops the others, so there is no
    /// error to return: the report says what happened to each, and
    /// [`RunReport::needs_attention`] whether somebody has to look.
    pub async fn run(&self, plan: &MaintenancePlan) -> RunReport {
        let run_id = Uuid::new_v4().to_string();
        let started_at = Utc::now();

        // A window governs when work *begins*. A cycle already under way runs
        // to completion: stopping mid-rewrite at the window's edge would leave
        // files written and uncommitted, which is worse than finishing.
        if let Some(window) = self.policy.window()
            && !window.contains(started_at)
        {
            tracing::info!(%window, "outside the maintenance window; nothing will run");
            let (waiting, noted): (Vec<_>, Vec<_>) = plan.tables.iter().partition(|t| t.has_work());
            return RunReport {
                started_at,
                finished_at: Utc::now(),
                tables: noted.into_iter().map(|t| t.outcome(Vec::new())).collect(),
                deferred: waiting.into_iter().map(|t| t.table.clone()).collect(),
                outside_window: Some(window.to_string()),
                unexamined: plan.unexamined.clone(),
            };
        }

        // Tables are maintained concurrently, bounded by `max_parallel_tables`.
        // Operations *within* a table stay strictly ordered — compact, then
        // rewrite manifests, then expire, then remove orphans — because that
        // ordering is a correctness property, not a preference (see
        // `OperationKind`). Two different tables share nothing but the object
        // store, so nothing is serialised between them.
        let limit = self.policy.limits().max_parallel_tables.max(1);
        let run_id = run_id.as_str();
        let mut outcomes: Vec<TableOutcome> = stream::iter(&plan.tables)
            .map(|table_plan| async move {
                let catalog = self.catalog_for(&table_plan.table)?;
                self.observer.table_started(&table_plan.table).await;

                let operations = self.run_table(catalog, table_plan, run_id).await;

                Some(table_plan.outcome(operations))
            })
            .buffer_unordered(limit)
            // A table the plan names but no configured catalog holds. It cannot
            // be maintained and it is not a failure of this run.
            .filter_map(|outcome| async move { outcome })
            .collect()
            .await;

        // Completion order is whatever the concurrency produced; sorting makes
        // one run's report comparable with the next.
        outcomes.sort_by(|a, b| a.table.cmp(&b.table));

        RunReport {
            started_at,
            finished_at: Utc::now(),
            tables: outcomes,
            // Carried through from the plan, so a budgeted run reports what it
            // did not get to rather than looking complete.
            deferred: plan.deferred.clone(),
            outside_window: None,
            unexamined: plan.unexamined.clone(),
        }
    }

    /// Resolve one table's effective policy, for `bergman policy explain`.
    ///
    /// A table that cannot be read is still explained, from the rules and
    /// defaults alone, and [`PolicyExplanation::unread`] says that is what the
    /// answer rests on.
    pub async fn explain(&self, table: &TableRef) -> Result<PolicyExplanation> {
        let catalog = self.catalog_holding(table)?;

        let read = async {
            let loaded = self.load(catalog, table).await?;
            self.facts(catalog, table, &loaded).await
        };
        let (facts, unread) = match read.await {
            Ok(facts) => (facts, None),
            Err(e) => (TableFacts::unknown(), Some(e.to_string())),
        };

        Ok(PolicyExplanation {
            table: table.clone(),
            decision: self.policy.decide(table, &facts),
            unread,
        })
    }

    async fn run_table(
        &self,
        catalog: &ConnectedCatalog,
        table_plan: &TablePlan,
        run_id: &str,
    ) -> Vec<OperationOutcome> {
        let mut outcomes = Vec::new();

        for operation in &table_plan.operations {
            let started = std::time::Instant::now();

            // The approval gate. An observer that says no turns the operation
            // into a refusal, which is reported and needs attention.
            let ctx = OperationContext {
                run_id,
                table: &table_plan.table,
                kind: operation.kind,
                matched_rule: &table_plan.policy.matched_rule,
                reason: &operation.reason,
            };

            if !self.observer.operation_starting(ctx).await {
                let result = OperationResult::Refused {
                    reason: "vetoed by observer".into(),
                };
                self.observer
                    .operation_finished(ctx, &result, started.elapsed())
                    .await;
                outcomes.push(OperationOutcome {
                    kind: operation.kind,
                    reason: operation.reason.clone(),
                    result,
                    duration: started.elapsed(),
                });
                continue;
            }

            // One place, because every operation passes through it and a
            // deadline enforced on three of four is not a deadline. Cancelling
            // is safe by construction: maintenance is crash-only, so a rewrite
            // dropped part-way leaves files nothing references — which is what
            // the orphan scanner reclaims — and a commit is one atomic request,
            // so it either happened or did not.
            //
            // Compaction gets the deadline as well, and stops by itself with a
            // report of the groups it committed; its own timer is polled first.
            let limit = self.policy.limits().operation_timeout;
            let deadline = limit.and_then(|limit| tokio::time::Instant::now().checked_add(limit));
            let attempt = self.execute(catalog, table_plan, ctx, operation, deadline);
            let outcome = match limit.zip(deadline) {
                Some((limit, deadline)) => match tokio::time::timeout_at(deadline, attempt).await {
                    Ok(outcome) => outcome,
                    Err(_) => Err(Error::Timeout {
                        table: table_plan.table.to_string(),
                        operation: operation.kind.as_str(),
                        after: limit,
                    }),
                },
                None => attempt.await,
            };

            let result = outcome.unwrap_or_else(|e| match e {
                Error::Refused { reason, .. } => OperationResult::Refused { reason },
                other if other.is_replan() => OperationResult::Conflicted {
                    detail: other.to_string(),
                },
                other => OperationResult::Failed {
                    error: other.to_string(),
                },
            });

            if operation.kind == OperationKind::RemoveOrphans {
                self.known()
                    .entry(table_plan.table.clone())
                    .or_default()
                    .scan_problem = match &result {
                    OperationResult::Refused { reason } => Some(reason.clone()),
                    OperationResult::Failed { error } => Some(error.clone()),
                    _ => None,
                };
            }

            self.observer
                .operation_finished(ctx, &result, started.elapsed())
                .await;

            outcomes.push(OperationOutcome {
                kind: operation.kind,
                reason: operation.reason.clone(),
                result,
                duration: started.elapsed(),
            });
        }

        outcomes
    }

    async fn execute(
        &self,
        catalog: &ConnectedCatalog,
        table_plan: &TablePlan,
        ctx: OperationContext<'_>,
        #[cfg_attr(not(feature = "compaction"), allow(unused_variables))]
        operation: &crate::plan::Operation,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<OperationResult> {
        // Loaded here and not once per table: the operation before this one has
        // usually moved it, and may have deleted files the older copy names. It
        // also brings fresh vended credentials after a long rewrite.
        let table = match self.load(catalog, &table_plan.table).await {
            Err(e) if e.is_not_found() => {
                return Ok(OperationResult::NoOp {
                    detail: "the table no longer exists".into(),
                });
            }
            loaded => &loaded?,
        };
        let now = Utc::now();
        let ident = crate::catalog::to_table_ident(&table_plan.table)?;
        let env = crate::ops::OpEnv {
            io_concurrency: self.policy.limits().io_concurrency,
            compaction_parallelism: self
                .policy
                .limits()
                .compaction_parallelism
                .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get())),
            table,
            ident: &ident,
            loader: &catalog.client,
            committer: catalog.committer.as_ref(),
            observer: self.observer.as_ref(),
            ctx,
            now,
            max_deletes_per_run: self.policy.limits().max_deletes_per_run,
            deadline,
        };

        match ctx.kind {
            OperationKind::ExpireSnapshots => {
                crate::ops::expire::run(&env, &table_plan.policy.snapshots).await
            }
            OperationKind::RemoveOrphans => {
                let store = self.object_store(catalog, table)?;
                let siblings = self.other_locations(&table_plan.table);

                // Recorded before the scan rather than after: a scan that
                // failed halfway through still listed the location, which is
                // the cost the cadence exists to bound.
                self.known()
                    .entry(table_plan.table.clone())
                    .or_default()
                    .scanned_at = Some(now);

                crate::ops::orphans::run(
                    &env,
                    store.as_ref(),
                    &table_plan.policy.orphans,
                    &siblings,
                )
                .await
            }
            OperationKind::RewriteManifests => {
                crate::ops::manifests::run(&env, &table_plan.policy.manifests).await
            }
            // Exactly the partitions the plan named, so `run` rewrites what
            // `plan` displayed rather than re-deciding.
            #[cfg(feature = "compaction")]
            OperationKind::Compact => {
                let settings = &table_plan.policy.compaction;
                let targets: Vec<_> = operation
                    .targets
                    .iter()
                    .map(|t| t.partition.clone())
                    .collect();
                if operation.rewrite_all {
                    crate::ops::compact::run_all(&env, settings, &targets).await
                } else {
                    crate::ops::compact::run(&env, settings, &targets).await
                }
            }

            // Planning stays feature-independent: it is pure, and the plan is a
            // true description of what the table needs whether or not this
            // build can act on it. Reporting the gap here — rather than
            // silently omitting the operation — keeps `plan` honest and tells
            // the operator exactly which feature to rebuild with.
            #[cfg(not(feature = "compaction"))]
            OperationKind::Compact => Ok(OperationResult::Refused {
                reason: "this build has no compaction; rebuild with --features compaction"
                    .to_string(),
            }),
        }
    }

    /// Every other table's location, for orphan removal's nested-table check.
    fn other_locations(&self, table: &TableRef) -> Vec<String> {
        self.known()
            .iter()
            .filter(|(other, _)| *other != table)
            .filter_map(|(_, known)| known.location.clone())
            .collect()
    }

    fn object_store(
        &self,
        catalog: &ConnectedCatalog,
        table: &iceberg::table::Table,
    ) -> Result<Box<dyn ObjectStore>> {
        // The table's own, which are the catalog's properties plus whatever the
        // catalog vended for this table when it was loaded.
        let mut properties = catalog.config.properties.clone();
        properties.extend(table.file_io().config().props().clone());
        Ok(Box::new(OpendalStore::for_location(
            table.metadata().location(),
            &properties,
        )?))
    }

    /// Decide what happens to one table, in one examination.
    async fn examine_for_plan(
        &self,
        catalog: &ConnectedCatalog,
        table: &TableRef,
        now: chrono::DateTime<Utc>,
        rewrite_all: bool,
    ) -> Outcome {
        // A first pass with no table properties: a table no rule matches needs
        // no metadata read at all, which is what keeps a policy scoped to one
        // namespace cheap against a catalog holding thousands of tables.
        match self.policy.decide(table, &TableFacts::unknown()) {
            Decision::Unmatched => return Outcome::Nothing(UneventfulReason::Unmatched),
            Decision::Skip { pattern } => {
                return Outcome::Nothing(UneventfulReason::Skipped { pattern });
            }
            Decision::Maintain(_) => {}
        }

        let (health, decision) = match self.examine(catalog, table, now).await {
            Ok(examined) => examined,
            Err(e) => {
                if e.is_not_found() {
                    self.known().remove(table);
                }
                return Outcome::Failed(e);
            }
        };

        // Re-decided with the table's own properties, which is the layer that
        // can change a threshold — the first pass only established that some
        // rule matches.
        let Decision::Maintain(policy) = decision else {
            return Outcome::Nothing(UneventfulReason::Healthy);
        };

        let evaluation = self.evaluate(&health, &policy, rewrite_all, now);
        let settling = evaluation.is_settling();

        match evaluation.into_plan(&health, &policy) {
            Some(plan) => Outcome::Work(Box::new(plan)),
            // A table with nothing planned is either empty or fine, and those
            // are different situations: "no rule fired" invites a look at the
            // thresholds, "never written to" does not.
            None if health.is_empty() => Outcome::Nothing(UneventfulReason::Empty),
            None if settling => Outcome::Nothing(UneventfulReason::Settling),
            None => Outcome::Nothing(UneventfulReason::Healthy),
        }
    }

    /// Load a table, resolve its policy, and measure it — all against one clock
    /// reading.
    ///
    /// `now` is the caller's, not a fresh `Utc::now()`. Snapshot ages and the
    /// settle-time check are both derived from it, and the planner then compares
    /// what it produced against *its* `now`: two readings inside one examination
    /// can disagree about whether a partition has settled, which is a decision
    /// that reads differently on every run for no reason anyone can see. The
    /// same rule operations follow (see [`crate::ops::OpEnv::now`]).
    async fn examine(
        &self,
        catalog: &ConnectedCatalog,
        table_ref: &TableRef,
        now: DateTime<Utc>,
    ) -> Result<(TableHealth, Decision)> {
        let table = self.load(catalog, table_ref).await?;
        let decision = self
            .policy
            .decide(table_ref, &self.facts(catalog, table_ref, &table).await?);

        // The manifest target size decides which manifests count as
        // undersized, and it comes from the resolved policy — so a table judged
        // under two different policies gives two different answers from one
        // read.
        let target = match &decision {
            Decision::Maintain(p) => p.manifests.target_size.value,
            _ => 8 * 1024 * 1024,
        };

        let health = crate::health::analyze(
            table_ref,
            &table,
            target,
            now,
            self.policy.limits().io_concurrency,
        )
        .await?;

        // Remembered so orphan removal can refuse a table that another table
        // lives inside (see `crate::ops::orphans`, check 5). Recorded here
        // rather than in a separate pass, because every table Bergman will ever
        // maintain comes through this function first.
        self.known().entry(table_ref.clone()).or_default().location = Some(health.location.clone());

        Ok((health, decision))
    }

    /// Everything resolution reads about one table: its own metadata, and the
    /// maintenance policy its catalog holds for it.
    ///
    /// One function for planning and for `policy explain`, so the answer an
    /// operator is shown is the one the plan was made from. A catalog policy
    /// that cannot be read is an error, and the table is reported rather than
    /// maintained under the layers that remain.
    async fn facts(
        &self,
        catalog: &ConnectedCatalog,
        table_ref: &TableRef,
        table: &iceberg::table::Table,
    ) -> Result<TableFacts> {
        let facts = TableFacts::from_metadata(table.metadata());
        match &catalog.policy {
            None => Ok(facts),
            Some(source) => Ok(facts.with_catalog_policy(source.applicable(table_ref).await?)),
        }
    }

    async fn load(
        &self,
        catalog: &ConnectedCatalog,
        table: &TableRef,
    ) -> Result<iceberg::table::Table> {
        let ident = crate::catalog::to_table_ident(table)?;
        catalog.client.load_table(&ident).await.map_err(Error::from)
    }

    /// The catalog a table is in, or an error when this configuration never
    /// maintains it: its catalog is not configured, or its namespace is outside
    /// the ones that catalog is limited to.
    fn catalog_holding(&self, table: &TableRef) -> Result<&ConnectedCatalog> {
        let catalog = self
            .catalog_for(table)
            .ok_or_else(|| Error::config(format!("no catalog named {:?}", table.catalog)))?;
        if !catalog.config.holds(&table.namespace) {
            return Err(Error::config(format!(
                "{table} is outside the namespaces catalog {:?} is limited to",
                table.catalog
            )));
        }
        Ok(catalog)
    }

    fn catalog_for(&self, table: &TableRef) -> Option<&ConnectedCatalog> {
        self.catalogs
            .iter()
            .find(|c| c.config.name == table.catalog)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_configuration_with_no_catalogs_is_refused() {
        let err = Bergman::new(Config::default()).await.unwrap_err();
        assert!(err.to_string().contains("no catalogs"));
    }

    #[tokio::test]
    async fn duplicate_catalog_names_are_refused() {
        // Two catalogs with one name would make two different tables share an
        // identity in plans, audit records and rule matching alike.
        let config = Config::from_toml(
            r#"
            [[catalogs]]
            name = "prod"
            uri = "http://localhost:8181"
            warehouse = "file:///tmp/wh"

            [[catalogs]]
            name = "prod"
            uri = "http://localhost:8182"
            warehouse = "file:///tmp/wh2"
            "#,
        )
        .unwrap();

        let err = Bergman::new(config).await.unwrap_err();
        assert!(err.to_string().contains("more than once"), "got: {err}");
    }
}
