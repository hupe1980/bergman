//! Policy: what maintenance a table should get, and where each value came from.
//!
//! A policy declares *intent*; [`crate::health`] decides whether anything runs.
//!
//! # Layering
//!
//! Every setting resolves through five layers, most specific first:
//!
//! 1. the matching **rule**
//! 2. the config's **`[defaults]`**
//! 3. the **catalog's own policy**, when the catalog is a policy source
//!    ([`catalog`])
//! 4. the **table's own metadata**: its Iceberg properties
//!    (`write.target-file-size-bytes`, …) and its `sort-order`
//! 5. the **Iceberg specification default**, or Bergman's own
//!
//! Resolution records *which* layer answered ([`Provenance`]), which is what
//! `bergman policy explain` prints.

pub mod catalog;
mod matcher;
mod resolve;
mod schedule;
mod settings;
mod window;

pub use matcher::TableMatcher;
pub use resolve::{
    EffectiveCompaction, EffectiveManifests, EffectiveOrphans, EffectivePolicy, EffectiveSnapshots,
    Provenance, Resolved, SortColumn, TableFacts,
};
pub use schedule::parse as parse_schedule;
pub use settings::{
    CompactionSettings, CompactionTrigger, ManifestSettings, OrphanMode, OrphanSettings,
    SnapshotSettings, TableSettings,
};
pub use window::{MaintenanceWindow, next_open};

use std::time::Duration;

use serde::{Deserialize, Serialize};

pub use settings::TableSettings as Settings;

use crate::error::{Error, Result};

/// The smallest age Bergman will ever consider a file orphaned.
///
/// In-flight writers stage data files *before* the commit that references them,
/// so an unreferenced young file is far more likely to be a live write than
/// garbage. Deleting one corrupts a table that was doing nothing wrong.
///
/// This floor is not configurable. It is checked when configuration is
/// validated *and* again in the scanner itself, because the library API lets an
/// embedder build [`OrphanSettings`] directly and a safety rule enforced in only
/// one of two entry points is a safety rule with a hole in it.
pub const MIN_ORPHAN_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// A complete Bergman configuration.
///
/// This is the parsed form of `bergman.toml`. It is also an ordinary Rust value
/// an embedder can construct directly — nothing here reads a file or an
/// environment variable.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The catalogs to discover tables from.
    #[serde(default)]
    pub catalogs: Vec<crate::catalog::CatalogConfig>,

    /// Settings applied to every table that does not override them.
    #[serde(default)]
    pub defaults: TableSettings,

    /// Rules, evaluated in order. The first match wins.
    #[serde(default)]
    pub rules: Vec<Rule>,

    /// Global budgets and concurrency ceilings.
    #[serde(default)]
    pub limits: Limits,
}

/// One rule: a table pattern plus the settings that apply to what it matches.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// A glob over `catalog.namespace.table`, e.g. `prod.analytics.*`.
    ///
    /// Namespaces nest, so `prod.analytics.*` matches `prod.analytics.events`
    /// but not `prod.analytics.web.events`; use `prod.analytics.**` for the
    /// whole subtree. This is the ordinary glob distinction and it is worth
    /// stating because Iceberg namespaces are dotted and the two read alike.
    #[serde(rename = "match")]
    pub pattern: String,

    /// Exclude matching tables from maintenance entirely.
    ///
    /// An explicit exclusion beats an implicit one: a table nobody wrote a rule
    /// for is reported as unmatched, while a table matched by `skip` is
    /// reported as deliberately skipped.
    #[serde(default)]
    pub skip: bool,

    /// Settings for the tables this rule matches.
    #[serde(flatten)]
    pub settings: TableSettings,
}

/// Global ceilings. These bound cost, which is the failure mode naive
/// compaction has: rewriting data you did not need to rewrite can cost more in
/// write amplification than it ever returns in scan savings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// How many tables may be maintained concurrently.
    #[serde(default = "Limits::default_max_parallel_tables")]
    pub max_parallel_tables: usize,

    /// Ceiling on bytes rewritten in one cycle, across all tables.
    ///
    /// When the budget cannot cover everything, tables are ordered
    /// most-fragmented-first and the remainder is reported as deferred — never
    /// silently dropped.
    #[serde(default)]
    pub max_rewrite_bytes_per_run: Option<u64>,

    /// Ceiling on how many files one operation may delete.
    ///
    /// A ceiling on the blast radius of reasoning that turns out to be wrong.
    /// It applies to **every** deletion Bergman performs — orphan removal and
    /// snapshot-expiration cleanup alike — which is why it lives here rather
    /// than under one of them: they share one deleter and therefore one safety
    /// model (see [`crate::ops::delete`]).
    ///
    /// Nothing is lost by hitting it. What is withheld is reported and picked
    /// up by the next pass; what would be lost by *not* having it is the
    /// difference between an incident and a catastrophe.
    #[serde(default = "Limits::default_max_deletes_per_run")]
    pub max_deletes_per_run: usize,

    /// Only start work inside this window, e.g. `22:00-06:00 Europe/Berlin`.
    ///
    /// The timezone is mandatory: a window in local time moves when a replica
    /// is scheduled in another region, and "not during business hours" must not
    /// move. Parsed at startup, so a malformed one is a startup failure.
    #[serde(default)]
    pub maintenance_window: Option<String>,

    /// Give up on one operation after this long.
    ///
    /// Bounds *waiting*, not slow work: a data read has no timeout of its own, so
    /// an object store that accepts a connection and never answers would hold a
    /// rewrite forever. Cancelling is safe — a killed rewrite leaves only files
    /// nothing references.
    ///
    /// **Absent by default**: the right value depends on the largest group a
    /// deployment rewrites.
    #[serde(default, with = "humantime_serde::option")]
    pub operation_timeout: Option<Duration>,

    /// How many object-store requests one operation keeps in flight.
    ///
    /// Bounds reading a table's manifests and deleting files. Both are dominated
    /// by round trips, so the useful number is far above the core count. Lower it
    /// when Bergman shares a service's HTTP connection pool.
    #[serde(default = "Limits::default_io_concurrency")]
    pub io_concurrency: usize,

    /// How many CPU threads one file group's rewrite may use: the
    /// `target_partitions` of its `DataFusion` plan.
    ///
    /// **Absent means the machine's available parallelism.** It does not raise the
    /// memory ceiling: the spill pool is shared across threads, so more threads
    /// means more spilling under pressure.
    ///
    /// Set it to 1 in a container pinned to one core, or where maintenance must
    /// stay out of a co-tenant's way.
    #[serde(default)]
    pub compaction_parallelism: Option<usize>,
}

impl Limits {
    fn default_max_parallel_tables() -> usize {
        4
    }

    fn default_max_deletes_per_run() -> usize {
        100_000
    }

    fn default_io_concurrency() -> usize {
        32
    }

    /// Validate what can be checked without contacting anything.
    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_parallel_tables == 0 {
            return Err(Error::policy(
                "limits.max_parallel_tables is 0, which would maintain no table at all",
            ));
        }
        if self.max_deletes_per_run == 0 {
            return Err(Error::policy(
                "limits.max_deletes_per_run is 0, which would delete nothing while still \
                 paying for every listing; set orphans.mode = \"dry-run\" and \
                 snapshots.delete_files = false to report without deleting",
            ));
        }
        if self.compaction_parallelism == Some(0) {
            return Err(Error::policy(
                "limits.compaction_parallelism is 0; omit it for the machine's parallelism, \
                 or set 1 for a single thread",
            ));
        }
        if self.io_concurrency == 0 {
            return Err(Error::policy(
                "limits.io_concurrency is 0, which would issue no object-store request at all",
            ));
        }
        if self.operation_timeout == Some(Duration::ZERO) {
            return Err(Error::policy(
                "limits.operation_timeout is 0, which would cancel every operation before \
                 it began; omit it to let operations run as long as they need",
            ));
        }
        Ok(())
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_parallel_tables: Self::default_max_parallel_tables(),
            max_rewrite_bytes_per_run: None,
            max_deletes_per_run: Self::default_max_deletes_per_run(),
            maintenance_window: None,
            operation_timeout: None,
            io_concurrency: Self::default_io_concurrency(),
            compaction_parallelism: None,
        }
    }
}

/// A fully-qualified table name: `catalog.namespace…​.table`.
///
/// Kept as its own type rather than a `String` because it is the join key
/// between policy, health, plans and audit records, and because rendering it
/// consistently is what makes a rule pattern and an audit line comparable by
/// eye.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TableRef {
    /// The catalog the table lives in, as named in configuration.
    pub catalog: String,
    /// The namespace parts, outermost first.
    pub namespace: Vec<String>,
    /// The table name.
    pub name: String,
}

impl TableRef {
    /// Build a reference from its parts.
    pub fn new(
        catalog: impl Into<String>,
        namespace: impl IntoIterator<Item = impl Into<String>>,
        name: impl Into<String>,
    ) -> Self {
        Self {
            catalog: catalog.into(),
            namespace: namespace.into_iter().map(Into::into).collect(),
            name: name.into(),
        }
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.catalog)?;
        for part in self.namespace.iter().chain([&self.name]) {
            write!(f, ".{}", part.replace('.', "\\."))?;
        }
        Ok(())
    }
}

/// Reads what [`Display`](std::fmt::Display) writes: parts separated by dots,
/// and a dot inside a name written `\.`, as in a rule's pattern.
impl std::str::FromStr for TableRef {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        let mut parts = vec![String::new()];
        let mut chars = input.chars().peekable();
        while let Some(ch) = chars.next() {
            let part = parts.last_mut().expect("never empty");
            match ch {
                '\\' if chars.next_if_eq(&'.').is_some() => part.push('.'),
                '.' => parts.push(String::new()),
                other => part.push(other),
            }
        }
        if parts.len() < 3 || parts.iter().any(String::is_empty) {
            return Err(Error::config(format!(
                "{input:?} is not a table reference; expected catalog.namespace.table, \
                 with a dot inside a name written \\."
            )));
        }
        let name = parts.pop().expect("at least three");
        let catalog = parts.remove(0);
        Ok(Self::new(catalog, parts, name))
    }
}

/// A compiled policy: rules with their patterns already built into matchers.
///
/// Compiling once and matching many times is the point. A rule set meets every
/// table in a catalog, so re-parsing a glob per table would make policy
/// evaluation scale with `rules × tables` in the expensive term rather than the
/// cheap one.
#[derive(Debug)]
pub struct Policy {
    defaults: TableSettings,
    rules: Vec<CompiledRule>,
    limits: Limits,
    window: Option<MaintenanceWindow>,
}

#[derive(Debug)]
struct CompiledRule {
    matcher: TableMatcher,
    pattern: String,
    skip: bool,
    settings: TableSettings,
}

/// The characters that make a pattern segment a glob rather than a name.
const GLOB_CHARS: [char; 7] = ['*', '?', '[', ']', '{', '}', '\\'];

/// Which earlier rule, if any, already matches everything `pattern` would.
///
/// **Sound rather than complete**: an error that is sometimes wrong is one
/// operators learn to route around, so only two decidable cases are reported:
///
/// 1. **The same pattern twice.**
/// 2. **A literal prefix followed by `**`.** `prod.**` selects a superset of any
///    later pattern beginning `prod.`. The prefix must contain no glob character.
fn shadowed_by<'a>(earlier: &'a [CompiledRule], pattern: &str) -> Option<&'a str> {
    earlier
        .iter()
        .map(|rule| rule.pattern.as_str())
        .find(|&candidate| candidate == pattern || covers(candidate, pattern))
}

/// Whether `broad` provably matches every table `narrow` does.
fn covers(broad: &str, narrow: &str) -> bool {
    // `**` alone reaches every table there is.
    let prefix = match broad {
        "**" => "",
        _ => match broad.strip_suffix(".**") {
            Some(prefix) => prefix,
            None => return false,
        },
    };

    if prefix.contains(GLOB_CHARS) {
        return false;
    }
    if prefix.is_empty() {
        return true;
    }
    narrow
        .strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('.'))
}

/// What policy says about one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "kebab-case")]
pub enum Decision {
    /// No rule matched. The table is not maintained.
    ///
    /// Distinct from [`Decision::Skip`] so an operator can tell "my rule does
    /// not match what I thought it did" from "I excluded this deliberately".
    Unmatched,
    /// A rule matched and excluded the table.
    Skip {
        /// The pattern that excluded it.
        pattern: String,
    },
    /// A rule matched. The table is maintained under these settings.
    Maintain(Box<EffectivePolicy>),
}

/// How often a daemon evaluates a table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Cadence {
    /// The daemon's own `--interval`.
    Interval,
    /// This cron expression.
    Cron(String),
}

impl std::fmt::Display for Cadence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interval => f.write_str("interval"),
            Self::Cron(expression) => write!(f, "schedule \"{expression}\""),
        }
    }
}

impl Policy {
    /// Compile a configuration into a policy.
    ///
    /// Validation happens here, so a bad policy is a startup failure rather
    /// than a surprise on the first table that matches it.
    pub fn compile(config: &Config) -> Result<Self> {
        config.limits.validate()?;
        config.defaults.validate("defaults")?;

        let mut rules = Vec::with_capacity(config.rules.len());
        for (idx, rule) in config.rules.iter().enumerate() {
            let where_ = format!("rules[{idx}] (match = \"{}\")", rule.pattern);
            rule.settings.validate(&where_)?;

            if rule.skip && !rule.settings.is_empty() {
                return Err(Error::policy(format!(
                    "{where_}: `skip` is set alongside settings, which cannot both apply; \
                     remove one"
                )));
            }

            // A rule no table can ever reach is a line in a config file that
            // does nothing — the same fault `skip` alongside settings is
            // rejected for, and a worse one, because the rule most likely to be
            // written last is the specific exclusion somebody added after the
            // catch-all.
            if let Some(shadow) = shadowed_by(&rules, &rule.pattern) {
                return Err(Error::policy(format!(
                    "{where_}: this rule can never match, because rule \"{shadow}\" is \
                     listed before it and already matches everything it does. Rules are \
                     evaluated in order and the first match wins, so put the specific \
                     rule first"
                )));
            }

            let matcher = TableMatcher::new(&rule.pattern)
                .map_err(|e| Error::policy(format!("{where_}: {e}")))?;

            rules.push(CompiledRule {
                matcher,
                pattern: rule.pattern.clone(),
                skip: rule.skip,
                settings: rule.settings.clone(),
            });
        }

        let window = config
            .limits
            .maintenance_window
            .as_deref()
            .map(MaintenanceWindow::parse)
            .transpose()?;

        Ok(Self {
            defaults: config.defaults.clone(),
            rules,
            limits: config.limits.clone(),
            window,
        })
    }

    /// The maintenance window, if one is declared.
    pub fn window(&self) -> Option<&MaintenanceWindow> {
        self.window.as_ref()
    }

    /// Whether maintenance may start now.
    ///
    /// A window governs when work *begins*; a cycle already under way runs to
    /// completion. Stopping mid-rewrite at the window's edge would leave files
    /// written and uncommitted, which is worse than finishing.
    pub fn window_is_open(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.window.as_ref().is_none_or(|w| w.contains(now))
    }

    /// Decide what happens to one table.
    ///
    /// `facts` is what the table itself says — its properties and its sort
    /// order — which together form layer 3 of the resolution. Passing them in
    /// (rather than reading metadata here) keeps this function pure and
    /// testable, and lets the caller decide what a table with unreadable
    /// metadata should get. [`TableFacts::unknown`] answers "does any rule match
    /// this name at all", which needs no metadata read.
    pub fn decide(&self, table: &TableRef, facts: &TableFacts) -> Decision {
        let Some(rule) = self.rules.iter().find(|r| r.matcher.matches(table)) else {
            return Decision::Unmatched;
        };

        if rule.skip {
            return Decision::Skip {
                pattern: rule.pattern.clone(),
            };
        }

        Decision::Maintain(Box::new(EffectivePolicy::resolve(
            &rule.settings,
            &rule.pattern,
            &self.defaults,
            facts,
        )))
    }

    /// How often a daemon evaluates one table, or `None` when it is not
    /// maintained.
    ///
    /// The governing rule's `schedule`, then the one in `[defaults]`, then the
    /// daemon's own interval. Exactly one of them, so a table with a nightly
    /// schedule is not also swept hourly, and one a more specific rule governs
    /// does not follow the catch-all's.
    pub fn cadence(&self, table: &TableRef) -> Option<Cadence> {
        match self.decide(table, &TableFacts::unknown()) {
            Decision::Maintain(policy) => Some(
                policy
                    .schedule
                    .map_or(Cadence::Interval, |s| Cadence::Cron(s.value)),
            ),
            Decision::Unmatched | Decision::Skip { .. } => None,
        }
    }

    /// Every cadence some rule asks for.
    pub fn cadences(&self) -> std::collections::BTreeSet<Cadence> {
        self.rules
            .iter()
            .filter(|rule| !rule.skip)
            .map(|rule| {
                rule.settings
                    .schedule
                    .as_ref()
                    .or(self.defaults.schedule.as_ref())
                    .map_or(Cadence::Interval, |s| Cadence::Cron(s.clone()))
            })
            .collect()
    }

    /// The patterns this policy carries, in evaluation order.
    pub fn patterns(&self) -> impl Iterator<Item = &str> {
        self.rules.iter().map(|r| r.pattern.as_str())
    }

    /// The global limits.
    pub fn limits(&self) -> &Limits {
        &self.limits
    }
}

impl Config {
    /// Parse a configuration from TOML.
    pub fn from_toml(s: &str) -> Result<Self> {
        toml::from_str(s).map_err(|e| Error::config(e.to_string()))
    }

    /// Read and parse a configuration file.
    pub fn from_path(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|e| Error::config(format!("{}: {e}", path.display())))?;
        Self::from_toml(&text)
    }

    /// Check everything that needs no catalog, and compile the policy.
    ///
    /// The engine starts with this and `bergman policy lint` is this, so a
    /// configuration that lints is one the engine accepts.
    pub fn validate(&self) -> Result<Policy> {
        if self.catalogs.is_empty() {
            return Err(Error::config("no catalogs are configured"));
        }
        // The name is the first segment of every `TableRef`, so two catalogs
        // sharing one would make two different tables share an identity in
        // plans, audit records and rule matching alike.
        let mut seen = std::collections::HashSet::new();
        for catalog in &self.catalogs {
            catalog.validate()?;
            if !seen.insert(&catalog.name) {
                return Err(Error::config(format!(
                    "catalog name {:?} is used more than once",
                    catalog.name
                )));
            }
        }
        Policy::compile(self)
    }

    /// Rules that name a catalog which is not configured, and so match nothing.
    ///
    /// Legal, since one file may serve several deployments, and usually a typo.
    pub fn rules_without_a_catalog(&self) -> impl Iterator<Item = &str> {
        self.rules.iter().map(|r| r.pattern.as_str()).filter(|p| {
            let catalog = p.split('.').next().unwrap_or_default();
            !catalog.contains(GLOB_CHARS) && !self.catalogs.iter().any(|c| c.name == catalog)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableRef {
        TableRef::new("prod", ["analytics"], name)
    }

    #[test]
    fn a_table_reference_reads_back_as_it_was_written() {
        for table in [
            table("events"),
            TableRef::new("prod", ["a", "b"], "c"),
            TableRef::new("prod", ["a.b"], "c.d"),
        ] {
            assert_eq!(table.to_string().parse::<TableRef>().unwrap(), table);
        }
        assert_eq!(
            TableRef::new("prod", ["ns"], "a.b").to_string(),
            r"prod.ns.a\.b"
        );
        for bad in ["", "prod.events", "prod..events", "prod.ns."] {
            assert!(bad.parse::<TableRef>().is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn what_the_engine_refuses_does_not_validate() {
        const CATALOG: &str = "[[catalogs]]\nname = \"prod\"\nuri = \"http://localhost\"\n";
        let validate = |toml: &str| Config::from_toml(toml).unwrap().validate();
        assert!(validate(CATALOG).is_ok(), "the control");
        assert!(validate("").is_err(), "no catalog");
        assert!(
            validate(&format!("{CATALOG}{CATALOG}")).is_err(),
            "one name twice"
        );
    }

    #[test]
    fn a_rule_for_a_catalog_that_is_not_configured_is_named() {
        let config = Config::from_toml(
            "[[catalogs]]\nname = \"prod\"\nuri = \"http://localhost\"\n\
             [[rules]]\nmatch = \"prod.a.*\"\n[[rules]]\nmatch = \"prd.**\"\n\
             [[rules]]\nmatch = \"*.b.*\"\n[[rules]]\nmatch = \"**\"\n",
        )
        .unwrap();
        assert_eq!(
            config.rules_without_a_catalog().collect::<Vec<_>>(),
            ["prd.**"]
        );
    }

    #[test]
    fn first_matching_rule_wins() {
        let config = Config::from_toml(
            r#"
            [[rules]]
            match = "prod.analytics.events"
            [rules.snapshots]
            max_age = "3d"

            [[rules]]
            match = "prod.analytics.*"
            [rules.snapshots]
            max_age = "30d"
            "#,
        )
        .unwrap();
        let policy = Policy::compile(&config).unwrap();

        let Decision::Maintain(eff) = policy.decide(&table("events"), &TableFacts::unknown())
        else {
            panic!("expected the table to be maintained");
        };
        // The specific rule is listed first, so it answers — the general one
        // never gets a look in. Ordering is the whole disambiguation rule.
        assert_eq!(eff.snapshots.max_age.value, Duration::from_secs(3 * 86400));
    }

    #[test]
    fn unmatched_and_skipped_are_different_answers() {
        let config = Config::from_toml(
            r#"
            [[rules]]
            match = "prod.tmp.*"
            skip = true
            "#,
        )
        .unwrap();
        let policy = Policy::compile(&config).unwrap();

        assert_eq!(
            policy.decide(
                &TableRef::new("prod", ["tmp"], "scratch"),
                &TableFacts::unknown()
            ),
            Decision::Skip {
                pattern: "prod.tmp.*".into()
            }
        );
        // A table nobody wrote a rule for is a different situation from one
        // deliberately excluded, and an operator debugging coverage needs to
        // tell them apart.
        assert_eq!(
            policy.decide(&table("events"), &TableFacts::unknown()),
            Decision::Unmatched
        );
    }

    #[test]
    fn skip_alongside_settings_is_rejected() {
        // Both cannot apply. Silently preferring one would make the other a
        // line in a config file that does nothing.
        let config = Config::from_toml(
            r#"
            [[rules]]
            match = "prod.tmp.*"
            skip = true
            [rules.snapshots]
            max_age = "3d"
            "#,
        )
        .unwrap();
        let err = Policy::compile(&config).unwrap_err();
        assert!(err.to_string().contains("`skip` is set alongside settings"));
    }

    #[test]
    fn a_rule_no_table_can_reach_is_rejected() {
        // First match wins, so a catch-all written first makes every later rule
        // dead — and the rule people add last is usually the specific exclusion
        // they added *because* the catch-all was doing the wrong thing. Silence
        // here means the exclusion never applies and nothing says so.
        let config = Config::from_toml(
            r#"
            [[rules]]
            match = "prod.**"

            [[rules]]
            match = "prod.tmp.*"
            skip = true
            "#,
        )
        .unwrap();

        let err = Policy::compile(&config).unwrap_err().to_string();
        assert!(err.contains("can never match"), "got: {err}");
        assert!(
            err.contains("prod.**"),
            "the shadowing rule is named: {err}"
        );
        assert!(err.contains("specific rule first"), "got: {err}");
    }

    #[test]
    fn the_same_pattern_twice_is_rejected() {
        let config = Config::from_toml(
            "[[rules]]\nmatch = \"prod.a.*\"\n\n[[rules]]\nmatch = \"prod.a.*\"\n",
        )
        .unwrap();
        assert!(
            Policy::compile(&config)
                .unwrap_err()
                .to_string()
                .contains("can never match")
        );
    }

    #[test]
    fn specific_before_general_is_the_supported_order() {
        // The whole point of first-match-wins, and it must stay legal.
        let config = Config::from_toml(
            "[[rules]]\nmatch = \"prod.tmp.*\"\nskip = true\n\n[[rules]]\nmatch = \"prod.**\"\n",
        )
        .unwrap();
        assert!(Policy::compile(&config).is_ok());
    }

    #[test]
    fn shadow_detection_reports_only_what_it_can_decide() {
        // Sound rather than complete, on purpose: an error that is sometimes
        // wrong is an error operators learn to route around.
        assert!(covers("prod.**", "prod.a.*"));
        assert!(covers("**", "anything.at.all"));
        assert!(covers("prod.a.**", "prod.a.b.c"));

        // A sibling is not covered — the prefix must end on a separator, or
        // `prod.events.**` would swallow `prod.events_archive.*`.
        assert!(!covers("prod.events.**", "prod.events_archive.*"));
        // A `*` reaches one segment, so it says nothing about deeper patterns.
        assert!(!covers("prod.*", "prod.a.b"));
        // A prefix containing a glob says nothing about which paths it covers.
        assert!(!covers("prod.*.**", "prod.a.b"));
        // And a pattern that is not `**`-terminated is never decided here, even
        // when it happens to be broader.
        assert!(!covers("prod.a.*", "prod.a.b"));
    }

    #[test]
    fn unknown_keys_are_rejected() {
        // A typo that parses is a setting that silently does nothing.
        let err = Config::from_toml(
            r#"
            [[rules]]
            match = "prod.*"
            [rules.snapshots]
            max_ago = "3d"
            "#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("max_ago"), "got: {err}");
    }

    #[test]
    fn table_ref_renders_nested_namespaces() {
        let t = TableRef::new("prod", ["analytics", "web"], "events");
        assert_eq!(t.to_string(), "prod.analytics.web.events");
    }
}
