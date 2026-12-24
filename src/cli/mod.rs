//! The command-line interface.
//!
//! Everything the library deliberately does not do lives here: installing a
//! tracing subscriber, finding a config file, handling signals, and rendering
//! for a terminal. The library is driven by this module through exactly the
//! public API an embedder gets, which is how that API stays sufficient.

mod render;

use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};

use crate::error::{Error, Result};
use crate::obs::{AuditObserver, JsonlSink, Observers};
use crate::policy::{Config, Decision, TableRef};
use crate::{Bergman, MaintenancePlan};

/// A Rust-native maintenance engine for Apache Iceberg.
#[derive(Debug, Parser)]
#[command(name = "bergman", version, about, long_about = None)]
pub struct Cli {
    /// Path to the configuration file.
    #[arg(
        short,
        long,
        global = true,
        env = "BERGMAN_CONFIG",
        default_value = "bergman.toml"
    )]
    config: PathBuf,

    /// Output format.
    #[arg(long, global = true, value_enum, default_value_t = Format::Text)]
    format: Format,

    /// Append an audit record for every operation to this file.
    #[arg(long, global = true, env = "BERGMAN_AUDIT_LOG")]
    audit_log: Option<PathBuf>,

    /// Log level (`error`, `warn`, `info`, `debug`, `trace`).
    #[arg(long, global = true, env = "BERGMAN_LOG", default_value = "warn")]
    log: String,

    #[command(subcommand)]
    command: Command,
}

/// How output is rendered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Format {
    /// Tables and prose, for a terminal.
    Text,
    /// JSON, for a pipeline.
    Json,
}

/// An operation named on the command line.
///
/// A separate type from [`crate::plan::OperationKind`] only so that clap owns
/// the spellings it accepts; the values are the same names the plan, the run
/// report and the audit trail already use, so what an operator reads is what
/// they can type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OperationArg {
    /// Rewrite small files and apply delete files.
    Compact,
    /// Coalesce fragmented manifests.
    RewriteManifests,
    /// Remove snapshots beyond their retention.
    ExpireSnapshots,
    /// Delete files no retained snapshot references.
    RemoveOrphans,
}

impl From<OperationArg> for crate::plan::OperationKind {
    fn from(arg: OperationArg) -> Self {
        match arg {
            OperationArg::Compact => Self::Compact,
            OperationArg::RewriteManifests => Self::RewriteManifests,
            OperationArg::ExpireSnapshots => Self::ExpireSnapshots,
            OperationArg::RemoveOrphans => Self::RemoveOrphans,
        }
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Report table health. Reads only, changes nothing.
    ///
    /// The command to run first: it answers "what is wrong with my tables"
    /// before Bergman is trusted to write anything.
    Inspect {
        /// Only inspect tables matching this glob.
        ///
        /// Scopes the *examination*, not just the output: a table the pattern
        /// excludes is never read.
        #[arg(long)]
        table: Option<String>,
    },

    /// Show what maintenance would do. Reads only, changes nothing.
    Plan {
        /// Only plan tables matching this glob.
        ///
        /// Scopes the *evaluation*, not just the output: a table the pattern
        /// excludes is never read. That is what makes it usable against a
        /// catalog of thousands when you care about one namespace.
        #[arg(long)]
        table: Option<String>,

        /// Only these operations. Repeat or comma-separate for several.
        #[arg(long, value_enum, value_delimiter = ',')]
        only: Vec<OperationArg>,

        /// Have compaction rewrite every settled file, not only those a trigger
        /// selects. See `bergman run --help`.
        #[arg(long, requires = "table")]
        rewrite_all: bool,
    },

    /// Say why each operation is, or is not, planned for one table. Reads only.
    ///
    /// Every measurement, the threshold it was held against, and the layer
    /// that set the threshold. The answer comes from the evaluation `plan`
    /// makes, so the two cannot disagree.
    Why {
        /// The table, as `catalog.namespace.table`.
        table: String,
    },

    /// Execute maintenance.
    Run {
        /// Build the plan and print it without executing.
        ///
        /// Identical to `bergman plan`, and accepted here because reaching for
        /// `--dry-run` on the command that changes things is the safer habit.
        #[arg(long)]
        dry_run: bool,

        /// Only maintain tables matching this glob.
        #[arg(long)]
        table: Option<String>,

        /// Only these operations. Repeat or comma-separate for several.
        ///
        /// For the night you need one thing done — "reclaim storage now,
        /// rewrite nothing" — without editing the policy file and remembering
        /// to put it back. Any subset is safe: per-table ordering is preserved,
        /// and dropping an operation only ever makes the others do less.
        #[arg(long, value_enum, value_delimiter = ',')]
        only: Vec<OperationArg>,

        /// Have compaction rewrite every settled file, not only those a trigger
        /// selects.
        ///
        /// To apply a new sort order or codec to files already at target size,
        /// or to replace files whose metadata is wrong. Running it twice
        /// rewrites twice, so it needs `--table`; the byte budget still holds.
        #[arg(long, requires = "table")]
        rewrite_all: bool,
    },

    /// Run maintenance repeatedly until stopped.
    ///
    /// One cycle and exit (`run`) is the right shape for cron, and most
    /// deployments should use it. The daemon is for a long-lived process that
    /// follows the schedules rules declare.
    Daemon {
        /// How often to run for tables whose rule declares no `schedule`.
        #[arg(long, default_value = "1h", value_parser = parse_duration)]
        interval: std::time::Duration,

        /// Stop after this many cycles.
        #[arg(long)]
        max_cycles: Option<u64>,

        /// Serve `/metrics`, `/health` and `/events` on this address.
        #[cfg(feature = "metrics")]
        #[arg(long, env = "BERGMAN_LISTEN_ADDR", visible_alias = "metrics-addr")]
        listen: Option<std::net::SocketAddr>,

        /// React to `POST /events` as well as to the clock.
        ///
        /// Bergman carries no NATS or Kafka client: a maintenance engine that
        /// dragged in a message broker would import the operational footprint
        /// it exists to avoid. Bridge from whatever bus you already run.
        #[cfg(feature = "metrics")]
        #[arg(long, requires = "listen")]
        events: bool,

        /// How long to keep collecting notifications before acting on them.
        #[cfg(feature = "metrics")]
        #[arg(long, default_value = "30s", value_parser = parse_duration)]
        debounce: std::time::Duration,

        /// Require this bearer token on `POST /events`.
        ///
        /// A name, not a value — the token is read from the environment, the
        /// way every other credential is.
        ///
        /// Unlike `/metrics` and `/health`, a notification *causes work*: the
        /// daemon plans and maintains a table, which lists object storage and
        /// can rewrite data. Leaving it open is right on a loopback bind or
        /// behind a service mesh that authenticates for you, and wrong
        /// everywhere else — the daemon warns when it is open on a routable
        /// address.
        #[cfg(feature = "metrics")]
        #[arg(long, requires = "events", value_name = "VAR")]
        events_token_env: Option<String>,
    },

    /// Ask a running daemon what it is doing, and what needs attention.
    ///
    /// Reads the daemon's `/status`; needs no configuration file and no
    /// credentials, so it works from a laptop pointed at a pod. Exits 2 when
    /// a table has a failed or refused operation, or the last cycle failed —
    /// the same contract as `bergman run`, so a check can rely on it.
    #[cfg(feature = "metrics")]
    Status {
        /// The daemon's `--listen` address.
        #[arg(
            long,
            env = "BERGMAN_DAEMON_URL",
            default_value = "http://127.0.0.1:9090"
        )]
        daemon: String,
    },

    /// Policy inspection.
    #[command(subcommand)]
    Policy(PolicyCommand),
}

#[derive(Debug, Subcommand)]
enum PolicyCommand {
    /// Validate the configuration without contacting anything.
    ///
    /// Runs offline, so it works in CI on a machine holding no credentials.
    Lint,

    /// Show the effective policy for a table, and where each value came from.
    Explain {
        /// The table, as `catalog.namespace.table`.
        table: String,
    },

    /// List which tables each rule matches.
    Match,
}

/// Run the CLI.
pub async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(&cli.log);

    // Asking a daemon needs neither its configuration nor its credentials.
    #[cfg(feature = "metrics")]
    if let Command::Status { daemon } = &cli.command {
        let status = fetch_status(daemon).await?;
        render::status(&status, cli.format)?;
        if status.needs_attention() {
            std::process::exit(2);
        }
        return Ok(());
    }

    let config = Config::from_path(&cli.config)?;

    // Linting must not require a catalog: it is meant for CI.
    if let Command::Policy(PolicyCommand::Lint) = cli.command {
        return lint(&config, cli.format);
    }

    let mut observers = Observers::new();
    if let Some(path) = &cli.audit_log {
        observers = observers.with(Arc::new(AuditObserver::new(JsonlSink::open(path)?)));
    }

    // Always recorded, even without an endpoint to scrape them from: the cost
    // is a few counters, and a `--metrics-addr` added later then has history
    // from the moment it is enabled rather than from the next restart.
    #[cfg(feature = "metrics")]
    let metrics = Arc::new(crate::obs::Metrics::new());
    #[cfg(feature = "metrics")]
    {
        observers =
            observers.with(Arc::clone(&metrics) as Arc<dyn crate::obs::MaintenanceObserver>);
    }

    let bergman = Bergman::builder(config)
        .with_observer(Arc::new(observers))
        .build()
        .await?;

    match cli.command {
        Command::Inspect { table } => {
            let health = match table {
                Some(pattern) => bergman.inspect_matching(&pattern).await?,
                None => bergman.inspect().await?,
            };
            render::inspect(&health, cli.format)
        }

        Command::Plan {
            table,
            only,
            rewrite_all,
        } => {
            let plan = plan_for(&bergman, table.as_deref(), &only, rewrite_all).await?;
            render::plan(&plan, cli.format)
        }

        Command::Why { table } => {
            let why = bergman.why(&parse_table_ref(&table)?).await?;
            render::why(&why, cli.format)
        }

        Command::Run {
            dry_run,
            table,
            only,
            rewrite_all,
        } => {
            let plan = plan_for(&bergman, table.as_deref(), &only, rewrite_all).await?;
            if dry_run {
                return render::plan(&plan, cli.format);
            }
            let report = bergman.run(&plan).await?;
            render::report(&report, cli.format)?;

            // A failure inside a run is not a failure of the run — other
            // tables were maintained. But it must reach a scheduler that only
            // reads exit codes, or a broken cron job looks healthy forever.
            if report.needs_attention() {
                std::process::exit(2);
            }
            Ok(())
        }

        Command::Daemon {
            interval,
            max_cycles,
            #[cfg(feature = "metrics")]
            listen,
            #[cfg(feature = "metrics")]
            events,
            #[cfg(feature = "metrics")]
            debounce,
            #[cfg(feature = "metrics")]
            events_token_env,
        } => {
            let daemon = crate::sched::Daemon::new(
                Arc::new(bergman),
                crate::sched::DaemonConfig {
                    interval,
                    max_cycles,
                },
            )?;

            #[cfg(feature = "metrics")]
            let event_token = match &events_token_env {
                Some(var) => Some(crate::obs::EventToken::new(std::env::var(var).map_err(
                    |_| Error::config(format!("--events-token-env names ${var}, which is not set")),
                )?)),
                None => None,
            };

            #[cfg(feature = "metrics")]
            let (sender, stream) = if events {
                let (sender, stream) = crate::sched::channel(debounce);
                (Some(sender), Some(stream))
            } else {
                (None, None)
            };
            #[cfg(not(feature = "metrics"))]
            let stream = None;

            // Served on the same runtime as the cycles, and stopped by the same
            // signal. An endpoint that outlived the work it describes would keep
            // a pod "ready" after it stopped maintaining anything.
            #[cfg(feature = "metrics")]
            let server = listen.map(|addr| {
                let metrics = Arc::clone(&metrics);
                let status = daemon.status();
                tokio::spawn(async move {
                    if let Err(e) = crate::obs::serve(
                        addr,
                        metrics,
                        status,
                        sender,
                        event_token,
                        shutdown_signal(),
                    )
                    .await
                    {
                        eprintln!("bergman: {e}");
                    }
                })
            });

            let format = cli.format;
            let completed = daemon
                .run_with_events(
                    |cycle| match cycle.outcome {
                        Ok(report) => {
                            // Rendered as it happens rather than accumulated:
                            // a daemon whose output only appears at shutdown is
                            // a daemon nobody can watch.
                            if let Err(e) = render::report(&report, format) {
                                eprintln!("bergman: {e}");
                            }
                            tracing::info!(
                                cycle = cycle.number,
                                trigger = %cycle.trigger,
                                "cycle finished"
                            );
                        }
                        Err(e) => {
                            // One failed cycle does not stop the daemon: the
                            // catalog may simply have been unreachable, and the
                            // next cycle is the retry.
                            tracing::error!(
                                cycle = cycle.number,
                                trigger = %cycle.trigger,
                                error = %e,
                                "cycle failed"
                            );
                        }
                    },
                    stream,
                    shutdown_signal(),
                )
                .await?;

            #[cfg(feature = "metrics")]
            if let Some(server) = server {
                server.abort();
            }

            tracing::info!(cycles = completed, "shutting down");
            Ok(())
        }

        Command::Policy(PolicyCommand::Explain { table }) => {
            let table = parse_table_ref(&table)?;
            let decision = bergman.explain(&table).await?;
            render::explain(&table, &decision, cli.format)
        }

        Command::Policy(PolicyCommand::Match) => {
            // Discovery only. Which tables a rule matches is a question about
            // names, and answering it by reading every table's manifests would
            // make a one-line question cost a full warehouse walk.
            let matches: Vec<(TableRef, Decision)> = bergman
                .tables()
                .await?
                .into_iter()
                .map(|table| {
                    let decision = bergman
                        .policy()
                        .decide(&table, &crate::policy::TableFacts::unknown());
                    (table, decision)
                })
                .collect();
            render::matches(&matches, cli.format)
        }

        Command::Policy(PolicyCommand::Lint) => unreachable!("handled above"),
        #[cfg(feature = "metrics")]
        Command::Status { .. } => unreachable!("handled above"),
    }
}

/// Plan every table, or only those a pattern matches, keeping only the
/// operations asked for.
///
/// The pattern scopes the *evaluation* — an excluded table is never read — while
/// `only` filters a plan that has already been built, because which operations a
/// table needs is not known until it has been examined.
async fn plan_for(
    bergman: &Bergman,
    pattern: Option<&str>,
    only: &[OperationArg],
    rewrite_all: bool,
) -> Result<MaintenancePlan> {
    let mut plan = match pattern {
        Some(pattern) if rewrite_all => bergman.plan_rewriting_all(pattern).await?,
        Some(pattern) => bergman.plan_matching(pattern).await?,
        None => bergman.plan().await?,
    };

    if !only.is_empty() {
        let kinds: Vec<crate::plan::OperationKind> = only.iter().copied().map(Into::into).collect();
        plan.retain_operations(&kinds);
    }
    Ok(plan)
}

/// Read a daemon's `/status`.
#[cfg(feature = "metrics")]
async fn fetch_status(daemon: &str) -> Result<crate::sched::DaemonStatus> {
    let url = format!("{}/status", daemon.trim_end_matches('/'));
    let unreachable = |e: reqwest::Error| {
        Error::config(format!(
            "cannot read {url}: {e} — is the daemon running with --listen?"
        ))
    };
    reqwest::Client::new()
        .get(&url)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(unreachable)?
        .json()
        .await
        .map_err(unreachable)
}

fn lint(config: &Config, format: Format) -> Result<()> {
    for catalog in &config.catalogs {
        catalog.validate()?;
    }
    let policy = crate::policy::Policy::compile(config)?;

    let patterns: Vec<&str> = policy.patterns().collect();
    match format {
        Format::Json => println!(
            "{}",
            serde_json::json!({
                "ok": true,
                "catalogs": config.catalogs.len(),
                "rules": patterns.len(),
            })
        ),
        Format::Text => println!(
            "ok: {}, {}",
            plural(config.catalogs.len(), "catalog"),
            plural(patterns.len(), "rule")
        ),
    }
    Ok(())
}

/// Resolve when the process is asked to stop.
///
/// A daemon that ignored `SIGTERM` would be killed mid-cycle by every
/// orchestrator on earth. Bergman survives that — a killed run leaves only
/// unreferenced files — but finishing the cycle in hand is tidier, and it is
/// what a container runtime's grace period is for.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(term) => term,
            Err(e) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM; Ctrl-C only");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Parse `30s`, `5m`, `1h`.
fn parse_duration(raw: &str) -> std::result::Result<std::time::Duration, String> {
    humantime::parse_duration(raw).map_err(|e| format!("{raw:?} is not a duration: {e}"))
}

/// `1 catalog`, `2 catalogs`.
fn plural(n: usize, noun: &str) -> String {
    if n == 1 {
        format!("{n} {noun}")
    } else {
        format!("{n} {noun}s")
    }
}

/// Parse `catalog.namespace…​.table`.
fn parse_table_ref(input: &str) -> Result<TableRef> {
    let parts: Vec<&str> = input.split('.').collect();
    if parts.len() < 3 {
        return Err(Error::config(format!(
            "{input:?} is not a table reference; expected catalog.namespace.table"
        )));
    }
    Ok(TableRef::new(
        parts[0],
        parts[1..parts.len() - 1].to_vec(),
        parts[parts.len() - 1],
    ))
}

fn init_tracing(level: &str) {
    use tracing_subscriber::EnvFilter;

    // Logs go to stderr so that `--format json` on stdout stays machine-
    // readable however noisy the log level is.
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_references_split_into_catalog_namespace_and_name() {
        let t = parse_table_ref("prod.analytics.web.events").unwrap();
        assert_eq!(t.catalog, "prod");
        assert_eq!(t.namespace, vec!["analytics", "web"]);
        assert_eq!(t.name, "events");
    }

    #[test]
    fn a_reference_without_a_namespace_is_refused() {
        // `prod.events` is ambiguous: Bergman cannot tell a catalog-and-table
        // from a namespace-and-table, and guessing would send the request to
        // the wrong place.
        assert!(parse_table_ref("prod.events").is_err());
        assert!(parse_table_ref("events").is_err());
    }

    #[test]
    fn cli_parses_the_documented_invocations() {
        // The arguments the README promises. A parser change that broke one
        // would otherwise only be found by a user.
        assert!(Cli::try_parse_from(["bergman", "inspect"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "plan", "--format", "json"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "plan", "--table", "prod.db.*"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "run", "--dry-run"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "run", "--table", "prod.db.*"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "why", "prod.db.t"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "policy", "lint"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "daemon"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "daemon", "--interval", "15m"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "policy", "explain", "prod.db.t"]).is_ok());
    }

    #[test]
    fn operations_can_be_named_on_the_command_line() {
        // For the night one thing needs doing — "reclaim storage now, rewrite
        // nothing" — without editing the policy file and remembering to put it
        // back.
        assert!(Cli::try_parse_from(["bergman", "run", "--only", "remove-orphans"]).is_ok());
        assert!(Cli::try_parse_from(["bergman", "plan", "--only", "compact"]).is_ok());

        // Several, both spellings.
        assert!(
            Cli::try_parse_from(["bergman", "run", "--only", "compact,expire-snapshots"]).is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "bergman",
                "run",
                "--only",
                "compact",
                "--only",
                "expire-snapshots",
            ])
            .is_ok()
        );

        // The spellings are the ones the plan and the audit trail print, so
        // what an operator reads is what they can type.
        assert!(Cli::try_parse_from(["bergman", "run", "--only", "compaction"]).is_err());
    }

    #[test]
    fn the_command_line_names_match_the_plans_names() {
        // Two enums for one concept only stays honest if they render alike.
        use crate::plan::OperationKind;
        for (arg, kind) in [
            (OperationArg::Compact, OperationKind::Compact),
            (
                OperationArg::RewriteManifests,
                OperationKind::RewriteManifests,
            ),
            (
                OperationArg::ExpireSnapshots,
                OperationKind::ExpireSnapshots,
            ),
            (OperationArg::RemoveOrphans, OperationKind::RemoveOrphans),
        ] {
            assert_eq!(OperationKind::from(arg), kind);
            assert_eq!(
                arg.to_possible_value().unwrap().get_name(),
                kind.as_str(),
                "the flag and the report must spell {kind} the same way"
            );
        }
    }

    #[test]
    fn daemon_intervals_are_written_the_way_everything_else_is() {
        // The same spellings policy durations use, so `1h` means one thing
        // across the whole tool.
        assert_eq!(
            parse_duration("30s").unwrap(),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(
            parse_duration("5m").unwrap(),
            std::time::Duration::from_secs(300)
        );
        assert_eq!(
            parse_duration("1h").unwrap(),
            std::time::Duration::from_secs(3600)
        );
        assert!(parse_duration("soon").is_err());
    }

    #[test]
    fn counts_read_as_english() {
        assert_eq!(plural(1, "catalog"), "1 catalog");
        assert_eq!(plural(0, "rule"), "0 rules");
        assert_eq!(plural(3, "rule"), "3 rules");
    }

    #[test]
    fn rewriting_everything_has_to_name_the_tables() {
        for command in ["plan", "run"] {
            assert!(Cli::try_parse_from(["bergman", command, "--rewrite-all"]).is_err());
            assert!(
                Cli::try_parse_from(["bergman", command, "--rewrite-all", "--table", "prod.db.t"])
                    .is_ok()
            );
        }
    }

    #[test]
    fn unknown_subcommands_are_refused() {
        assert!(Cli::try_parse_from(["bergman", "compact"]).is_err());
    }
}
