//! # Bergman — a Rust-native maintenance engine for Apache Iceberg
//!
//! Plans and executes Iceberg table maintenance: compaction, snapshot
//! expiration, manifest rewriting and orphan-file removal. No Spark, no Trino,
//! no JVM. The `bergman` binary is a thin consumer of the API below.
//!
//! ## Library contract
//!
//! - **No global state.** No logger, tracing subscriber or signal handler is
//!   installed, and no configuration file is read unasked. The library emits
//!   [`tracing`] spans and events.
//! - **Bring your own runtime.** Every entry point is a plain `async fn`.
//!   Concurrency limits are parameters.
//! - **Planning is pure.** [`Bergman::plan`] writes and deletes nothing; a dry
//!   run is stopping before [`Bergman::run`].
//! - **Observation is a hook.** Implement [`obs::MaintenanceObserver`] for
//!   metrics, approval gates or an event bus.
//!
//! ## Quick start
//!
//! ```no_run
//! use bergman::{Bergman, policy::Config};
//!
//! # async fn example() -> bergman::Result<()> {
//! let config = Config::from_path("bergman.toml")?;
//! let bergman = Bergman::new(config).await?;
//!
//! // Read-only: what is wrong with these tables?
//! for health in bergman.inspect().await.tables {
//!     println!("{}: {}", health.table, health.summary());
//! }
//!
//! // Still read-only: what would maintenance do about it?
//! let plan = bergman.plan().await?;
//! println!("{} operations across {} tables", plan.operation_count(), plan.tables.len());
//!
//! // The first call that writes anything.
//! let report = bergman.run(&plan).await?;
//! println!("{report}");
//! # Ok(())
//! # }
//! ```
//!
//! ## What is refused
//!
//! Encrypted tables (snapshot expiration still runs), data files that are not
//! Parquet or whose columns `iceberg` 0.11.0 would misread, rewriting across a
//! partition-spec change, deleting from a table with `gc.enabled = false`, and
//! any branch but `main`. Each refusal names its reason in [`MaintenancePlan`]
//! and [`RunReport`].
//!
//! Format v1, v2 and v3 are maintained. Compaction and manifest rewriting
//! commit through [`commit`], because `iceberg::Transaction` has no action that
//! removes a data file.

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(clippy::doc_markdown)]

pub mod catalog;
#[cfg(feature = "cli")]
pub mod cli;
pub mod commit;
pub mod error;
pub mod health;
pub mod obs;
pub mod ops;
pub mod plan;
pub mod policy;
pub mod sched;
pub mod util;

mod engine;

pub use engine::{Bergman, BergmanBuilder, PolicyExplanation};
pub use error::{Disposition, Error, Result};
pub use plan::{MaintenancePlan, RunReport};
pub use policy::{Config, Policy, TableRef};
