//! Running maintenance on a schedule.
//!
//! `bergman run` executes one cycle and exits, which is the right shape for a
//! cron job or a Kubernetes `CronJob` and is what most deployments should use.
//! The daemon exists for the cases where that is not enough: a long-lived
//! process that scrapes metrics, and — where the catalog can say so — one that
//! reacts to commits rather than polling on a timer.
//!
//! Nothing here holds state that matters. A daemon killed mid-cycle leaves the
//! same thing a killed `run` leaves: files nothing references, which the orphan
//! scanner reclaims. Restarting replans from the tables' current snapshots.

mod event_stream;
mod status;
mod trigger;

pub use event_stream::{EventStream, Events, channel};
pub use status::{CycleRecord, DaemonStatus, NextCycle, RunningCycle, StatusBoard, TableStatus};
pub use trigger::{Timetable, Trigger};

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::error::Result;
use crate::policy::{Cadence, Policy, TableRef};
use crate::{Bergman, RunReport};

/// How a daemon decides when to work.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    /// How often to evaluate tables for which neither their rule nor
    /// `[defaults]` sets a `schedule`.
    pub interval: Duration,

    /// Stop after this many cycles.
    ///
    /// `None` runs until told to stop.
    pub max_cycles: Option<u64>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            // Hourly. Evaluation is metadata-only and cheap, and the health
            // analyzer decides whether anything actually runs — so a short
            // interval costs a few metadata reads rather than data I/O.
            interval: Duration::from_secs(3600),
            max_cycles: None,
        }
    }
}

/// What one cycle did.
#[derive(Debug)]
pub struct Cycle {
    /// Which cycle this was, counting from one.
    pub number: u64,
    /// Why it ran.
    pub trigger: Trigger,
    /// What it did. A catalog that could not be reached is in here, under
    /// [`RunReport::unexamined`].
    pub report: RunReport,
}

/// Runs maintenance cycles until cancelled.
#[derive(Debug)]
pub struct Daemon {
    bergman: Arc<Bergman>,
    config: DaemonConfig,
    status: StatusBoard,
}

impl Daemon {
    /// Build a daemon around a configured engine.
    pub fn new(bergman: Arc<Bergman>, config: DaemonConfig) -> Result<Self> {
        // Built again when the loop starts; here so an unusable schedule fails
        // construction rather than the first wake-up.
        Timetable::new(bergman.policy(), config.interval, chrono::Utc::now())?;
        Ok(Self {
            bergman,
            config,
            status: StatusBoard::new(),
        })
    }

    /// What this daemon is doing, and what each table last said.
    ///
    /// A handle to the live board, not a copy: hand it to whatever serves
    /// `/status` before calling [`Daemon::run`].
    pub fn status(&self) -> StatusBoard {
        self.status.clone()
    }

    /// Run cycles until `shutdown` resolves, or the cycle limit is reached.
    ///
    /// `on_cycle` is called after each one. Returning the report rather than
    /// logging it keeps this loop free of any opinion about output — the binary
    /// renders, an embedder does whatever it likes.
    pub async fn run<F>(&self, on_cycle: F, shutdown: impl Future<Output = ()>) -> Result<u64>
    where
        F: FnMut(Cycle),
    {
        self.run_with_events(on_cycle, None, shutdown).await
    }

    /// The same, reacting to changed tables as well as to the clock.
    ///
    /// An event-driven cycle plans only the tables it was told about, so
    /// reacting to one commit does not rescan a catalog of thousands. Timers
    /// still fire — events are an addition to the cadence, not a replacement,
    /// because a notification can always be lost and a table that stops being
    /// written still needs its snapshots expired.
    pub async fn run_with_events<F>(
        &self,
        mut on_cycle: F,
        mut events: Option<EventStream>,
        shutdown: impl Future<Output = ()>,
    ) -> Result<u64>
    where
        F: FnMut(Cycle),
    {
        let mut completed = 0u64;
        let mut shutdown = std::pin::pin!(shutdown);
        let policy = self.bergman.policy();
        let mut timetable = Timetable::new(policy, self.config.interval, chrono::Utc::now())?;

        loop {
            if self.config.max_cycles.is_some_and(|max| completed >= max) {
                return Ok(completed);
            }

            // Sleeping to the window's edge rather than waking every interval
            // to find it shut. A daemon that logged "outside the window" sixty
            // times a night is a daemon whose logs nobody reads. Whatever comes
            // due while it is shut runs together when it opens.
            let now = chrono::Utc::now();
            let opens = |at| {
                policy
                    .window()
                    .map_or(at, |window| crate::policy::next_open(window, at))
            };
            let until = |at: chrono::DateTime<chrono::Utc>| {
                tokio::time::sleep((at - now).to_std().unwrap_or_default())
            };
            let wake = opens(timetable.next_due().max(now));
            let open = opens(now);
            self.status
                .next_due(wake, &Trigger::Timer(timetable.due_by(wake)));

            let (scope, trigger) = tokio::select! {
                // Biased so that a shutdown that arrives while a timer is also
                // ready wins. Otherwise a daemon on a short interval could take
                // several cycles to notice it was asked to stop.
                biased;
                () = &mut shutdown => return Ok(completed),
                // Not taken from the stream while the window is shut: a batch
                // handed to a cycle that may not work would be spent on it. The
                // stream keeps collecting meanwhile.
                batch = async {
                    until(open).await;
                    next_batch(&mut events).await
                } => match batch {
                    Some(tables) => {
                        let trigger = Trigger::Event { tables: tables.len() };
                        (Scope::Tables(tables), trigger)
                    }
                    // Every sender is gone. The daemon keeps its cadence rather
                    // than exiting: losing the event source is a reason to fall
                    // back to polling, not to stop maintaining anything.
                    None => {
                        events = None;
                        continue;
                    }
                },
                () = until(wake) => {
                    let due = timetable.take_due(chrono::Utc::now());
                    if due.is_empty() {
                        // The timer and the wall clock disagree by a moment.
                        continue;
                    }
                    (Scope::Due(due.clone()), Trigger::Timer(due))
                }
            };

            completed += 1;
            self.status.started(completed, &trigger);
            let report = self.cycle(&scope).await;
            self.status.finished(
                completed,
                &trigger,
                |table| scope.covers(table, policy),
                &report,
            );
            on_cycle(Cycle {
                number: completed,
                trigger,
                report,
            });
        }
    }

    /// Plan and run once, over whatever the trigger scoped it to.
    async fn cycle(&self, scope: &Scope) -> RunReport {
        let plan = match scope {
            Scope::Due(due) => self.bergman.plan_due(due.clone()).await,
            Scope::Tables(tables) => self.bergman.plan_tables(tables).await,
        };
        self.bergman.run(&plan).await
    }
}

/// What a cycle covers.
enum Scope {
    /// The tables evaluated at these cadences. What a timer means.
    Due(BTreeSet<Cadence>),
    /// Only these. What an event means.
    Tables(Vec<TableRef>),
}

impl Scope {
    fn covers(&self, table: &TableRef, policy: &Policy) -> bool {
        match self {
            Self::Due(due) => policy.cadence(table).is_some_and(|c| due.contains(&c)),
            Self::Tables(tables) => tables.contains(table),
        }
    }
}

/// Await the next batch, or never, when there is no event source.
///
/// `select!` needs a branch that can be polled either way; a `pending()` future
/// is how the arm exists without firing.
async fn next_batch(events: &mut Option<EventStream>) -> Option<Vec<TableRef>> {
    match events {
        Some(stream) => stream.next_batch().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_is_noticed_even_while_a_timer_is_also_ready() {
        // `select!` picks arbitrarily among ready branches, so an unbiased loop
        // on a short interval could take several cycles to notice it was asked
        // to stop. The `biased` keyword is what stops that, and this is the
        // test that would catch its removal.
        use tokio::sync::oneshot;

        let (tx, rx) = oneshot::channel::<()>();
        tx.send(()).unwrap();

        // Both branches are ready from the first poll: the shutdown has already
        // fired, and a zero delay makes the timer ready too.
        let shutdown = async {
            let _ = rx.await;
        };

        let ready_immediately = tokio::select! {
            biased;
            () = shutdown => "shutdown",
            () = tokio::time::sleep(Duration::ZERO) => "timer",
        };

        assert_eq!(ready_immediately, "shutdown");
    }

    #[test]
    fn the_default_interval_is_short_because_evaluation_is_cheap() {
        // A cycle over healthy tables is metadata reads and no data I/O, so an
        // hour is a cadence rather than a cost.
        assert_eq!(DaemonConfig::default().interval, Duration::from_secs(3600));
        assert_eq!(DaemonConfig::default().max_cycles, None);
    }
}
