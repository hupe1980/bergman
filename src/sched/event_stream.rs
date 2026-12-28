//! Reacting to table changes instead of polling for them.
//!
//! This is a channel, not a consumer: Bergman carries no NATS or Kafka client.
//! Whatever already receives events in your deployment calls
//! [`Events::notify`] — a subscriber you write, a bridge, or the binary's own
//! `CloudEvents` endpoint. Bergman owns the trigger and the debounce.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::mpsc;

use crate::policy::TableRef;

/// How many distinct tables may wait at once.
///
/// Only a bound on memory. Repeated notifications for one table take one place,
/// so a busy table cannot crowd out the others.
const MAX_PENDING: usize = 10_000;

/// The tables waiting for a cycle, shared by every sender and the stream.
type Pending = Arc<Mutex<BTreeSet<TableRef>>>;

fn lock(pending: &Pending) -> MutexGuard<'_, BTreeSet<TableRef>> {
    pending.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sends table-changed notifications to a daemon.
///
/// Cloneable and cheap; hand one to every subscriber you run.
#[derive(Debug, Clone)]
pub struct Events {
    pending: Pending,
    wake: mpsc::Sender<()>,
}

/// Receives them.
#[derive(Debug)]
pub struct EventStream {
    pending: Pending,
    wake: mpsc::Receiver<()>,
    debounce: Duration,
    /// When the open debounce window closes. `None` when none is open. On the
    /// stream rather than in [`EventStream::next_batch`], so that a cancelled
    /// wait resumes the window instead of starting another.
    closes_at: Option<tokio::time::Instant>,
}

/// Create a connected pair.
///
/// `debounce` is how long the daemon keeps collecting after the first
/// notification before acting. A streaming writer commits every few seconds,
/// and a cycle per commit would be maintenance thrashing rather than
/// maintenance.
pub fn channel(debounce: Duration) -> (Events, EventStream) {
    let pending = Pending::default();
    // One slot: a wake-up already waiting says everything a second one would.
    let (tx, rx) = mpsc::channel(1);
    (
        Events {
            pending: Arc::clone(&pending),
            wake: tx,
        },
        EventStream {
            pending,
            wake: rx,
            debounce,
            closes_at: None,
        },
    )
}

impl Events {
    /// Note that a table changed.
    ///
    /// Never blocks. Returns whether a cycle will look at the table because of
    /// this: `false` when the daemon has stopped, or when more tables are
    /// waiting than are kept.
    pub fn notify(&self, table: TableRef) -> bool {
        if self.wake.is_closed() {
            tracing::debug!(%table, "no daemon is listening; notification dropped");
            return false;
        }
        let mut pending = lock(&self.pending);
        if pending.len() >= MAX_PENDING && !pending.contains(&table) {
            tracing::warn!(%table, "{MAX_PENDING} tables are waiting; notification dropped");
            return false;
        }
        pending.insert(table);
        drop(pending);
        let _ = self.wake.try_send(());
        true
    }
}

impl EventStream {
    /// Wait for a change, then collect everything that arrives during the
    /// debounce window. The tables come back once each, in order.
    ///
    /// Returns `None` when every sender is gone and nothing is pending.
    ///
    /// **Cancel-safe.** The daemon drops this future whenever a timer wins the
    /// `select!`. The tables and the window's end are kept outside it, so the
    /// next call resumes where this one stopped.
    pub async fn next_batch(&mut self) -> Option<Vec<TableRef>> {
        let closes_at = match self.closes_at {
            Some(at) => at,
            None => {
                while lock(&self.pending).is_empty() {
                    self.wake.recv().await?;
                }
                let at = tokio::time::Instant::now() + self.debounce;
                *self.closes_at.insert(at)
            }
        };
        tokio::time::sleep_until(closes_at).await;
        self.closes_at = None;
        Some(
            std::mem::take(&mut *lock(&self.pending))
                .into_iter()
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableRef {
        TableRef::new("prod", ["db"], name)
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_of_commits_becomes_one_batch() {
        // The whole point: a streaming writer committing every few seconds
        // should produce one cycle, not one per commit.
        let (events, mut stream) = channel(Duration::from_secs(5));

        for _ in 0..10 {
            events.notify(table("events"));
        }

        let batch = stream.next_batch().await.unwrap();
        assert_eq!(batch, vec![table("events")]);
    }

    #[tokio::test(start_paused = true)]
    async fn several_tables_in_one_window_arrive_together() {
        let (events, mut stream) = channel(Duration::from_secs(5));

        events.notify(table("b"));
        events.notify(table("a"));
        events.notify(table("c"));

        let batch = stream.next_batch().await.unwrap();
        // Sorted, so a cycle's work is stable rather than arrival-ordered.
        assert_eq!(batch, vec![table("a"), table("b"), table("c")]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_stream_waits_rather_than_polling() {
        // Returning an empty batch on a timer would be the polling this
        // replaces. Nothing is sent, so nothing should be produced.
        let (_events, mut stream) = channel(Duration::from_millis(10));

        let result = tokio::time::timeout(Duration::from_secs(60), stream.next_batch()).await;
        assert!(result.is_err(), "a batch appeared with no events");
    }

    #[tokio::test(start_paused = true)]
    async fn a_window_cut_short_by_a_timer_keeps_what_it_collected() {
        // The daemon awaits `next_batch` inside a `select!` against its timer,
        // so this future is dropped whenever the timer wins. A batch held in a
        // local would vanish with it — losing a burst of commits precisely when
        // a scheduled cycle fired through the middle of one, with nothing to
        // say so.
        let (events, mut stream) = channel(Duration::from_secs(30));

        events.notify(table("a"));
        events.notify(table("b"));

        // The window opens, collects both, and is then abandoned well before it
        // closes — which is exactly what losing the `select!` looks like.
        let cancelled = tokio::time::timeout(Duration::from_secs(1), stream.next_batch()).await;
        assert!(cancelled.is_err(), "the window closed early");

        // The next call resumes the same window rather than starting over.
        let batch = stream.next_batch().await.unwrap();
        assert_eq!(batch, vec![table("a"), table("b")]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_resumed_window_still_collects_what_arrives_after_it() {
        let (events, mut stream) = channel(Duration::from_secs(30));

        events.notify(table("a"));
        let _ = tokio::time::timeout(Duration::from_secs(1), stream.next_batch()).await;
        events.notify(table("b"));

        assert_eq!(
            stream.next_batch().await.unwrap(),
            vec![table("a"), table("b")]
        );
    }

    #[tokio::test]
    async fn the_stream_ends_when_every_sender_is_gone() {
        let (events, mut stream) = channel(Duration::from_millis(1));
        drop(events);
        assert!(stream.next_batch().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_table_does_not_crowd_out_the_others() {
        let (events, mut stream) = channel(Duration::from_secs(1));
        for _ in 0..MAX_PENDING + 100 {
            assert!(events.notify(table("busy")));
        }
        assert!(events.notify(table("quiet")));
        assert_eq!(
            stream.next_batch().await.unwrap(),
            vec![table("busy"), table("quiet")]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn only_distinct_tables_fill_the_queue_and_a_full_one_never_blocks() {
        let (events, _stream) = channel(Duration::from_secs(1));
        let accepted = (0..MAX_PENDING + 100)
            .filter(|i| events.notify(table(&format!("t{i}"))))
            .count();
        assert_eq!(accepted, MAX_PENDING);
        assert!(events.notify(table("t0")), "already waiting");
    }

    #[tokio::test]
    async fn a_notification_to_a_stopped_daemon_is_not_claimed_as_queued() {
        let (events, stream) = channel(Duration::from_secs(1));
        drop(stream);
        assert!(!events.notify(table("a")));
    }
}
