//! When a cycle should run.
//!
//! Every maintained table has one [`Cadence`]: its rule's `schedule`, the one in
//! `[defaults]`, or the daemon's interval. A [`Timetable`] holds an **absolute**
//! due time per cadence, and a due time moves only when a cycle takes it.
//!
//! That is what makes three things true that a countdown recomputed on every
//! wake-up gets wrong: a commit notification does not restart the interval, two
//! schedules due at the same minute both run, and one that comes due while a
//! cycle is still working runs next rather than not at all.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::error::{Error, Result};
use crate::policy::{Cadence, Policy};

/// Why a cycle ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trigger {
    /// These cadences came due.
    Timer(BTreeSet<Cadence>),
    /// Tables were reported as changed.
    Event {
        /// How many, after the debounce window collapsed a burst.
        tables: usize,
    },
}

impl std::fmt::Display for Trigger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Trigger::Timer(due) => {
                for (i, cadence) in due.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" + ")?;
                    }
                    write!(f, "{cadence}")?;
                }
                Ok(())
            }
            Trigger::Event { tables: 1 } => f.write_str("1 changed table"),
            Trigger::Event { tables } => write!(f, "{tables} changed tables"),
        }
    }
}

/// When each cadence is next due.
#[derive(Debug)]
pub struct Timetable {
    entries: Vec<Entry>,
}

#[derive(Debug)]
struct Entry {
    cadence: Cadence,
    recurrence: Recurrence,
    due: DateTime<Utc>,
}

#[derive(Debug)]
enum Recurrence {
    Every(chrono::Duration),
    Cron(Box<cron::Schedule>),
}

impl Recurrence {
    /// The next occurrence, or the end of the calendar when there is none.
    fn after(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        match self {
            Self::Every(interval) => now.checked_add_signed(*interval),
            Self::Cron(schedule) => schedule.after(&now).next(),
        }
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
    }
}

impl Timetable {
    /// The cadences a policy asks for: a schedule first due at its next
    /// occurrence, the interval at once. A daemon restarted more often than its
    /// interval would otherwise never do anything.
    ///
    /// The interval is on it only when some table follows it, or when nothing
    /// else would ever wake the daemon.
    pub fn new(policy: &Policy, interval: Duration, now: DateTime<Utc>) -> Result<Self> {
        if interval.is_zero() {
            return Err(Error::config(
                "the interval is 0, which would evaluate every table in a loop without a pause",
            ));
        }
        let every = || {
            Recurrence::Every(chrono::Duration::from_std(interval).unwrap_or(chrono::Duration::MAX))
        };
        let mut entries = Vec::new();
        for cadence in policy.cadences() {
            let recurrence = match &cadence {
                Cadence::Interval => every(),
                Cadence::Cron(expression) => {
                    Recurrence::Cron(Box::new(crate::policy::parse_schedule(expression)?))
                }
            };
            entries.push(Entry {
                due: match cadence {
                    Cadence::Interval => now,
                    Cadence::Cron(_) => recurrence.after(now),
                },
                cadence,
                recurrence,
            });
        }
        if entries.is_empty() {
            entries.push(Entry {
                cadence: Cadence::Interval,
                recurrence: every(),
                due: now,
            });
        }
        Ok(Self { entries })
    }

    /// The earliest due time. It may already have passed.
    pub fn next_due(&self) -> DateTime<Utc> {
        self.entries
            .iter()
            .map(|e| e.due)
            .min()
            .unwrap_or(DateTime::<Utc>::MAX_UTC)
    }

    /// Every cadence due by `now`, without taking it.
    pub fn due_by(&self, now: DateTime<Utc>) -> BTreeSet<Cadence> {
        self.entries
            .iter()
            .filter(|e| e.due <= now)
            .map(|e| e.cadence.clone())
            .collect()
    }

    /// Take every cadence due by `now`, moving each to its next occurrence.
    ///
    /// Occurrences missed while a cycle ran collapse into one: evaluating a
    /// table twice in a row says nothing the first did not.
    pub fn take_due(&mut self, now: DateTime<Utc>) -> BTreeSet<Cadence> {
        let due = self.due_by(now);
        for entry in self.entries.iter_mut().filter(|e| e.due <= now) {
            entry.due = entry.recurrence.after(now);
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;
    use crate::policy::{Config, TableRef};

    const HOUR: Duration = Duration::from_secs(3600);

    fn policy(toml: &str) -> Policy {
        Policy::compile(&Config::from_toml(toml).unwrap()).unwrap()
    }

    fn at(hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 6, 15, hour, minute, 0).unwrap()
    }

    fn cron(expression: &str) -> Cadence {
        Cadence::Cron(expression.into())
    }

    fn set<const N: usize>(cadences: [Cadence; N]) -> BTreeSet<Cadence> {
        BTreeSet::from(cadences)
    }

    #[test]
    fn with_no_schedules_the_interval_governs() {
        let mut t =
            Timetable::new(&policy("[[rules]]\nmatch = \"prod.**\"\n"), HOUR, at(0, 0)).unwrap();
        // The first evaluation is at once: a daemon restarted more often than
        // its interval would otherwise never do anything.
        assert_eq!(t.take_due(at(0, 0)), set([Cadence::Interval]));
        assert_eq!(t.next_due(), at(1, 0));
        assert!(t.take_due(at(0, 59)).is_empty());
        assert_eq!(t.take_due(at(1, 0)), set([Cadence::Interval]));
        assert_eq!(t.next_due(), at(2, 0));
    }

    #[test]
    fn an_interval_of_zero_is_refused() {
        let p = policy("[[rules]]\nmatch = \"prod.**\"\n");
        assert!(Timetable::new(&p, Duration::ZERO, at(0, 0)).is_err());
        assert!(Timetable::new(&p, Duration::from_millis(1), at(0, 0)).is_ok());
    }

    #[test]
    fn a_due_time_does_not_move_until_it_is_taken() {
        // The daemon asks again on every commit notification. A countdown from
        // `now` would restart each time, and a busy table would keep the
        // periodic sweep from ever running.
        let mut t =
            Timetable::new(&policy("[[rules]]\nmatch = \"prod.**\"\n"), HOUR, at(0, 0)).unwrap();
        t.take_due(at(0, 0));
        for minute in 0..59 {
            assert!(t.due_by(at(0, minute)).is_empty());
            assert_eq!(t.next_due(), at(1, 0));
        }
        assert_eq!(t.due_by(at(5, 0)), set([Cadence::Interval]));
    }

    const TWO_SCHEDULES: &str = "[[rules]]\nmatch = \"prod.a.**\"\nschedule = \"0 3 * * *\"\n\n\
                                 [[rules]]\nmatch = \"prod.b.**\"\nschedule = \"0 */3 * * *\"\n";

    #[test]
    fn schedules_due_at_one_minute_are_both_taken() {
        let mut t = Timetable::new(&policy(TWO_SCHEDULES), HOUR, at(2, 30)).unwrap();
        assert_eq!(t.next_due(), at(3, 0));
        assert_eq!(
            t.take_due(at(3, 0)),
            set([cron("0 3 * * *"), cron("0 */3 * * *")])
        );
        assert_eq!(t.next_due(), at(6, 0));
    }

    #[test]
    fn a_schedule_that_came_due_during_a_cycle_is_still_due_after_it() {
        // Started at 02:30 on something else, finished at 07:10. Both came due
        // in between, and the three-hourly one twice: it runs once.
        let mut t = Timetable::new(&policy(TWO_SCHEDULES), HOUR, at(2, 30)).unwrap();
        assert!(t.next_due() < at(7, 10));
        assert_eq!(t.take_due(at(7, 10)).len(), 2);
        assert_eq!(t.next_due(), at(9, 0));
    }

    #[test]
    fn the_interval_is_absent_when_no_table_follows_it() {
        // Otherwise every cycle of it would list the catalog to select nothing.
        let t = Timetable::new(&policy(TWO_SCHEDULES), Duration::from_secs(60), at(1, 0)).unwrap();
        assert_eq!(t.next_due(), at(3, 0));

        // With nothing maintained there is no other cadence, and a daemon that
        // could never wake would look like one that had hung.
        let t = Timetable::new(&policy(""), HOUR, at(1, 0)).unwrap();
        assert_eq!(t.next_due(), at(1, 0));
    }

    #[test]
    fn a_table_follows_exactly_the_cadence_that_governs_it() {
        let p = policy(
            "[defaults]\nschedule = \"0 5 * * *\"\n\n\
             [[rules]]\nmatch = \"prod.a.hot\"\nschedule = \"*/5 * * * *\"\n\n\
             [[rules]]\nmatch = \"prod.a.tmp\"\nskip = true\n\n\
             [[rules]]\nmatch = \"prod.a.**\"\n",
        );
        let cadence = |name: &str| p.cadence(&TableRef::new("prod", ["a"], name));
        assert_eq!(cadence("hot"), Some(cron("*/5 * * * *")));
        // `[defaults]` supplies a schedule the way it supplies everything else.
        assert_eq!(cadence("cold"), Some(cron("0 5 * * *")));
        assert_eq!(cadence("tmp"), None);
        assert_eq!(p.cadences(), set([cron("*/5 * * * *"), cron("0 5 * * *")]));
    }

    #[test]
    fn the_trigger_says_what_woke_the_daemon() {
        assert_eq!(
            Trigger::Timer(set([Cadence::Interval])).to_string(),
            "interval"
        );
        assert_eq!(
            Trigger::Timer(set([Cadence::Interval, cron("0 3 * * *")])).to_string(),
            "interval + schedule \"0 3 * * *\""
        );
        assert_eq!(Trigger::Event { tables: 1 }.to_string(), "1 changed table");
    }
}
