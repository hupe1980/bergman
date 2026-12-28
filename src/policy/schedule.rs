//! Cron expressions, as `crontab(5)` and Kubernetes `CronJob` read them.
//!
//! The `cron` crate has another dialect: six fields with seconds first, and
//! weekdays counted from **1 = Sunday**. An operator writes five fields and
//! counts from **0 = Sunday**, so handing `0 3 * * 1` to the crate unchanged
//! runs Monday's job on Sunday, and nothing fails. Five fields are read "at
//! second zero", and weekday numbers are always crontab's, whichever form they
//! appear in.
//!
//! Schedules are evaluated in UTC.

use std::collections::BTreeSet;

use crate::error::{Error, Result};

/// Parse a cron expression, accepting five-, six- and seven-field forms.
pub fn parse(expression: &str) -> Result<cron::Schedule> {
    let invalid = |why: String| {
        Error::policy(format!(
            "invalid schedule {expression:?}: {why}. Expected a crontab expression \
             such as \"0 */2 * * *\" (min hour day month weekday)."
        ))
    };
    let schedule = normalize(expression)
        .map_err(invalid)?
        .parse::<cron::Schedule>()
        .map_err(|e| invalid(e.to_string()))?;
    if schedule.upcoming(chrono::Utc).next().is_none() {
        return Err(invalid("it never occurs".into()));
    }
    Ok(schedule)
}

/// Rewrite an expression into the `cron` crate's dialect.
fn normalize(expression: &str) -> std::result::Result<String, String> {
    let mut fields: Vec<String> = expression.split_whitespace().map(str::to_string).collect();
    if fields.len() == 5 {
        fields.insert(0, "0".into());
    }
    // Anything else is the crate's to refuse; `@daily` is one field.
    if !(6..=7).contains(&fields.len()) {
        return Ok(fields.join(" "));
    }

    let any = |field: &str| matches!(field, "*" | "?");
    if !any(&fields[5]) {
        // crontab runs when *either* day field matches and the crate when both
        // do. Neither reading would be noticed until a job had not run.
        if !any(&fields[3]) {
            return Err(
                "it restricts both the day of the month and the weekday, which crontab reads \
                 as \"either\" and others as \"both\"; restrict one"
                    .into(),
            );
        }
        let days = weekdays(&fields[5])?;
        fields[5] = days
            .iter()
            .map(|day| (day + 1).to_string())
            .collect::<Vec<_>>()
            .join(",");
    }
    Ok(fields.join(" "))
}

/// The days a crontab weekday field names, counted from 0 = Sunday.
fn weekdays(field: &str) -> std::result::Result<BTreeSet<u32>, String> {
    const NAMES: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
    let bad = || format!("{field:?} is not a weekday field (0-7 or SUN-SAT, Sunday being 0 or 7)");
    let day = |text: &str| -> std::result::Result<u32, String> {
        let lower = text.to_ascii_lowercase();
        NAMES
            .iter()
            .position(|name| *name == lower)
            .map(|at| at as u32)
            .or_else(|| text.parse().ok().filter(|n| *n <= 7))
            .ok_or_else(bad)
    };

    let mut days = BTreeSet::new();
    for item in field.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((range, step)) => (
                range,
                Some(
                    step.parse::<usize>()
                        .ok()
                        .filter(|s| *s > 0)
                        .ok_or_else(bad)?,
                ),
            ),
            None => (item, None),
        };
        let (first, last) = match range.split_once('-') {
            _ if range == "*" => (0, 6),
            Some((first, last)) => {
                let (first, last) = (day(first)?, day(last)?);
                // `FRI-SUN`: Sunday closes a week as well as opening one.
                (first, if last == 0 && first > 0 { 7 } else { last })
            }
            None => {
                let first = day(range)?;
                (first, if step.is_some() { 6 } else { first })
            }
        };
        if first > last {
            return Err(bad());
        }
        days.extend((first..=last).step_by(step.unwrap_or(1)).map(|d| d % 7));
    }
    Ok(days)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_field_crontab_is_accepted() {
        // The form every operator actually writes.
        for expression in ["0 */2 * * *", "*/15 * * * *", "0 3 * * 1"] {
            assert!(parse(expression).is_ok(), "rejected: {expression}");
        }
    }

    #[test]
    fn six_field_expressions_still_work() {
        assert!(parse("0 0 */2 * * *").is_ok());
    }

    #[test]
    fn five_field_expressions_run_at_second_zero() {
        // Not at "every second of the matching minute", which is what dropping
        // the field or defaulting it to `*` would mean — that would fire sixty
        // times an hour instead of once.
        assert_eq!(normalize("0 */2 * * *").unwrap(), "0 0 */2 * * *");
    }

    #[test]
    fn a_schedule_that_never_occurs_is_refused() {
        // The 30th of February. A rule following it would never be evaluated,
        // and nothing would say so.
        let err = parse("0 0 30 2 *").unwrap_err();
        assert!(err.to_string().contains("never occurs"), "{err}");
        assert!(parse("0 0 29 2 *").is_ok(), "leap years come");
    }

    #[test]
    fn a_nonsense_expression_is_refused_with_an_example() {
        let err = parse("every other tuesday").unwrap_err();
        let text = err.to_string();
        assert!(text.contains("every other tuesday"), "{text}");
        // The error has to show the shape, or the reader is left guessing which
        // of several cron dialects is wanted.
        assert!(text.contains("min hour day month weekday"), "{text}");
    }

    #[test]
    fn surrounding_whitespace_does_not_change_the_field_count() {
        assert!(parse("  0 */2 * * *  ").is_ok());
    }

    /// The weekdays an expression actually fires on, over two weeks.
    fn fires_on(expression: &str) -> BTreeSet<String> {
        use chrono::{Datelike, TimeZone};
        let start = chrono::Utc.with_ymd_and_hms(2026, 6, 1, 0, 0, 0).unwrap();
        parse(expression)
            .unwrap_or_else(|e| panic!("{e}"))
            .after(&start)
            .take_while(|at| *at < start + chrono::Duration::days(14))
            .map(|at| at.weekday().to_string())
            .collect()
    }

    #[test]
    fn weekday_numbers_mean_what_crontab_says_they_mean() {
        // The crate counts from 1 = Sunday, so `1` unchanged is a day early.
        for (field, days) in [
            ("1", "Mon"),
            ("0", "Sun"),
            ("7", "Sun"),
            ("MON", "Mon"),
            ("1-5", "Mon Tue Wed Thu Fri"),
            ("mon-fri", "Mon Tue Wed Thu Fri"),
            ("5-7", "Fri Sat Sun"),
            ("FRI-SUN", "Fri Sat Sun"),
            ("0,6", "Sun Sat"),
            ("1/2", "Mon Wed Fri"),
            ("*/2", "Sun Tue Thu Sat"),
            ("*", "Mon Tue Wed Thu Fri Sat Sun"),
        ] {
            let want: BTreeSet<String> = days.split(' ').map(str::to_string).collect();
            assert_eq!(fires_on(&format!("0 3 * * {field}")), want, "{field}");
            assert_eq!(fires_on(&format!("0 0 3 * * {field}")), want, "{field}");
        }
        for field in ["8", "5-1", "1/0", "mo", ""] {
            assert!(weekdays(field).is_err(), "accepted {field:?}");
        }
    }

    #[test]
    fn restricting_both_day_fields_is_refused() {
        assert!(parse("0 3 1 * *").is_ok());
        assert!(parse("0 3 * * 1").is_ok());
        let err = parse("0 3 1 * 1").unwrap_err().to_string();
        assert!(err.contains("restrict one"), "{err}");
    }
}
