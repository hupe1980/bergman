//! Snapshot expiration.
//!
//! The selection rules — per-branch ancestry, per-ref retention, ref aging —
//! are upstream's `ExpireSnapshotsAction`, which follows Java's
//! `RemoveSnapshots`. Bergman does not reimplement them: that is the subtlest
//! rule in Iceberg and a second implementation would drift from the first.
//!
//! What upstream explicitly does *not* do is delete the files expiration
//! orphans — its own documentation calls physical cleanup "the responsibility
//! of a higher-level maintenance operation built on top of this action". This
//! module is that operation.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use iceberg::TableUpdate;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};

use crate::commit::transaction::{Delivered, deliver};
use crate::error::{Error, Result};
use crate::ops::delete::{Deletion, Doomed, announce_and_delete, withhold_beyond};
use crate::ops::reachability;
use crate::ops::{MAX_COMMIT_ATTEMPTS, OpEnv, retry_delay};
use crate::plan::{Changes, OperationResult};
use crate::policy::EffectiveSnapshots;
use crate::util::human_bytes;

/// Expire snapshots, and optionally delete what that orphans.
pub async fn run(env: &OpEnv<'_>, settings: &EffectiveSnapshots) -> Result<OperationResult> {
    env.require_gc("expire-snapshots", env.table)?;
    if let Some(reason) = &settings.unusable {
        return Err(Error::refused("expire-snapshots", env.table_ref(), reason));
    }
    if let Some(reason) = crate::health::hidden_refs(env.table).await {
        return Err(Error::refused("expire-snapshots", env.table_ref(), reason));
    }

    let Some(Delivered { base, updates }) = commit_with_retry(env, settings).await? else {
        return Ok(OperationResult::Conflicted {
            detail: format!(
                "table moved during {MAX_COMMIT_ATTEMPTS} commit attempts; \
                 will replan next cycle"
            ),
        });
    };

    // What was committed, rather than a difference between two readings of the
    // table: snapshots other writers added or expired meanwhile are not ours.
    let mut expired: HashSet<i64> = HashSet::new();
    let mut refs: Vec<String> = Vec::new();
    for update in updates {
        match update {
            TableUpdate::RemoveSnapshots { snapshot_ids } => expired.extend(snapshot_ids),
            TableUpdate::RemoveSnapshotRef { ref_name } => refs.push(ref_name),
            _ => {}
        }
    }
    if expired.is_empty() && refs.is_empty() {
        // Upstream computed that nothing was expirable — a shared ancestor
        // reachable from a retained branch, or a ref keeping something alive.
        // Bergman's planner works from coarser numbers and cannot know this in
        // advance, so it is a normal outcome rather than a mistake.
        return Ok(OperationResult::NoOp {
            detail: "no snapshot was expirable under per-branch retention".into(),
        });
    }

    let mut detail = format!("{} expired", crate::util::plural(expired.len(), "snapshot"));
    if !refs.is_empty() {
        detail.push_str(&format!(
            ", {} refs past their maximum age dropped ({})",
            refs.len(),
            refs.join(", ")
        ));
    }

    let mut deletion = None;
    if settings.delete_files.value {
        match clean_up(env, &base, &expired).await {
            Ok(Cleanup::Done(done)) => {
                detail.push_str(&done.describe(env.max_deletes_per_run));
                deletion = Some(done.deletion);
            }
            Ok(Cleanup::Skipped(reason)) => {
                detail.push_str(&format!(", file cleanup skipped: {reason}"));
            }
            // The expiration is committed. An operator told only that something
            // failed would look for snapshots that are gone.
            Err(e) => {
                return Ok(OperationResult::Failed {
                    error: format!(
                        "{detail}, but cleaning up after them failed: {e}; the orphan \
                         scanner reclaims what is left"
                    ),
                });
            }
        }
    }

    Ok(OperationResult::Succeeded {
        detail,
        changes: Changes {
            snapshots_expired: Some(expired.len() as u64),
            files_deleted: deletion.map(|d| d.deleted as u64),
            bytes_deleted: deletion.map(|d| d.deleted_bytes),
            ..Default::default()
        },
    })
}

/// Commit the expiration, retrying on conflict.
///
/// Returns `None` when every attempt lost its compare-and-swap. Each attempt
/// loads the table again, so it is computed against the state that actually
/// exists — re-submitting the same commit would be applying a decision made
/// about a table that has since changed.
async fn commit_with_retry(
    env: &OpEnv<'_>,
    settings: &EffectiveSnapshots,
) -> Result<Option<Delivered>> {
    let cutoff_ms = cutoff_millis(env.now, settings.max_age.value);

    for attempt in 0..MAX_COMMIT_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(retry_delay(attempt - 1)).await;
        }
        let tx = Transaction::new(env.table);
        let tx = tx
            .expire_snapshots()
            .expire_older_than_ms(cutoff_ms)
            .retain_last(settings.min_to_keep.value)
            .apply(tx)?;
        match deliver(env, tx).await {
            Ok(delivered) => return Ok(Some(delivered)),
            Err(e) if e.is_replan() => tracing::debug!(
                table = %env.table_ref(),
                attempt = attempt + 1,
                "expire-snapshots lost its commit; reloading and replanning"
            ),
            Err(e) => return Err(e),
        }
    }

    Ok(None)
}

/// The timestamp before which snapshots are expirable.
fn cutoff_millis(now: DateTime<Utc>, max_age: Duration) -> i64 {
    let age_ms = i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX);
    now.timestamp_millis().saturating_sub(age_ms)
}

enum Cleanup {
    Done(CleanedUp),
    /// Nothing was looked at, and why.
    Skipped(String),
}

struct CleanedUp {
    deletion: Deletion,
    /// Files outside the table's location, left where they are.
    outside: usize,
    /// Metadata of expired snapshots that could not be read.
    unread: usize,
}

impl CleanedUp {
    fn describe(&self, ceiling: usize) -> String {
        let Deletion {
            deleted,
            deleted_bytes,
            failed,
            withheld,
        } = self.deletion;
        let mut out = format!(", {deleted} files deleted ({})", human_bytes(deleted_bytes));
        if withheld > 0 {
            // Not a loss: what the ceiling withholds is now unreferenced by
            // every retained snapshot, which is precisely what the orphan
            // scanner reclaims.
            out.push_str(&format!(
                " ({withheld} left for the orphan scanner by the per-run ceiling of {ceiling})"
            ));
        }
        if failed > 0 {
            out.push_str(&format!(" ({failed} could not be deleted)"));
        }
        if self.outside > 0 {
            // Neither this operation nor the orphan scanner will ever take
            // these, so this line is the only place anybody hears of them.
            out.push_str(&format!(
                " ({} outside the table's location are left where they are)",
                self.outside
            ));
        }
        if self.unread > 0 {
            out.push_str(&format!(
                " ({} manifests of expired snapshots could not be read; the orphan scanner \
                 reclaims what only they name)",
                self.unread
            ));
        }
        out
    }
}

/// Delete the files that only the expired snapshots needed.
///
/// `metadata.json` files are not among them. Expiring snapshots does not drop
/// entries from the metadata log — `write.metadata.previous-versions-max` does,
/// on the catalog's own schedule — so deleting on that basis would race the
/// catalog for a file it still owns. The orphan scanner reclaims them, with its
/// grace period.
async fn clean_up(env: &OpEnv<'_>, base: &Table, expired: &HashSet<i64>) -> Result<Cleanup> {
    // Expiring needs no manifest: upstream's action works from `metadata.json`
    // alone. Knowing which files that orphans does, so on a table whose manifests
    // cannot be read only the first half runs, and says so.
    if let Some(reason) = crate::health::unreadable_reason(base.metadata()) {
        return Ok(Cleanup::Skipped(reason));
    }
    // The table as it now is, not as this commit left it: a file somebody has
    // begun to use since is then among those retained.
    let after = env.loader.reload(env.ident).await?;
    if let Some(reason) = crate::health::gc_disabled_reason(after.metadata()) {
        return Ok(Cleanup::Skipped(reason));
    }

    let found = reachability::unreferenced(base, expired, &after, env.io_concurrency).await?;
    let location = after.metadata().location();
    let mut doomed: Vec<Doomed> = Vec::new();
    let mut outside = 0;
    for (path, bytes) in found.files {
        // Containment is re-checked per file even though these paths came out
        // of the table's own metadata. A table whose location was changed after
        // files were written can legitimately reference files outside it, and
        // deleting those would destroy data this table does not own.
        if reachability::is_inside(location, &path) {
            doomed.push(Doomed { path, bytes });
        } else {
            tracing::warn!(
                table = %env.table_ref(),
                file = %path,
                "file is outside the table location and will not be deleted"
            );
            outside += 1;
        }
    }

    // Deterministic order so an audit record of a partial deletion can be read
    // against a later one — and so that a ceiling truncating the list twice
    // truncates it the same way.
    doomed.sort();

    let withheld = withhold_beyond(&mut doomed, env.max_deletes_per_run);
    if withheld > 0 {
        tracing::warn!(
            table = %env.table_ref(),
            ceiling = env.max_deletes_per_run,
            withheld,
            "expiration orphaned more files than the per-run ceiling; the orphan \
             scanner reclaims the rest"
        );
    }

    let mut deletion = announce_and_delete(
        after.file_io(),
        env.observer,
        env.ctx,
        &doomed,
        env.io_concurrency,
    )
    .await?;
    deletion.withheld = withheld;
    Ok(Cleanup::Done(CleanedUp {
        deletion,
        outside,
        unread: found.unread,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cutoff_is_now_minus_max_age() {
        let now = DateTime::from_timestamp(1_000_000, 0).unwrap();
        assert_eq!(
            cutoff_millis(now, Duration::from_secs(86400)),
            1_000_000_000 - 86_400_000
        );
    }

    #[test]
    fn an_enormous_max_age_saturates_rather_than_overflowing() {
        // `Duration::MAX` in milliseconds does not fit an i64, and a wrapped
        // cutoff would land in the future and expire everything.
        let now = Utc::now();
        let cutoff = cutoff_millis(now, Duration::MAX);
        assert!(cutoff <= now.timestamp_millis());
    }
}
