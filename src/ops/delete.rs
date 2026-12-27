//! One deleter, one safety model.
//!
//! Snapshot expiration and orphan removal decide *what* to delete by different
//! reasoning. Once a path is on a kill list the rules are the same, and they are
//! here:
//!
//! - **The blast radius is capped** by `limits.max_deletes_per_run`. What is
//!   withheld is reported, and reclaimed by the next scan.
//! - **The list is announced before the first deletion**, so a crash halfway
//!   leaves a record. The ceiling is applied first, so the record names only
//!   files that were really going to be touched.
//! - **Deletion is concurrent but bounded**, by `limits.io_concurrency`.
//! - **One undeletable file does not stop the rest.** The metadata is already
//!   correct, so a failure leaves a leak rather than a corruption.

use async_trait::async_trait;
use futures::stream::{self, StreamExt};

use crate::error::Result;
use crate::obs::{MaintenanceObserver, OperationContext};

/// Something that can remove an object by path.
///
/// Narrower than either transport it is implemented for, because deletion is
/// the only thing this module does and a wider trait would let the two
/// operations diverge again by reaching for something else.
#[async_trait]
pub trait FileDeleter: Send + Sync {
    /// Remove one object.
    async fn delete(&self, path: &str) -> Result<()>;
}

/// Expiration deletes through the table's own `FileIO`, which is already
/// configured with whatever credentials the catalog vended for it.
#[async_trait]
impl FileDeleter for iceberg::io::FileIO {
    async fn delete(&self, path: &str) -> Result<()> {
        iceberg::io::FileIO::delete(self, path)
            .await
            .map_err(|e| crate::error::Error::Storage(Box::new(e)))
    }
}

// Orphan removal deletes through its listing client, because the paths came
// from that listing and nothing else has seen them. No impl is needed here:
// `ObjectStore` has `FileDeleter` as a supertrait, so `&dyn ObjectStore`
// upcasts to `&dyn FileDeleter` directly.

/// One file on a kill list.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Doomed {
    /// Where it is.
    pub path: String,
    /// How large it is, where the listing or the metadata says.
    pub bytes: Option<u64>,
}

/// What one deletion pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Deletion {
    /// How many objects were removed.
    pub deleted: usize,
    /// The size of the removed ones, counting those whose size is known.
    pub deleted_bytes: u64,
    /// How many could not be, and remain as a leak.
    pub failed: usize,
    /// How many the per-run ceiling left for the next pass.
    pub withheld: usize,
}

/// Apply the blast-radius ceiling, returning how many were withheld.
///
/// Separate from [`announce_and_delete`] so it happens *before* the audit record is
/// written: the record must name what will actually be deleted.
pub fn withhold_beyond(doomed: &mut Vec<Doomed>, ceiling: usize) -> usize {
    if doomed.len() <= ceiling {
        return 0;
    }
    let withheld = doomed.len() - ceiling;
    doomed.truncate(ceiling);
    withheld
}

/// Announce a kill list and delete it.
///
/// The announcement is [`MaintenanceObserver::deleting_files`], which the audit
/// sink writes and flushes before returning — so the record exists on disk
/// before the first object is removed, and nothing is removed without one.
pub async fn announce_and_delete(
    deleter: &dyn FileDeleter,
    observer: &dyn MaintenanceObserver,
    ctx: OperationContext<'_>,
    doomed: &[Doomed],
    concurrency: usize,
) -> Result<Deletion> {
    if doomed.is_empty() {
        return Ok(Deletion::default());
    }

    let paths: Vec<String> = doomed.iter().map(|d| d.path.clone()).collect();
    observer.deleting_files(ctx, &paths).await?;

    let results: Vec<Option<u64>> = stream::iter(doomed)
        .map(|Doomed { path, bytes }| async move {
            match deleter.delete(path).await {
                Ok(()) => Some(bytes.unwrap_or(0)),
                Err(e) => {
                    tracing::warn!(
                        table = %ctx.table,
                        file = %path,
                        error = %e,
                        "file could not be deleted; it remains as a leak"
                    );
                    None
                }
            }
        })
        .buffer_unordered(concurrency.max(1))
        .collect()
        .await;

    let deleted = results.iter().flatten().count();
    Ok(Deletion {
        deleted,
        deleted_bytes: results.iter().flatten().sum(),
        failed: results.len() - deleted,
        withheld: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(n: usize) -> Vec<Doomed> {
        (0..n)
            .map(|i| Doomed {
                path: i.to_string(),
                bytes: None,
            })
            .collect()
    }

    #[derive(Debug)]
    struct Unrecordable(bool);

    #[async_trait::async_trait]
    impl MaintenanceObserver for Unrecordable {
        async fn deleting_files(&self, _: OperationContext<'_>, _: &[String]) -> Result<()> {
            match self.0 {
                true => Err(crate::Error::config("disk full")),
                false => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn a_deletion_that_cannot_be_recorded_does_not_happen() {
        use crate::ops::store::InMemoryStore;

        let table = crate::policy::TableRef::new("prod", ["db"], "t");
        let ctx = OperationContext {
            run_id: "run-1",
            table: &table,
            kind: crate::plan::OperationKind::RemoveOrphans,
            matched_rule: "prod.**",
            reason: "test",
        };
        let doomed = [Doomed {
            path: "s3://b/t/data/a.parquet".into(),
            bytes: None,
        }];
        // Control first: the same call with a sink that works deletes.
        for (fails, left) in [(false, 0), (true, 1)] {
            let store = InMemoryStore::new();
            store.insert(&doomed[0].path, 1, None);
            let outcome = announce_and_delete(&store, &Unrecordable(fails), ctx, &doomed, 1).await;
            assert_eq!(outcome.is_err(), fails);
            assert_eq!(store.paths().len(), left);
        }
    }

    #[test]
    fn a_list_within_the_ceiling_is_untouched() {
        let mut doomed = list(2);
        assert_eq!(withhold_beyond(&mut doomed, 10), 0);
        assert_eq!(doomed.len(), 2);
    }

    #[test]
    fn a_list_over_the_ceiling_is_truncated_and_the_rest_reported() {
        // Never silent: a pass that quietly stopped at the ceiling would report
        // "everything deleted" while leaving most of the garbage in place —
        // and, far worse, would hide that something produced far more deletions
        // than a healthy table ever does.
        let mut doomed = list(10);
        assert_eq!(withhold_beyond(&mut doomed, 4), 6);
        assert_eq!(doomed, list(4));
    }

    #[test]
    fn a_list_exactly_at_the_ceiling_withholds_nothing() {
        let mut doomed = list(4);
        assert_eq!(withhold_beyond(&mut doomed, 4), 0);
        assert_eq!(doomed.len(), 4);
    }
}
