//! Orphan-file removal.
//!
//! The one operation that can destroy a healthy table. Ten independent checks
//! stand between a candidate and a deletion:
//!
//! 1. **Dry run by default.** Deleting requires an explicit `mode = "delete"`.
//! 2. **A grace period with a floor.** Writers stage files *before* the commit
//!    that references them. [`MIN_ORPHAN_AGE`] cannot be configured away, and is
//!    checked here as well as at parse time.
//! 3. **Unknown age means young.**
//! 4. **Segment-wise containment.** Nothing outside the table's own location is
//!    a candidate: `…/events` cannot reach `…/events_archive`.
//! 5. **No scanning a location another table lives inside.** That table's live
//!    files are unreachable from *this* metadata, and containment cannot catch
//!    it. Checked two ways; see [`nested_table_root`].
//! 6. **Re-verification before deleting.** Metadata is reloaded after listing,
//!    and anything that became reachable in between is spared.
//! 7. **A ceiling on the blast radius**, `limits.max_deletes_per_run`, shared
//!    with expiration's cleanup (see [`crate::ops::delete`]).
//! 8. **The listing and the metadata must share at least one file.** If they do
//!    not intersect, a mis-set location, a bucket alias or a scoped credential
//!    is making every live file look like garbage.
//! 9. **Hidden paths are somebody else's.** A name starting with `_` or `.` is
//!    how other tools mark what is not table data, `_delta_log` above all.
//!    Iceberg's own action skips them too.
//! 10. **No file is an orphan while the metadata names its key elsewhere.** One
//!     bucket reached under two names makes a live file look unreferenced; when
//!     part of the table is recorded under each, check 8 sees an overlap and
//!     passes it.
//!
//! A table with `gc.enabled = false` is refused before any of them. So is a
//! table with a current snapshot whose reachable set came back **empty**: that is
//! a metadata read gone wrong, not a table of nothing but garbage.

use futures::StreamExt;

use crate::error::{Error, Result};
use crate::ops::OpEnv;
use crate::ops::delete::{Doomed, announce_and_delete, withhold_beyond};
use crate::ops::reachability::{self, ReachableSet, object_key};
use crate::ops::store::ObjectStore;
use crate::plan::{Changes, OperationResult};
use crate::policy::{EffectiveOrphans, MIN_ORPHAN_AGE, OrphanMode};
use crate::util::human_bytes;

/// The suffixes an Iceberg table metadata document carries. The second is how
/// older Java releases named a compressed one.
///
/// Finding one below the table's own `metadata/` directory is what proves
/// another table lives inside this location; see [`nested_table_root`].
const METADATA_SUFFIXES: [&str; 2] = [".metadata.json", ".metadata.json.gz"];

/// What the scan found and did.
#[derive(Debug, Clone, Default)]
struct OrphanOutcome {
    // Objects no retained metadata references and old enough to consider.
    orphans: usize,
    // Their total size.
    orphan_bytes: u64,
    // How many were deleted.
    deleted: usize,
    // How many were dropped by the re-verification pass.
    //
    // Non-zero means a writer committed between the scan and the deletion —
    // which is exactly what check 6 exists for, and worth reporting when it
    // fires.
    reprieved: usize,
    // How many were left for the next scan by the per-run ceiling.
    withheld: usize,
    // How many deletions failed.
    failed: usize,
}

/// Scan for orphans, and delete them when policy allows.
///
/// `siblings` are the locations of the other tables Bergman has examined, which
/// is a *best-effort* input to check 5 — see [`nested_table_root`] for the check
/// that does not depend on having examined anything.
pub async fn run(
    env: &OpEnv<'_>,
    store: &dyn ObjectStore,
    settings: &EffectiveOrphans,
    siblings: &[String],
) -> Result<OperationResult> {
    let table = env.table;
    let table_ref = env.table_ref();
    let (observer, ctx, now) = (env.observer, env.ctx, env.now);

    // Check 2, enforced here as well as at parse time. The library API lets an
    // embedder build settings directly, and a safety rule enforced at only one
    // of two entry points is a safety rule with a hole in it.
    let min_age = settings.older_than.value;
    if min_age < MIN_ORPHAN_AGE {
        return Err(Error::refused(
            "remove-orphans",
            table_ref,
            format!(
                "configured age {}s is below the {}s floor",
                min_age.as_secs(),
                MIN_ORPHAN_AGE.as_secs()
            ),
        ));
    }

    env.require_gc("remove-orphans", table)?;

    // The reachable set is built by walking every manifest, and it is the
    // input to deletion. A table whose manifests cannot be read has no
    // reachable set, so nothing here may proceed — refused by name rather than
    // aborting somewhere inside the walk.
    env.require_readable_manifests("remove-orphans")?;

    let location = table.metadata().location().to_string();

    // Check 5, first half: the tables Bergman happens to have examined. Cheap,
    // and it catches the case before a single object is listed.
    if let Some(nested) = nested_sibling(&location, siblings) {
        return Err(nested_refusal(table_ref, &location, nested));
    }

    let reachable = reachability::compute(table, env.io_concurrency).await?;
    // A table with metadata but no reachable files at all is not a table with
    // nothing but garbage under it — far more likely, something went wrong
    // reading it. Deleting on that basis would empty the warehouse.
    if reachable.is_empty() && table.metadata().current_snapshot().is_some() {
        return Err(Error::refused(
            "remove-orphans",
            table_ref,
            "table has a current snapshot but no reachable files; refusing to treat \
             everything under its location as garbage",
        ));
    }

    let own_names = underscored_partitions(table.metadata());
    let own_metadata = crate::commit::metadata_dir(table.metadata());
    let elsewhere = reachable.keys_outside(&location);
    // An age longer than the calendar means nothing is old enough.
    let cutoff = chrono::Duration::from_std(min_age)
        .ok()
        .and_then(|age| now.checked_sub_signed(age))
        .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC);

    // The listing is consumed as a stream and reduced to candidates as it
    // arrives. Materializing it first would hold every object in a table's
    // location in memory at once — for a large table that is millions of
    // entries whose only purpose is to be filtered away.
    let mut listing = store.list(&location).await?;

    let mut scanned = 0usize;
    let mut candidates: Vec<Doomed> = Vec::new();
    let mut orphan_bytes = 0u64;
    let mut foreign_root: Option<String> = None;
    // Check 8's evidence: how many of the table's own live files this listing
    // actually returned. See the refusal below for why a zero is disqualifying.
    let mut observed_reachable = 0usize;

    while let Some(object) = listing.next().await {
        let object = object?;
        scanned += 1;

        if reachable.contains(&object.path) {
            observed_reachable += 1;
            continue;
        }
        // Check 5, second half, and the one that does not depend on Bergman
        // having examined anything: another table's own metadata document,
        // found under this location.
        //
        // The scan stops here rather than finishing the listing and refusing
        // afterwards. The answer cannot change — one nested table is enough to
        // refuse — and continuing would pay for a full recursive listing of a
        // location nothing will be deleted from, which on a large table is real
        // money for a decision already made.
        if let Some(root) = nested_table_root(&location, &own_metadata, &object.path) {
            foreign_root = Some(root);
            break;
        }

        // Check 4. The listing is already scoped to the location, but a store
        // that returns something outside it must not be trusted to have done so
        // by accident.
        if !reachability::is_inside(&location, &object.path) {
            tracing::warn!(
                table = %table_ref,
                file = %object.path,
                "listing returned a path outside the table location; ignoring"
            );
            continue;
        }
        // Check 9.
        if is_hidden(&location, &object.path, &own_names) {
            continue;
        }
        // Check 10.
        if elsewhere.contains(object_key(&reachability::normalize(&object.path))) {
            return Err(Error::refused(
                "remove-orphans",
                table_ref,
                format!(
                    "{} is recorded in the table's metadata under another bucket or \
                     scheme; if the two name one object it is live, and Bergman cannot \
                     tell. Refusing the whole scan",
                    object.path
                ),
            ));
        }
        // Check 3.
        let Some(modified) = object.last_modified else {
            tracing::debug!(
                table = %table_ref,
                file = %object.path,
                "no modification time; treating as too young to delete"
            );
            continue;
        };
        // Check 2, per file.
        if modified > cutoff {
            continue;
        }

        orphan_bytes += object.size;
        candidates.push(Doomed {
            path: object.path,
            bytes: Some(object.size),
        });
    }

    if let Some(nested) = &foreign_root {
        return Err(nested_refusal(table_ref, &location, nested));
    }

    // Check 8. A reachable set full of files and a listing full of objects
    // that do not intersect at all means one of the two is describing a
    // different world — a `location` changed after the data was written, a
    // bucket alias or scheme spelling normalization did not fold together, a
    // credential scoped to a subdirectory. Every live file then looks exactly
    // like garbage, and checks 1-7 all pass it.
    //
    // A healthy table cannot reach here: its own `metadata.json`, manifest list
    // and manifests live under its location, so a listing returns at least
    // those. Zero overlap is an unanswered question, not an answer.
    if scanned > 0
        && observed_reachable == 0
        && !reachable.is_empty()
        && table.metadata().current_snapshot().is_some()
    {
        return Err(Error::refused(
            "remove-orphans",
            table_ref,
            format!(
                "listed {scanned} objects under {location} and none of the {} files this \
                 table references were among them; the listing and the table's metadata \
                 disagree about where its files are, so every object here would look like \
                 garbage. Refusing rather than deleting {} of them",
                reachable.len(),
                candidates.len()
            ),
        ));
    }

    candidates.sort();

    let mut outcome = OrphanOutcome {
        orphans: candidates.len(),
        orphan_bytes,
        ..Default::default()
    };

    // Check 1.
    if settings.mode.value == OrphanMode::DryRun {
        return Ok(OperationResult::NoOp {
            detail: format!(
                "{} orphans totalling {} found in {scanned} objects (dry run; \
                 set mode = \"delete\" to remove them)",
                outcome.orphans,
                human_bytes(outcome.orphan_bytes),
            ),
        });
    }

    if candidates.is_empty() {
        return Ok(OperationResult::NoOp {
            detail: format!("no orphans among {scanned} objects"),
        });
    }

    // Check 6. Listing a large table takes long enough for a writer to commit,
    // and any file that commit referenced is now live.
    let fresh = env.loader.reload(env.ident).await?;
    env.require_gc("remove-orphans", &fresh)?;
    let reachable_now = reachability::compute(&fresh, env.io_concurrency).await?;

    let (mut doomed, reprieved) = reverify(candidates, &reachable_now);
    outcome.reprieved = reprieved;

    if reprieved > 0 {
        tracing::info!(
            table = %table_ref,
            reprieved,
            "files became reachable between the scan and the deletion"
        );
    }

    // Check 7, applied before the audit record is written so that the record
    // names exactly what will be removed.
    outcome.withheld = withhold_beyond(&mut doomed, env.max_deletes_per_run);
    if outcome.withheld > 0 {
        tracing::warn!(
            table = %table_ref,
            ceiling = env.max_deletes_per_run,
            withheld = outcome.withheld,
            "more orphans than the per-run ceiling; deleting the ceiling and \
             leaving the rest for the next scan"
        );
    }

    if doomed.is_empty() {
        return Ok(OperationResult::NoOp {
            detail: format!("all {reprieved} candidates became reachable before deletion"),
        });
    }

    let deletion = announce_and_delete(store, observer, ctx, &doomed, env.io_concurrency).await?;
    outcome.deleted = deletion.deleted;
    outcome.failed = deletion.failed;

    if outcome.deleted == 0 {
        return Ok(OperationResult::Failed {
            error: format!(
                "none of {} orphans could be deleted; the credential may lack delete on {location}",
                outcome.failed
            ),
        });
    }

    let mut detail = format!(
        "{} orphans deleted ({}) from {scanned} objects",
        outcome.deleted,
        human_bytes(deletion.deleted_bytes)
    );
    if outcome.reprieved > 0 {
        detail.push_str(&format!(
            ", {} spared as newly reachable",
            outcome.reprieved
        ));
    }
    if outcome.withheld > 0 {
        detail.push_str(&format!(
            ", {} left for the next scan by the per-run ceiling of {}",
            outcome.withheld, env.max_deletes_per_run
        ));
    }
    if outcome.failed > 0 {
        detail.push_str(&format!(", {} could not be deleted", outcome.failed));
    }

    Ok(OperationResult::Succeeded {
        detail,
        changes: Changes {
            files_deleted: Some(deletion.deleted as u64),
            bytes_deleted: Some(deletion.deleted_bytes),
            ..Default::default()
        },
    })
}

/// The refusal check 5 produces, however it was detected.
fn nested_refusal(table_ref: &crate::policy::TableRef, location: &str, nested: &str) -> Error {
    Error::refused(
        "remove-orphans",
        table_ref,
        format!(
            "a table at {nested:?} lives in this table's location {location:?}; \
             its live files would look like orphans here. Move one of the two, or \
             exclude this table from orphan removal."
        ),
    )
}

/// Whether any other table Bergman has examined lives in this one's location,
/// or at it: two tables registered over one directory each see the other's
/// files as garbage.
///
/// The cheap half of check 5, and an incomplete one: the ledger it consults
/// only holds tables this process has already loaded, so a nested table that no
/// rule matches, that a rule skips, or that simply has not been reached yet is
/// absent from it. That is not a corner case — excluding a table from
/// maintenance is exactly the reason it would be missing — which is why
/// [`nested_table_root`] exists and why it, not this, is the check that has to
/// hold.
fn nested_sibling<'a>(location: &str, siblings: &'a [String]) -> Option<&'a String> {
    let own = reachability::normalize(location);
    siblings.iter().find(|sibling| {
        reachability::is_inside(location, sibling) || reachability::normalize(sibling) == own
    })
}

/// The root of a foreign table, if this listed path betrays one.
///
/// An Iceberg table is a `….metadata.json` document. This table keeps its own in
/// `<location>/metadata` or wherever `write.metadata.path` says (`own_dir`); one
/// found anywhere else below the location belongs to a *different* table, which
/// may keep its metadata in a directory of any name.
///
/// This is the half of check 5 that does not depend on Bergman having examined
/// the other table — which matters because the nested table most likely to be
/// missing from the sibling ledger is the one an operator deliberately excluded
/// from maintenance, and that exclusion must not become a licence to delete it.
/// It costs nothing: the listing is already being walked.
///
/// Deliberately not a heuristic about directory names. A table's *data* may sit
/// anywhere under its location, including in a directory called `metadata`; the
/// signal is the document's own suffix, which nothing but a table root produces.
pub fn nested_table_root(location: &str, own_dir: &str, path: &str) -> Option<String> {
    if !METADATA_SUFFIXES
        .iter()
        .any(|suffix| path.ends_with(suffix))
    {
        return None;
    }

    let location = reachability::normalize(location);
    let path = reachability::normalize(path);
    let (dir, _) = path.rsplit_once('/')?;
    if !reachability::is_inside(&location, &path)
        || dir == location
        || dir == format!("{location}/metadata")
        || dir == reachability::normalize(own_dir)
    {
        return None;
    }
    Some(dir.strip_suffix("/metadata").unwrap_or(dir).to_string())
}

/// The `name=` directory prefixes this table's own partitions may use although
/// they look hidden: a partition field may itself be called `_day`.
fn underscored_partitions(metadata: &iceberg::spec::TableMetadata) -> Vec<String> {
    metadata
        .partition_specs_iter()
        .flat_map(|spec| spec.fields())
        .filter(|field| field.name.starts_with(['_', '.']))
        .map(|field| format!("{}=", field.name))
        .collect()
}

/// Whether any segment of `path` below `location` is hidden.
fn is_hidden(location: &str, path: &str, own_names: &[String]) -> bool {
    let (location, path) = (
        reachability::normalize(location),
        reachability::normalize(path),
    );
    let Some(rest) = path.strip_prefix(&location) else {
        return false;
    };
    rest.split('/').any(|segment| {
        segment.starts_with(['_', '.']) && !own_names.iter().any(|name| segment.starts_with(name))
    })
}

/// Drop candidates that have become reachable since the scan.
///
/// Split out from [`run`] so the TOCTOU rule can be tested directly; it is the
/// check most likely to be quietly broken by a refactor, because nothing fails
/// when it is missing until a table is corrupted.
fn reverify(candidates: Vec<Doomed>, reachable_now: &ReachableSet) -> (Vec<Doomed>, usize) {
    let before = candidates.len();
    let doomed: Vec<Doomed> = candidates
        .into_iter()
        .filter(|d| !reachable_now.contains(&d.path))
        .collect();
    let reprieved = before - doomed.len();
    (doomed, reprieved)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reachable_with(paths: &[&str]) -> ReachableSet {
        let mut set = ReachableSet::default();
        for path in paths {
            set.insert(path);
        }
        set
    }

    fn doomed(path: &str) -> Doomed {
        Doomed {
            path: path.to_string(),
            bytes: Some(1),
        }
    }

    #[test]
    fn reverification_spares_files_that_became_reachable() {
        // The scan said these were garbage; a commit landed in between and made
        // one of them live. Deleting it would corrupt the table.
        let candidates = vec![
            doomed("s3://b/wh/t/data/a.parquet"),
            doomed("s3://b/wh/t/data/b.parquet"),
        ];
        let now_reachable = reachable_with(&["s3://b/wh/t/data/b.parquet"]);

        let (kill, reprieved) = reverify(candidates, &now_reachable);
        assert_eq!(kill, vec![doomed("s3://b/wh/t/data/a.parquet")]);
        assert_eq!(reprieved, 1);
    }

    #[test]
    fn reverification_compares_normalized_paths() {
        // The listing spells it `s3://`, the metadata `s3a://`. A comparison
        // that missed that would delete a live file.
        let candidates = vec![doomed("s3://b/wh/t/data/a.parquet")];
        let now_reachable = reachable_with(&["s3a://b/wh/t//data/a.parquet"]);

        let (kill, reprieved) = reverify(candidates, &now_reachable);
        assert!(kill.is_empty());
        assert_eq!(reprieved, 1);
    }

    #[test]
    fn reverification_keeps_everything_when_nothing_became_reachable() {
        let candidates = vec![doomed("s3://b/wh/t/data/a.parquet")];
        let (kill, reprieved) = reverify(candidates.clone(), &ReachableSet::default());
        assert_eq!(kill, candidates);
        assert_eq!(reprieved, 0);
    }

    #[test]
    fn a_table_nested_inside_this_one_is_detected() {
        // Check 5. Every live file of the nested table is inside this location
        // and unreachable from this table's metadata — the exact definition of
        // an orphan, and exactly wrong. Containment cannot catch it.
        let siblings = vec![
            "s3://b/wh/db/events".to_string(),
            "s3://b/wh/other/orders".to_string(),
        ];
        assert_eq!(
            nested_sibling("s3://b/wh/db", &siblings),
            Some(&"s3://b/wh/db/events".to_string())
        );
    }

    #[test]
    fn a_sibling_beside_this_table_is_not_nested() {
        let siblings = vec![
            "s3://b/wh/db/orders".to_string(),
            // The prefix trap: `events_archive` shares a string prefix with
            // `events` but is not inside it.
            "s3://b/wh/db/events_archive".to_string(),
        ];
        assert_eq!(nested_sibling("s3://b/wh/db/events", &siblings), None);
    }

    #[test]
    fn a_table_sharing_this_ones_location_counts_as_nested() {
        let siblings = vec!["s3a://b/wh/db/events/".to_string()];
        assert!(nested_sibling("s3://b/wh/db/events", &siblings).is_some());
    }

    #[test]
    fn nesting_is_detected_across_path_spellings() {
        let siblings = vec!["s3a://b/wh/db//events".to_string()];
        assert!(nested_sibling("s3://b/wh/db", &siblings).is_some());
    }

    #[test]
    fn a_foreign_metadata_document_names_the_table_that_owns_it() {
        // The half of check 5 that does not depend on having examined the other
        // table — which is the case that matters, because the nested table most
        // likely to be missing from the ledger is one an operator deliberately
        // excluded from maintenance.
        assert_eq!(
            nested_table_root(
                "s3://b/wh/db",
                "s3://b/wh/db/metadata",
                "s3://b/wh/db/events/metadata/00003-abc.metadata.json"
            ),
            Some("s3://b/wh/db/events".to_string())
        );
        // Several levels down, and the root is still the table's, not the
        // directory the document sits in.
        assert_eq!(
            nested_table_root(
                "s3://b/wh",
                "s3://b/wh/metadata",
                "s3://b/wh/db/events/metadata/00003-abc.metadata.json"
            ),
            Some("s3://b/wh/db/events".to_string())
        );
    }

    #[test]
    fn this_tables_own_metadata_is_not_a_foreign_table() {
        // The document that proves a nested table is the same shape as the one
        // every table has. What tells them apart is depth, and getting that
        // backwards would refuse every table there is.
        assert_eq!(
            nested_table_root(
                "s3://b/wh/db/events",
                "s3://b/wh/db/events/metadata",
                "s3://b/wh/db/events/metadata/00003-abc.metadata.json"
            ),
            None
        );
    }

    #[test]
    fn a_metadata_directory_of_another_name_still_belongs_to_somebody() {
        // `write.metadata.path` lets a table keep its metadata anywhere, so the
        // directory's name says nothing about whose it is.
        let doc = "s3://b/wh/db/meta/events/00003-abc.metadata.json";
        assert_eq!(
            nested_table_root("s3://b/wh/db", "s3://b/wh/db/meta/events", doc),
            None,
            "this table's own"
        );
        assert_eq!(
            nested_table_root("s3://b/wh/db", "s3://b/wh/db/metadata", doc),
            Some("s3://b/wh/db/meta/events".to_string())
        );
    }

    #[test]
    fn ordinary_files_are_not_mistaken_for_a_table_root() {
        // Including a data file that happens to live in a directory called
        // `metadata`, which the spec permits and which a name-based heuristic
        // would trip over.
        for path in [
            "s3://b/wh/db/events/data/00000-0-abc.parquet",
            "s3://b/wh/db/events/metadata/snap-123-1-abc.avro",
            "s3://b/wh/db/events/metadata/data/part.parquet",
            "s3://b/wh/db/events/nested/metadata/part.parquet",
        ] {
            assert_eq!(
                nested_table_root("s3://b/wh/db/events", "s3://b/wh/db/events/metadata", path),
                None,
                "{path} is not a table root"
            );
        }
    }

    #[test]
    fn foreign_roots_are_detected_across_path_spellings() {
        assert_eq!(
            nested_table_root(
                "s3a://b/wh/db",
                "s3a://b/wh/db/metadata",
                "s3://b/wh/db//events/metadata/00003-abc.metadata.json"
            ),
            Some("s3://b/wh/db/events".to_string())
        );
    }
}
