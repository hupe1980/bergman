//! Which files a table still needs.
//!
//! This is the most safety-critical computation in Bergman: everything that
//! deletes anything asks this module what may be kept, and a set that is
//! missing one live file is a set that destroys a table. It is therefore
//! deliberately conservative in one direction — an error anywhere aborts the
//! whole computation rather than returning a partial set, because a partial
//! reachable set is indistinguishable from a complete one and would license
//! deleting everything it failed to read.

use std::collections::{HashMap, HashSet};

use futures::stream::{self, StreamExt, TryStreamExt};
use iceberg::spec::{ManifestFile, ManifestList};
use iceberg::table::Table;

use crate::error::{Error, Result};

/// Every file a table's retained metadata refers to: data and delete files,
/// manifests, manifest lists, statistics, and each `metadata.json` the log names.
#[derive(Debug, Default, Clone)]
pub struct ReachableSet {
    /// Normalized, because the set is only ever compared against.
    paths: HashSet<String>,
}

impl ReachableSet {
    /// How many files are reachable.
    pub fn len(&self) -> usize {
        self.paths.len()
    }

    /// Whether nothing is reachable.
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// Whether a path is reachable, comparing normalized forms.
    pub fn contains(&self, path: &str) -> bool {
        self.paths.contains(&normalize(path))
    }

    /// The object keys of files recorded outside `location`'s bucket: the same
    /// key there and here may be one object under two names.
    pub fn keys_outside(&self, location: &str) -> HashSet<String> {
        let location = normalize(location);
        let bucket = authority(&location);
        self.paths
            .iter()
            .filter(|path| authority(path) != bucket)
            .map(|path| object_key(path).to_string())
            .collect()
    }

    /// Add a file.
    pub fn insert(&mut self, path: &str) {
        self.paths.insert(normalize(path));
    }
}

/// A recorded size, which the spec stores signed.
fn recorded(size: i64) -> u64 {
    size.max(0) as u64
}

/// The `scheme://bucket` a path starts with.
fn authority(path: &str) -> &str {
    path.strip_suffix(object_key(path)).unwrap_or(path)
}

/// What a path names inside its bucket, whatever the bucket is called.
pub fn object_key(path: &str) -> &str {
    let key = match path.split_once("://") {
        Some((_, rest)) => rest.split_once('/').map_or("", |(_, key)| key),
        // Hadoop writes a local path as `file:/…`.
        None => path.strip_prefix("file:").unwrap_or(path),
    };
    key.trim_start_matches('/')
}

/// Normalize a path for comparison.
///
/// The same object is spelled differently by different writers: `s3://` and
/// `s3a://` for the same bucket, a doubled slash from a naive path join, a
/// trailing slash. A reachable set that missed one spelling would mark a live
/// file as garbage, so comparison happens on a normalized form — and the
/// normalization deliberately keeps only what identifies the *object*.
pub fn normalize(path: &str) -> String {
    // Scheme aliases first, so `s3a://b/k` and `s3://b/k` compare equal.
    let path = match path.split_once("://") {
        Some((scheme, rest)) => {
            let canonical = match scheme.to_ascii_lowercase().as_str() {
                "s3" | "s3a" | "s3n" => "s3",
                "gs" | "gcs" => "gs",
                "abfs" | "abfss" => "abfss",
                "wasb" | "wasbs" => "wasbs",
                other => return collapse_slashes(&format!("{other}://{rest}")),
            };
            format!("{canonical}://{rest}")
        }
        None => path.to_string(),
    };
    collapse_slashes(&path)
}

fn collapse_slashes(path: &str) -> String {
    let (prefix, rest) = match path.split_once("://") {
        Some((scheme, rest)) => (format!("{scheme}://"), rest.to_string()),
        None => (String::new(), path.to_string()),
    };

    let mut out = String::with_capacity(rest.len());
    let mut last_was_slash = false;
    for ch in rest.chars() {
        if ch == '/' {
            if !last_was_slash {
                out.push(ch);
            }
            last_was_slash = true;
        } else {
            out.push(ch);
            last_was_slash = false;
        }
    }
    while out.ends_with('/') {
        out.pop();
    }

    format!("{prefix}{out}")
}

/// Compute every file the table's retained metadata refers to.
///
/// Walks **all** retained snapshots, not only the current one: a snapshot kept
/// for time travel needs its data files as much as the current one does.
///
/// In two flat phases rather than a walk per snapshot, so that `concurrency` is
/// the number of requests outstanding and not a factor of it.
pub async fn compute(table: &Table, concurrency: usize) -> Result<ReachableSet> {
    let metadata = table.metadata();
    let mut reachable = ReachableSet::default();

    for (path, _) in statistics(table) {
        reachable.insert(path);
    }

    // Every `metadata.json` the log still names, plus the current one. These
    // are ordinary objects under the table location and would otherwise look
    // exactly like garbage to a scanner.
    for entry in metadata.metadata_log() {
        reachable.insert(&entry.metadata_file);
    }
    if let Some(current) = table.metadata_location() {
        reachable.insert(current);
    }

    // The pointer a Hadoop-layout table uses to find its current metadata. A
    // REST catalog keeps the pointer itself and never writes this file, but a
    // table that was migrated from a Hadoop catalog still has one — and it
    // matches nothing in the metadata, so a scanner would see it as garbage and
    // delete the only thing that says which `metadata.json` is current.
    reachable.insert(&format!(
        "{}/metadata/version-hint.text",
        metadata.location().trim_end_matches('/')
    ));

    let lists: Vec<ManifestList> = stream::iter(metadata.snapshots())
        .map(|snapshot| crate::catalog::read::manifest_list(table, snapshot))
        .buffer_unordered(concurrency.max(1))
        // Aborts on the first error; see the module's documentation.
        .try_collect()
        .await?;
    for snapshot in metadata.snapshots() {
        reachable.insert(snapshot.manifest_list());
    }

    let manifests = distinct(&lists);
    for manifest in manifests.values() {
        reachable.insert(&manifest.manifest_path);
    }
    let mut files = entries(table, manifests.into_values(), concurrency);
    while let Some(files) = files.next().await {
        for (path, _) in files? {
            reachable.insert(&path);
        }
    }

    Ok(reachable)
}

/// Files an expiration left behind.
#[derive(Debug, Default)]
pub struct Unreferenced {
    /// Each by the name the metadata gives it, with its size where recorded.
    pub files: Vec<(String, Option<u64>)>,
    /// Manifest lists and manifests of expired snapshots that could not be read.
    /// What only they name is not in `files`.
    pub unread: usize,
}

/// The files that only the `expired` snapshots of `before` needed, given that
/// `after` is the table without them.
///
/// The two sides fail differently. Reading what is **retained** is
/// all-or-nothing, for the reason [`compute`] is. An **expired** snapshot whose
/// manifests cannot be read contributes nothing: that keeps files, and it is
/// what another maintainer deleting the same ones looks like.
///
/// Costs one read per retained manifest list, and beyond that only what expired:
/// a manifest both sides name is not read, and the retained manifests are
/// read only when an expired one names a data file.
pub async fn unreferenced(
    before: &Table,
    expired: &HashSet<i64>,
    after: &Table,
    concurrency: usize,
) -> Result<Unreferenced> {
    let mut found = Unreferenced::default();

    let retained: Vec<ManifestList> = stream::iter(after.metadata().snapshots())
        .map(|snapshot| crate::catalog::read::manifest_list(after, snapshot))
        .buffer_unordered(concurrency.max(1))
        .try_collect()
        .await?;
    let retained = distinct(&retained);

    let kept: HashSet<String> = after
        .metadata()
        .snapshots()
        .map(|s| normalize(s.manifest_list()))
        .chain(statistics(after).map(|(path, _)| normalize(path)))
        .collect();
    let gone = before.metadata().snapshots().filter(|s| {
        expired.contains(&s.snapshot_id()) && !kept.contains(&normalize(s.manifest_list()))
    });
    let gone: Vec<(&str, Result<ManifestList>)> = stream::iter(gone)
        .map(|snapshot| async move {
            let list = crate::catalog::read::manifest_list(before, snapshot).await;
            (snapshot.manifest_list(), list)
        })
        .buffer_unordered(concurrency.max(1))
        .collect()
        .await;
    let mut lists = Vec::new();
    for (path, list) in gone {
        match list {
            Ok(list) => {
                found.files.push((path.to_string(), None));
                lists.push(list);
            }
            Err(error) => found.skip(path, &error),
        }
    }

    let mut manifests = distinct(&lists);
    manifests.retain(|path, _| !retained.contains_key(path));

    // By normalized path, because a file is one object however two manifests
    // spell it, and with the spelling it has to be deleted by.
    let mut candidates: HashMap<String, (String, Option<u64>)> = HashMap::new();
    let mut read = stream::iter(manifests.into_values())
        .map(|manifest| async move { (manifest, files_of(before, manifest).await) })
        .buffer_unordered(concurrency.max(1));
    while let Some((manifest, files)) = read.next().await {
        let path = &manifest.manifest_path;
        match files {
            Ok(files) => {
                let size = recorded(manifest.manifest_length);
                found.files.push((path.clone(), Some(size)));
                for (path, size) in files {
                    candidates.insert(normalize(&path), (path, Some(size)));
                }
            }
            Err(error) => found.skip(path, &error),
        }
    }

    if !candidates.is_empty() {
        let mut files = entries(after, retained.into_values(), concurrency);
        while let Some(files) = files.next().await {
            for (path, _) in files? {
                candidates.remove(&normalize(&path));
            }
        }
    }
    found.files.extend(candidates.into_values());
    found.files.extend(
        statistics(before)
            .filter(|(path, _)| !kept.contains(&normalize(path)))
            .map(|(path, size)| (path.to_string(), Some(size))),
    );
    Ok(found)
}

impl Unreferenced {
    fn skip(&mut self, path: &str, error: &Error) {
        tracing::warn!(
            file = %path,
            %error,
            "metadata of an expired snapshot could not be read; what only it names is not cleaned up"
        );
        self.unread += 1;
    }
}

/// Statistics and partition statistics, each with its recorded size.
fn statistics(table: &Table) -> impl Iterator<Item = (&str, u64)> {
    let metadata = table.metadata();
    let table = metadata
        .statistics_iter()
        .map(|s| (s.statistics_path.as_str(), s.file_size_in_bytes));
    let partition = metadata
        .partition_statistics_iter()
        .map(|s| (s.statistics_path.as_str(), s.file_size_in_bytes));
    table
        .chain(partition)
        .map(|(path, size)| (path, recorded(size)))
}

/// The manifests these lists name, once each: an append-only table's tenth
/// snapshot names the same nine manifests its ninth did.
fn distinct(lists: &[ManifestList]) -> HashMap<String, &ManifestFile> {
    lists
        .iter()
        .flat_map(ManifestList::entries)
        .map(|manifest| (normalize(&manifest.manifest_path), manifest))
        .collect()
}

/// Every file each of these manifests names, a manifest at a time.
fn entries<'a>(
    table: &'a Table,
    manifests: impl Iterator<Item = &'a ManifestFile> + Send + 'a,
    concurrency: usize,
) -> impl futures::Stream<Item = Result<Vec<(String, u64)>>> + Send + 'a {
    Box::pin(
        stream::iter(manifests)
            .map(move |manifest| files_of(table, manifest))
            .buffer_unordered(concurrency.max(1)),
    )
}

/// The files a manifest has live, each with its size.
///
/// An entry marked deleted is the record of a removal and keeps nothing: every
/// snapshot that still reads the file has it live in a manifest of its own. Java
/// counts the same way.
async fn files_of(table: &Table, manifest: &ManifestFile) -> Result<Vec<(String, u64)>> {
    let manifest = crate::catalog::read::manifest(table, manifest).await?;
    let live = manifest.entries().iter().filter(|e| e.is_alive());
    Ok(live
        .map(|e| {
            let size = e.data_file().file_size_in_bytes();
            (e.file_path().to_string(), size)
        })
        .collect())
}

/// Whether `path` lies inside `location`, comparing whole path segments.
///
/// Segment-wise, because object stores match prefixes as raw strings: a table
/// at `…/events` shares a string prefix with `…/events_archive`, and a
/// containment check that missed the difference would let one table's
/// maintenance delete another's files.
pub fn is_inside(location: &str, path: &str) -> bool {
    let location = normalize(location);
    let path = normalize(path);

    match path.strip_prefix(&location) {
        // The boundary must fall on a separator. Without this, `…/events` would
        // contain `…/events_archive/data.parquet`.
        Some(rest) => rest.starts_with('/'),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_keys_recorded_in_another_bucket_are_outside() {
        let mut set = ReachableSet::default();
        for path in ["s3a://b/t/here", "s3://alias/t/there", "file:/t/local"] {
            set.insert(path);
        }
        let outside = set.keys_outside("s3://b/t");
        assert_eq!(
            outside,
            HashSet::from(["t/there".to_string(), "t/local".to_string()])
        );
    }

    #[test]
    fn scheme_aliases_normalize_together() {
        // A table written by Spark with `s3a://` and read by Bergman as `s3://`
        // is the same object; treating them as different marks live files as
        // garbage.
        assert_eq!(normalize("s3a://b/k/f.parquet"), "s3://b/k/f.parquet");
        assert_eq!(normalize("s3n://b/k/f.parquet"), "s3://b/k/f.parquet");
        assert_eq!(normalize("gcs://b/k"), "gs://b/k");
        assert_eq!(normalize("abfs://c/k"), "abfss://c/k");
    }

    #[test]
    fn doubled_slashes_and_trailing_slashes_collapse() {
        // A naive path join produces `location + "/" + name` where location
        // already ended in a slash.
        assert_eq!(normalize("s3://b//k///f.parquet"), "s3://b/k/f.parquet");
        assert_eq!(normalize("s3://b/k/"), "s3://b/k");
    }

    #[test]
    fn an_unknown_scheme_is_left_alone_but_still_cleaned() {
        assert_eq!(normalize("hdfs://n//a/b/"), "hdfs://n/a/b");
    }

    #[test]
    fn containment_is_segment_wise() {
        // The check that keeps one table's maintenance out of another's files.
        assert!(is_inside(
            "s3://b/wh/db/events",
            "s3://b/wh/db/events/data/f.parquet"
        ));
        assert!(!is_inside(
            "s3://b/wh/db/events",
            "s3://b/wh/db/events_archive/f.parquet"
        ));
        assert!(!is_inside(
            "s3://b/wh/db/events",
            "s3://b/wh/db/other/f.parquet"
        ));
    }

    #[test]
    fn containment_survives_spelling_differences() {
        assert!(is_inside("s3a://b/wh/t", "s3://b/wh/t/data/f.parquet"));
        assert!(is_inside("s3://b/wh/t/", "s3://b/wh/t/data/f.parquet"));
    }

    #[test]
    fn a_location_does_not_contain_itself() {
        // Nothing should ever propose deleting the table directory itself, and
        // a containment check that said yes would permit exactly that.
        assert!(!is_inside("s3://b/wh/t", "s3://b/wh/t"));
    }

    #[test]
    fn reachable_lookup_normalizes_the_query() {
        let mut set = ReachableSet::default();
        set.insert("s3://b/wh/t/data/f.parquet");
        // Asked with the other spelling, the answer must still be "reachable".
        assert!(set.contains("s3a://b/wh/t//data/f.parquet"));
        assert!(!set.contains("s3://b/wh/t/data/other.parquet"));
    }
}
