//! Compaction: rewriting a partition's small files, with its delete files
//! applied.
//!
//! The commit half lives in [`crate::commit`]; this is the data half. Reading
//! is upstream's scan pipeline for the data and the **positional** deletes —
//! which become a Parquet row selection, so a deleted row is never decoded —
//! and Bergman's own hash anti-join for the **equality** deletes (see the
//! `rewrite` submodule). What reaches the writer is surviving rows, and writing
//! them back at a higher sequence number is what retires the delete files.
//!
//! # The four rules that matter
//!
//! 1. **Only the files a rewrite would improve are read.** A partition earns a
//!    rewrite as a whole, but the files already at the right size gain nothing
//!    from being read and written back. Rewriting them is not incorrect, just
//!    enormously expensive.
//!
//! 2. **A rewrite may remove a delete file only if every data file that delete
//!    file applies to is inside the group being rewritten.** A delete file
//!    shared with a file outside the group is still doing work for that file,
//!    and dropping it resurrects the rows it was hiding. That is why planning
//!    happens over the *whole* table before anything is rewritten: the question
//!    "does this delete file apply anywhere else?" cannot be answered from
//!    inside the group.
//!
//! 3. **Rows in equal rows out.** Every group checks the read side — what the
//!    pipeline streamed against what the input manifests said — *and* the write
//!    side — what the output files hold against what reached the writer — and
//!    refuses to commit when either disagrees. Both are metadata, so both are
//!    free. A rewrite that silently lost rows looks exactly like one that
//!    worked, and the table it produces is wrong forever.
//!
//! 4. **A group never spans partition specs, and never rewrites files written
//!    under a spec other than the table's current one.** Output is written
//!    under the current spec; claiming it replaces files partitioned
//!    differently would mis-file every row in it.

mod manifest_entry;
mod rewrite;
mod writer;

use std::collections::{HashMap, HashSet};

use futures::StreamExt;
use iceberg::TableIdent;
use iceberg::scan::FileScanTask;
use iceberg::spec::DataFileFormat;
use iceberg::table::Table;

use crate::commit::{BranchRetention, FileRef, RewriteFiles, SnapshotProducer, TableCommitter};
use crate::error::{Error, Result};
use crate::health::PartitionKey as HealthPartitionKey;
use crate::obs::{MaintenanceObserver, OperationContext};
use crate::ops::reachability::normalize;
use crate::ops::{MAX_COMMIT_ATTEMPTS, OpEnv, TableLoader, retry_delay};
use crate::plan::{Changes, OperationResult};
use crate::policy::{EffectiveCompaction, SortColumn, TableRef};
use crate::util::human_bytes;

/// How many file groups may fail in a row before compaction gives up on a table
/// for this cycle.
///
/// A failing group has already read and written its files by the time it fails,
/// so this cost is paid per group. Three in a row means the reason is the table
/// or the catalog rather than the group. Spark bounds the same thing with
/// `partial-progress.max-failed-commits`.
const MAX_CONSECUTIVE_GROUP_FAILURES: usize = 3;

/// What a compaction did.
#[derive(Debug, Clone, Default)]
struct CompactOutcome {
    // File groups rewritten.
    groups: usize,
    // Partitions touched.
    partitions: usize,
    // Data files read and replaced.
    files_removed: usize,
    // Delete files fully applied and retired.
    deletes_retired: usize,
    // Delete files removed because they applied to no live data file.
    dangling_deletes_removed: usize,
    // Files written.
    files_written: usize,
    // Bytes read.
    bytes_read: u64,
    // Bytes written.
    bytes_written: u64,
    // Groups skipped, with the reason.
    skipped: Vec<String>,
    // Why the first group that did not land did not.
    failure: Option<Failure>,
}

/// What stopped a group, worst last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Failure {
    /// The table moved.
    Conflict,
    /// Bergman declined.
    Refused,
    /// Something broke.
    Error,
}

impl CompactOutcome {
    /// Record a group, or the dangling-delete pass, that did not land.
    fn skip(&mut self, what: &str, error: &Error) {
        let failure = match error {
            e if e.is_replan() => Failure::Conflict,
            Error::Refused { .. } => Failure::Refused,
            _ => Failure::Error,
        };
        self.failure = self.failure.max(Some(failure));
        self.skipped.push(match failure {
            Failure::Conflict => format!("{what}: {error}; will replan next cycle"),
            _ => format!("{what}: {error}"),
        });
    }
}

/// The inputs every group of one compaction run shares.
///
/// Bundled rather than threaded as a dozen parameters: they are all constant
/// for the run, and a long positional list is where a caller eventually swaps
/// two `u64`s that mean different things.
struct Job<'a> {
    ident: &'a TableIdent,
    loader: &'a dyn TableLoader,
    committer: &'a dyn TableCommitter,
    settings: &'a Settings,
    observer: &'a dyn MaintenanceObserver,
    ctx: OperationContext<'a>,
    /// How much machine one group's rewrite may use.
    tuning: rewrite::Tuning,
}

/// One snapshot, in the two views a rewrite needs.
///
/// They move together. Each answers a different question about the same
/// snapshot — what the table is, and which files are live with which deletes
/// applying to each — so mixing readings from two snapshots is a rewrite
/// reasoning about a table that never existed.
///
/// Reloaded whenever the table moves, including when *we* moved it: every group
/// commits on its own, so a group offered against the plan-time parent would
/// lose its compare-and-swap to the group before it, after reading and writing
/// its whole group to find out.
struct TableState {
    table: Table,
    tasks: Vec<FileScanTask>,
}

impl TableState {
    /// Read both views of the table as it currently stands.
    async fn load(loader: &dyn TableLoader, ident: &TableIdent) -> Result<Self> {
        let table = loader.reload(ident).await?;
        Self::of(table).await
    }

    /// The same, for a table already in hand.
    async fn of(table: Table) -> Result<Self> {
        let tasks = plan_all(&table).await?;
        Ok(Self { table, tasks })
    }

    /// The partition a scanned file belongs to, under the spec it was written
    /// with.
    ///
    /// Both halves come from the task, which carries the manifest entry's own
    /// partition tuple and the spec that manifest was written under. The key is
    /// rendered by [`crate::health`], which is also what the planner carries,
    /// so the plan and the rewrite agree on what a partition is by construction
    /// rather than by two implementations happening to match.
    ///
    /// `None` when the scan did not attach a spec, which it always does for a
    /// task planned from a manifest; a file whose partition is unknown is never
    /// rewritten, because its rows could be filed anywhere.
    fn partition_of(&self, task: &FileScanTask) -> Option<HealthPartitionKey> {
        let spec = task.partition_spec()?;
        if spec.is_unpartitioned() {
            return Some(HealthPartitionKey::unpartitioned(spec.spec_id()));
        }
        let schema = self.table.metadata().current_schema();
        Some(HealthPartitionKey::new(spec, schema, task.partition()?))
    }

    /// The live tasks whose paths are `wanted`.
    ///
    /// Selected by path from *this* snapshot's tasks, never by reusing the ones
    /// a previous reading captured. A stale [`FileScanTask`] carries the delete
    /// files that applied to it then; if a commit since added an equality delete
    /// covering one of these data files, reading with the old list would not
    /// apply it — and its rows would be written straight back into the compacted
    /// output, leaving no trace.
    fn select(&self, wanted: &HashSet<String>) -> Vec<FileScanTask> {
        self.tasks
            .iter()
            .filter(|t| wanted.contains(&normalize(t.data_file_path())))
            .cloned()
            .collect()
    }
}

/// The same scan task read under `schema`, projecting its top-level columns.
///
/// A scan plans under the current *snapshot's* schema, and a schema change makes
/// no snapshot: until the next write, that is not the schema the rewrite writes
/// under. Reading under the write schema has the reader resolve every column by
/// field id, so a dropped column is dropped rather than written as its
/// neighbour.
fn under_schema(task: &FileScanTask, schema: &iceberg::spec::SchemaRef) -> Result<FileScanTask> {
    let ids = schema.as_struct().fields().iter().map(|f| f.id).collect();
    rebuild(task, schema.clone(), task.deletes().to_vec(), ids)
}

/// The same scan task with a different delete list and projection.
///
/// `FileScanTask` is immutable and validated on construction, so a task that
/// must drop the deletes Bergman applies itself is rebuilt from every field the
/// scan gave it. One function, so a field upstream adds is copied in one place
/// — a rebuilt task that silently lost its partition, its name mapping or its
/// encryption key would read the file differently from the scan that planned it.
pub(crate) fn retask(
    task: &FileScanTask,
    deletes: Vec<iceberg::scan::FileScanTaskDeleteFile>,
    project_field_ids: Vec<i32>,
) -> Result<FileScanTask> {
    rebuild(task, task.schema_ref(), deletes, project_field_ids)
}

fn rebuild(
    task: &FileScanTask,
    schema: iceberg::spec::SchemaRef,
    deletes: Vec<iceberg::scan::FileScanTaskDeleteFile>,
    project_field_ids: Vec<i32>,
) -> Result<FileScanTask> {
    FileScanTask::builder()
        .with_file_size_in_bytes(task.file_size_in_bytes())
        .with_start(task.start())
        .with_length(task.length())
        .with_record_count(task.record_count())
        .with_first_row_id(task.first_row_id())
        .with_data_sequence_number(task.data_sequence_number())
        .with_data_file_path(task.data_file_path().to_string())
        .with_data_file_format(task.data_file_format())
        .with_schema(schema)
        .with_project_field_ids(project_field_ids)
        .with_predicate(task.predicate().cloned())
        .with_deletes(deletes)
        .with_partition(task.partition().cloned())
        .with_partition_spec(task.partition_spec().cloned())
        .with_name_mapping(task.name_mapping().cloned())
        .with_unified_partition_type(task.unified_partition_type().cloned())
        .with_case_sensitive(task.case_sensitive())
        .with_key_metadata(task.key_metadata().map(Box::from))
        .build()
        .map_err(|e| Error::Storage(Box::new(e)))
}

/// The resolved knobs a rewrite reads, flattened out of the policy.
struct Settings {
    target: u64,
    sort: Option<Vec<SortColumn>>,
    memory_budget: u64,
    max_group_bytes: u64,
    max_input_files: usize,
    /// Below this a file counts as small; above `large` it counts as oversized.
    /// Together they decide which of a partition's files are read at all.
    small: u64,
    large: u64,
    /// Whether every file is read, whatever its size.
    rewrite_all: bool,
}

impl Settings {
    /// Whether one scanned file earns a place in a rewrite.
    ///
    /// The executor's version of [`crate::policy::EffectiveCompaction::is_eligible`],
    /// and exact where the planner's is not: the planner reads manifests, which
    /// do not say which data file a delete applies to, while a `FileScanTask`
    /// carries precisely the deletes that apply to it. So the planner is
    /// conservative — a delete-triggered partition offers all its files — and
    /// this narrows that to the files a rewrite actually improves.
    fn is_eligible(&self, task: &FileScanTask) -> bool {
        self.rewrite_all
            || !task.deletes().is_empty()
            || task.file_size_in_bytes() < self.small
            || task.file_size_in_bytes() > self.large
    }
}

/// One unit of rewriting: the files that will become one commit.
struct FileGroup {
    partition: HealthPartitionKey,
    /// Which group this is within its partition, for legible diagnostics.
    index: usize,
    tasks: Vec<FileScanTask>,
}

impl FileGroup {
    /// What rewriting this group buys, counted in file objects.
    ///
    /// - **Consolidation**, `inputs − outputs`: the objects a reader stops
    ///   having to open.
    /// - **Splittability**, `outputs − inputs`: one file too large to divide is
    ///   a task no reader can parallelise, so producing *more* files than were
    ///   consumed is equally the point.
    /// - **Delete files applying**: retiring one removes an object every scan of
    ///   the partition opens. Counted as applying rather than retirable, because
    ///   whether a delete is shared is a whole-table question and this is a
    ///   per-group estimate.
    ///
    /// The first two are `inputs.abs_diff(outputs)`: both measure how far the
    /// group moves the partition toward one file per target-sized chunk, and a
    /// group already at that shape correctly scores zero.
    ///
    /// Floored at 1, so a group admitted by a rule this does not model sorts by
    /// cost rather than dividing to nothing.
    fn benefit(&self, settings: &Settings) -> u64 {
        let inputs = self.tasks.len();
        // Deliberately not clamped to `inputs`: a group splitting an oversized
        // file produces more files than it consumed, and that is the benefit,
        // not an error in the estimate.
        let outputs = if settings.target == 0 {
            inputs
        } else {
            self.bytes().div_ceil(settings.target).max(1) as usize
        };

        let deletes: HashSet<&str> = self
            .tasks
            .iter()
            .flat_map(|t| t.deletes().iter())
            .map(|d| d.file_path.as_str())
            .collect();

        (inputs.abs_diff(outputs) + deletes.len()).max(1) as u64
    }

    fn bytes(&self) -> u64 {
        self.tasks.iter().map(|t| t.file_size_in_bytes()).sum()
    }
}

impl std::fmt::Display for FileGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "partition {}", self.partition)?;
        if self.index > 0 {
            write!(f, " (group {})", self.index + 1)?;
        }
        Ok(())
    }
}

/// Compact the partitions a plan identified, rewriting the files whose size or
/// deletes call for it.
pub async fn run(
    env: &OpEnv<'_>,
    settings: &EffectiveCompaction,
    partitions: &[HealthPartitionKey],
) -> Result<OperationResult> {
    compact(env, settings, partitions, false).await
}

/// The same, rewriting **every** file of those partitions.
pub async fn run_all(
    env: &OpEnv<'_>,
    settings: &EffectiveCompaction,
    partitions: &[HealthPartitionKey],
) -> Result<OperationResult> {
    compact(env, settings, partitions, true).await
}

async fn compact(
    env: &OpEnv<'_>,
    settings: &EffectiveCompaction,
    partitions: &[HealthPartitionKey],
    rewrite_all: bool,
) -> Result<OperationResult> {
    let table = env.table;
    let table_ref = env.table_ref();
    let metadata = table.metadata();

    if metadata.current_snapshot().is_none() {
        return Ok(OperationResult::NoOp {
            detail: "the table has never been written to".into(),
        });
    }

    // Compaction reads every manifest in the table before it reads a byte of
    // data. A table whose manifests are encrypted is refused by name here as
    // well as in the planner.
    env.require_readable_manifests("compact")?;

    if let Some(hazard) = crate::health::schema_hazard(metadata) {
        return Err(Error::refused("compact", table_ref, hazard));
    }

    // Iceberg's data file formats are Parquet, Avro and ORC. Bergman handles
    // Parquet and only Parquet, in both directions: upstream's `ArrowReader`
    // builds a `ParquetRecordBatchStreamBuilder` regardless of what a task's
    // `data_file_format` says, and the write side is `ParquetWriterBuilder`.
    //
    // A table declaring `write.format.default = "orc"` is refused here rather
    // than rewritten into Parquet behind its owner's back. The *files* are
    // checked separately, per group, because a table can hold files in a format
    // it no longer writes — see `rewrite_once`.
    let write_format = metadata
        .properties()
        .get("write.format.default")
        .map(|s| s.trim().to_ascii_lowercase());
    if let Some(format) = write_format
        && format != "parquet"
    {
        return Err(Error::refused(
            "compact",
            table_ref,
            format!(
                "the table's write.format.default is {format:?}; Bergman reads and writes \
                 only Parquet, and a rewrite must not silently change a table's format"
            ),
        ));
    }

    let resolved = Settings {
        target: settings.target_file_size.value,
        sort: settings.sort.as_ref().map(|r| r.value.clone()),
        memory_budget: settings.max_sort_memory.value,
        max_group_bytes: settings.max_group_bytes.value,
        max_input_files: settings.max_input_files.value,
        small: settings.small_file_threshold(),
        large: settings.large_file_threshold(),
        rewrite_all,
    };

    // Checked before anything is read: a typo in a policy should cost a
    // metadata lookup, not a full partition read followed by a failure.
    if let Some(columns) = &resolved.sort {
        check_sort_columns(table_ref, metadata, columns)?;
    }

    // Plan the whole table once. Two things need this rather than a
    // group-scoped scan: deciding which delete files are exclusive to a group,
    // and finding delete files that apply to nothing at all. The manifest index
    // comes with it, because the scan omits a file's partition and a delete
    // file's format and both are needed per group.
    let mut state = TableState::of(table.clone()).await?;

    let job = Job {
        ident: env.ident,
        loader: env.loader,
        committer: env.committer,
        settings: &resolved,
        observer: env.observer,
        ctx: env.ctx,
        tuning: rewrite::Tuning {
            parallelism: env.compaction_parallelism,
            read_concurrency: env.io_concurrency,
        },
    };

    let groups = job.build_groups(&state, partitions)?;
    let mut outcome = CompactOutcome::default();
    let mut touched: HashSet<HealthPartitionKey> = HashSet::new();
    let mut consecutive_failures = 0usize;

    // Each group commits on its own, so one conflict costs one group's work
    // rather than the table's. Partial progress is progress — it is what makes
    // compacting an actively-written table tractable at all.
    for group in &groups {
        match job.rewrite_and_commit(&state, group).await {
            Ok(Some(stats)) => {
                outcome.groups += 1;
                touched.insert(group.partition.clone());
                outcome.files_removed += stats.files_removed;
                outcome.deletes_retired += stats.deletes_retired;
                outcome.files_written += stats.files_written;
                outcome.bytes_read += stats.bytes_read;
                outcome.bytes_written += stats.bytes_written;
                consecutive_failures = 0;

                // That commit moved `main`. The next group is offered against
                // the snapshot this one produced, not the one the plan was
                // built on — otherwise it loses its compare-and-swap to us and
                // pays a full read and write of its data to discover it. This
                // read is metadata only, and it is the same read the retry
                // would have done anyway; doing it here means doing it *before*
                // the wasted rewrite rather than after.
                match TableState::load(job.loader, job.ident).await {
                    Ok(fresh) => state = fresh,
                    // The table cannot be re-read, so no later group can be
                    // offered honestly. Stopping keeps what has been committed
                    // and says why; carrying on would mean rewriting groups
                    // against a snapshot known to be stale.
                    Err(e) => {
                        outcome.skipped.push(format!(
                            "stopped after {} groups: the table could not be re-read ({e})",
                            outcome.groups
                        ));
                        break;
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                consecutive_failures += 1;
                outcome.skip(&group.to_string(), &e);
            }
        }

        // A group that fails has already read and written its whole file group
        // to find out. When several in a row fail, the reason is almost never
        // the group: it is the table being written hard, a credential that
        // stopped working, a catalog refusing the commit. Carrying on spends a
        // full rewrite per group to be told the same thing, and on a table with
        // a hundred groups that is the entire cycle's I/O budget burned on
        // work that lands nowhere.
        //
        // So the operation stops and says so. Nothing is lost: no group's
        // failure changed the table, and the next cycle replans from wherever
        // the table actually is. Spark bounds the same thing with
        // `partial-progress.max-failed-commits`.
        if consecutive_failures >= MAX_CONSECUTIVE_GROUP_FAILURES {
            outcome.skipped.push(format!(
                "stopped after {consecutive_failures} groups failed in a row; \
                 the rest are left for the next cycle rather than rewritten to \
                 reach the same answer"
            ));
            break;
        }
    }
    outcome.partitions = touched.len();

    // A delete file that applies to no live data file is pure read overhead:
    // every scan still opens it and it hides nothing. Retiring those is the
    // cheapest win compaction has, and it is the operation that finally clears
    // up after a rewrite that could not retire a shared delete file at the time.
    match job.drop_dangling_deletes().await {
        Ok(count) => outcome.dangling_deletes_removed = count,
        Err(e) => outcome.skip("dangling deletes", &e),
    }

    Ok(describe(&outcome))
}

/// Turn an outcome into the line an operator reads.
fn describe(outcome: &CompactOutcome) -> OperationResult {
    if outcome.groups == 0 && outcome.dangling_deletes_removed == 0 {
        let why = format!("nothing was rewritten: {}", outcome.skipped.join("; "));
        // A table whose every group fails is not a table with nothing to do.
        return match outcome.failure {
            None => OperationResult::NoOp {
                detail: "nothing left to compact".into(),
            },
            Some(Failure::Conflict) => OperationResult::Conflicted { detail: why },
            Some(Failure::Refused) => OperationResult::Refused { reason: why },
            Some(Failure::Error) => OperationResult::Failed { error: why },
        };
    }

    let mut parts = Vec::new();
    if outcome.groups > 0 {
        parts.push(format!(
            "{} files ({}) rewritten into {} ({}) across {} groups in {} partitions",
            outcome.files_removed,
            human_bytes(outcome.bytes_read),
            outcome.files_written,
            human_bytes(outcome.bytes_written),
            outcome.groups,
            outcome.partitions,
        ));
    }
    if outcome.deletes_retired > 0 {
        parts.push(format!("{} delete files retired", outcome.deletes_retired));
    }
    if outcome.dangling_deletes_removed > 0 {
        parts.push(format!(
            "{} dangling delete files removed",
            outcome.dangling_deletes_removed
        ));
    }
    if !outcome.skipped.is_empty() {
        parts.push(format!(
            "{} groups skipped ({})",
            outcome.skipped.len(),
            outcome.skipped[0]
        ));
    }

    OperationResult::Succeeded {
        detail: parts.join(", "),
        changes: Changes {
            data_files_read: Some(outcome.files_removed as u64),
            data_bytes_read: Some(outcome.bytes_read),
            data_files_written: Some(outcome.files_written as u64),
            data_bytes_written: Some(outcome.bytes_written),
            delete_files_retired: Some(
                (outcome.deletes_retired + outcome.dangling_deletes_removed) as u64,
            ),
            ..Default::default()
        },
    }
}

#[derive(Default)]
struct GroupStats {
    files_removed: usize,
    deletes_retired: usize,
    files_written: usize,
    bytes_read: u64,
    bytes_written: u64,
}

/// Plan every live data file in the table, to be read under its current schema.
async fn plan_all(table: &Table) -> Result<Vec<FileScanTask>> {
    let scan = table.scan().build()?;
    let mut stream = scan.plan_files().await?;
    let schema = table.metadata().current_schema();

    let mut tasks = Vec::new();
    while let Some(task) = stream.next().await {
        tasks.push(under_schema(&task?, schema)?);
    }
    Ok(tasks)
}

impl Job<'_> {
    /// Split the planned partitions into the units that will each become one
    /// commit.
    ///
    /// A partition is not a unit of work. Spark bin-packs into groups bounded
    /// by `max-file-group-size-bytes` precisely because a partition can be
    /// arbitrarily large, and reading one in a single pass is how a compactor
    /// runs out of memory and how one conflict throws away hours of rewriting.
    /// Bounding by bytes *and* by file count covers both shapes of that
    /// problem: a few enormous files, and a hundred thousand tiny ones.
    fn build_groups(
        &self,
        state: &TableState,
        partitions: &[HealthPartitionKey],
    ) -> Result<Vec<FileGroup>> {
        let metadata = state.table.metadata();
        let current_spec_id = metadata.default_partition_spec_id();

        // Index the table's files by partition once, rather than re-scanning
        // the whole task list per partition. A table with ten thousand
        // partitions would otherwise cost ten thousand full passes.
        let mut by_partition: HashMap<HealthPartitionKey, Vec<&FileScanTask>> = HashMap::new();
        for task in &state.tasks {
            let Some(key) = state.partition_of(task) else {
                // The scan saw a file the manifests did not. Both read the same
                // snapshot, so this means the table moved underneath the plan;
                // rewriting a file whose partition is unknown could file its
                // rows anywhere.
                tracing::debug!(
                    table = %self.ctx.table,
                    file = %task.data_file_path(),
                    "scanned file carries no partition spec; skipping"
                );
                continue;
            };
            by_partition.entry(key).or_default().push(task);
        }

        let mut groups = Vec::new();

        for partition in partitions {
            // A partition whose files are all under an older spec cannot be
            // rewritten: output goes out under the *current* spec, and a commit
            // claiming it replaces files partitioned differently mis-files
            // every row. Refusing is the only correct answer, and the plan
            // reports it rather than silently skipping.
            if partition.spec_id != current_spec_id {
                tracing::info!(
                    table = %self.ctx.table,
                    partition = %partition,
                    spec_id = partition.spec_id,
                    current_spec_id,
                    "partition is under a superseded partition spec; not rewriting"
                );
                continue;
            }

            let Some(tasks) = by_partition.get(partition) else {
                continue;
            };

            // The rule that decides what compaction costs. A partition earns a
            // rewrite as a whole; only the files whose size or delete load is
            // the actual problem are read. Without this a partition that
            // triggers because a third of its files are small has the other two
            // thirds — already at target — read and written back for nothing,
            // which on a real table is the difference between rewriting
            // gigabytes and rewriting terabytes.
            let mut tasks: Vec<&FileScanTask> = tasks
                .iter()
                .copied()
                .filter(|task| self.settings.is_eligible(task))
                .collect();

            // Smallest first, so a group fills with the files that most need
            // merging and a partial run leaves the largest files alone — they
            // were closest to target anyway.
            tasks.sort_by_key(|t| t.file_size_in_bytes());

            for (index, chunk) in self
                .pack(&tasks)
                .into_iter()
                .filter(|chunk| self.worth_rewriting(chunk))
                .enumerate()
            {
                groups.push(FileGroup {
                    partition: partition.clone(),
                    index,
                    tasks: chunk.into_iter().cloned().collect(),
                });
            }
        }

        // Best value first, because a cycle can end before it runs out of
        // groups — a window closing, the byte budget spent, a `kill -9` — and
        // what has been committed by then is what it achieved.
        //
        // That is a knapsack: benefit against cost, under a byte budget. Greedy
        // by density is its standard approximation, and ranking on benefit alone
        // would make cost irrelevant (D30 in the architecture notes).
        //
        // Compared by cross-multiplication rather than as a ratio: exact, and
        // total, which `sort_by` requires and `f64` cannot promise. `u128`
        // because benefit × bytes can exceed `u64`. Ties break to the partition
        // key and index, so two runs of an unchanged table agree.
        //
        // Decorated once rather than recomputed in the comparator, which would
        // allocate a set per comparison.
        let mut ranked: Vec<(u64, u64, FileGroup)> = groups
            .into_iter()
            .map(|g| (g.benefit(self.settings), g.bytes().max(1), g))
            .collect();
        ranked.sort_by(|(ba, ca, a), (bb, cb, b)| {
            // ba/ca > bb/cb  <=>  ba*cb > bb*ca
            (*ba as u128 * *cb as u128)
                .cmp(&(*bb as u128 * *ca as u128))
                .reverse()
                .then_with(|| a.partition.cmp(&b.partition))
                .then_with(|| a.index.cmp(&b.index))
        });
        let groups: Vec<FileGroup> = ranked.into_iter().map(|(_, _, g)| g).collect();

        Ok(groups)
    }

    /// Whether one packed group earns its own commit.
    ///
    /// Deliberately *not* the policy's `min_input_files`: that is a trigger, and
    /// triggers are the planner's. A threshold evaluated in two places can
    /// drift, and the half that drifted would make `bergman plan` a promise
    /// `bergman run` broke.
    ///
    /// What is left is the question only a group can answer — would rewriting it
    /// change anything? More than one file, a file above the oversized
    /// threshold, or any delete file applying. A lone at-target file with none
    /// of those would be read and written back byte for byte.
    fn worth_rewriting(&self, chunk: &[&FileScanTask]) -> bool {
        !chunk.is_empty()
            && (self.settings.rewrite_all
                || chunk.len() > 1
                || has_deletes(chunk)
                || chunk
                    .iter()
                    .any(|t| t.file_size_in_bytes() > self.settings.large))
    }

    /// Bin-pack one partition's files into groups.
    fn pack<'t>(&self, tasks: &[&'t FileScanTask]) -> Vec<Vec<&'t FileScanTask>> {
        let mut packed: Vec<Vec<&FileScanTask>> = Vec::new();
        let mut current: Vec<&FileScanTask> = Vec::new();
        let mut bytes = 0u64;

        for task in tasks {
            let would_be = bytes.saturating_add(task.file_size_in_bytes());
            let full = !current.is_empty()
                && (would_be > self.settings.max_group_bytes
                    || current.len() >= self.settings.max_input_files);
            if full {
                packed.push(std::mem::take(&mut current));
                bytes = 0;
            }
            bytes = bytes.saturating_add(task.file_size_in_bytes());
            current.push(task);
        }

        if !current.is_empty() {
            packed.push(current);
        }
        packed
    }

    /// Rewrite one group and commit it, retrying against a reloaded table.
    ///
    /// A conflict is not retried by re-submitting: the outputs were written
    /// against a table that has since moved, so the group is rebuilt from the
    /// current snapshot and the rewrite is done again. Re-offering a commit
    /// computed against a stale table is how a concurrent delete gets
    /// discarded and its rows come back.
    async fn rewrite_and_commit(
        &self,
        state: &TableState,
        group: &FileGroup,
    ) -> Result<Option<GroupStats>> {
        // The group is named by the paths the plan chose, and its *tasks* are
        // taken from whichever snapshot is current at the time — see
        // [`TableState::select`] for why that distinction is the whole reason a
        // conflict reloads.
        let wanted: HashSet<String> = group
            .tasks
            .iter()
            .map(|t| normalize(t.data_file_path()))
            .collect();

        let mut borrowed = Some(state);
        let mut reloaded: Option<TableState> = None;

        for attempt in 0..MAX_COMMIT_ATTEMPTS {
            let current = borrowed.unwrap_or_else(|| reloaded.as_ref().expect("reloaded"));
            let tasks = current.select(&wanted);

            // Files a concurrent commit removed are simply gone, and rewriting
            // what remains is the honest continuation — until nothing worth
            // rewriting is left, which means somebody else did the work. That
            // is a success, just not ours.
            //
            // "Worth rewriting" is the same question `build_groups` asked, so
            // it is the same function: a lone oversized file is still worth
            // splitting after a conflict, and a rule spelled out twice is one
            // that can disagree with itself.
            if !self.worth_rewriting(&tasks.iter().collect::<Vec<_>>()) {
                return Ok(None);
            }

            match self.rewrite_once(current, group, &tasks).await {
                Ok(outcome) => return Ok(outcome),
                Err(e) if e.is_replan() && attempt + 1 < MAX_COMMIT_ATTEMPTS => {
                    tracing::debug!(
                        table = %self.ctx.table,
                        group = %group,
                        attempt = attempt + 1,
                        "rewrite lost its commit; reloading and rebuilding the group"
                    );
                    tokio::time::sleep(retry_delay(attempt)).await;

                    borrowed = None;
                    reloaded = Some(TableState::load(self.loader, self.ident).await?);
                }
                Err(e) => return Err(e),
            }
        }

        Err(Error::CommitConflict {
            table: self.ctx.table.to_string(),
            detail: format!("{MAX_COMMIT_ATTEMPTS} attempts all lost the compare-and-swap"),
        })
    }

    /// One attempt: read the group, write replacements, commit.
    async fn rewrite_once(
        &self,
        state: &TableState,
        group: &FileGroup,
        tasks: &[FileScanTask],
    ) -> Result<Option<GroupStats>> {
        let table_ref = self.ctx.table;
        let table = &state.table;
        let all_tasks = &state.tasks;
        if tasks.is_empty() {
            return Ok(None);
        }

        let in_group: HashSet<String> = tasks
            .iter()
            .map(|t| normalize(t.data_file_path()))
            .collect();

        // A group must never span partition specs: output goes out under one
        // spec, and a commit claiming it replaces files partitioned differently
        // mis-files every row in it.
        let spec_ids: HashSet<i32> = tasks
            .iter()
            .filter_map(|t| state.partition_of(t).map(|k| k.spec_id))
            .collect();
        if spec_ids.len() > 1 {
            return Err(Error::refused(
                "compact",
                table_ref,
                format!(
                    "{group} holds files under {} partition specs; \
                     rewriting across a spec change is not supported",
                    spec_ids.len()
                ),
            ));
        }

        // Every file this group would read has to be one the reader can read.
        // Upstream's `ArrowReader` opens a Parquet stream whatever a task's
        // `data_file_format` says, so an Avro or ORC file reaches it as a
        // failure to find a Parquet footer — a baffling error where a named
        // refusal belongs. A table can hold such files even when it writes
        // Parquet today: `write.format.default` describes the *next* file, not
        // the ones already there.
        if let Some(other) = tasks
            .iter()
            .find(|t| t.data_file_format() != DataFileFormat::Parquet)
        {
            return Err(Error::refused(
                "compact",
                table_ref,
                format!(
                    "{group} holds a {:?} data file ({}); Bergman reads only Parquet",
                    other.data_file_format(),
                    other.data_file_path()
                ),
            ));
        }

        // The same rule for the delete files that apply to the group, as the
        // manifest entry records each one's format. Reading a delete file
        // wrongly is worse than reading a data file wrongly: an equality delete
        // that fails to parse is one whose rows would not be removed.
        if let Some(delete) = tasks
            .iter()
            .flat_map(|t| t.deletes().iter())
            .find(|d| !readable_delete(d))
        {
            return Err(Error::refused(
                "compact",
                table_ref,
                format!(
                    "{group} is covered by a {:?} {:?} delete file ({}); \
                     Bergman reads Parquet delete files only",
                    delete.file_format, delete.file_type, delete.file_path
                ),
            ));
        }

        // The delete-file rule. A delete file referenced by anything outside
        // this group is still doing work there, so it stays — and because it
        // stays, the data files it applies to inside the group are still
        // correct after the rewrite.
        let deletes_elsewhere: HashSet<FileRef> = all_tasks
            .iter()
            .filter(|t| !in_group.contains(&normalize(t.data_file_path())))
            .flat_map(|t| t.deletes().iter())
            .map(FileRef::of_scan_delete)
            .collect();

        let deletes_in_group: HashSet<FileRef> = tasks
            .iter()
            .flat_map(|t| t.deletes().iter())
            .map(FileRef::of_scan_delete)
            .collect();

        let retirable = retirable_deletes(&deletes_in_group, &deletes_elsewhere);

        let bytes_read: u64 = tasks.iter().map(|t| t.file_size_in_bytes()).sum();

        // Rows expected out: what the manifests say went in. Metadata only, so
        // this costs nothing and still catches the failure that matters.
        let expected = expected_rows(tasks);

        let borrowed: Vec<&FileScanTask> = tasks.iter().collect();
        let rewritten = rewrite::rewrite_group(
            table,
            &borrowed,
            self.settings.target,
            self.settings.sort.as_deref(),
            self.settings.memory_budget,
            self.tuning,
        )
        .await?;
        let written = rewritten.files;

        // Rule 3. A rewrite that lost rows produces a table that is wrong
        // forever and looks fine, so the check is not optional and its failure
        // is not a warning. The outputs are abandoned; the orphan scanner
        // reclaims them after the grace period.
        //
        // Two comparisons, because a rewrite has two halves and each can lose
        // rows on its own. Both are metadata, so both are free.
        //
        // **Read side.** What the pipeline streamed against what the input
        // manifests said it would read. The count comes from the batches that
        // actually flowed, not from the output files' metadata: a writer that
        // dropped a batch would report its own output consistently, and a check
        // that trusted it would pass.
        let produced = rewritten.rows;
        if let Some(violation) = expected.and_then(|e| e.violated_by(produced)) {
            return Err(Error::refused(
                "compact",
                table_ref,
                format!("{group} {violation}"),
            ));
        }

        // **Write side.** What the output files claim to hold against what was
        // handed to the writer. This is the half the read-side check cannot
        // see: every row can reach the writer and still not reach a file, and
        // the resulting `DataFile`s are what the commit publishes — so if they
        // disagree with the stream that produced them, the commit would publish
        // a number no file backs.
        let persisted: u64 = written.iter().map(|f| f.record_count()).sum();
        if persisted != produced {
            return Err(Error::refused(
                "compact",
                table_ref,
                format!(
                    "{group}: {produced} rows were written but the output files account for \
                     {persisted}; refusing to commit files that do not hold what the rewrite read"
                ),
            ));
        }

        let bytes_written: u64 = written.iter().map(|f| f.file_size_in_bytes()).sum();
        let files_written = written.len();

        // A group whose rows were entirely deleted produces no files. That is a
        // legitimate outcome — the rewrite removes the inputs and adds nothing —
        // and it is how a partition emptied by deletes finally stops being read.
        // Data files own their paths outright, so their identity is the path.
        // The delete files appended below may not — see `FileRef`.
        let mut removed: Vec<FileRef> = tasks
            .iter()
            .map(|t| FileRef::path(t.data_file_path()))
            .collect();
        removed.extend(retirable.iter().cloned());

        let rewrite = RewriteFiles {
            removed,
            added: written,
        };

        let retention = BranchRetention::load(table).await?;
        let producer = SnapshotProducer::new(table, retention);
        let Some((requirements, updates)) = producer.rewrite_files(&rewrite).await? else {
            return Ok(None);
        };

        // The superseded files are announced before the commit that drops them,
        // so an observer sees what a rewrite is about to replace.
        //
        // Whole files only. A blob reference names a deletion vector inside a
        // Puffin container that other, live vectors may share, and this hook's
        // contract is "these paths are about to stop existing" — which is untrue
        // of the container and is exactly the misreading that deletes live
        // deletes. Dropping the entry is the commit's business; the file is the
        // orphan scanner's, once nothing names it at all.
        let announced: Vec<String> = rewrite
            .removed
            .iter()
            .filter(|r| !r.is_blob())
            .map(|r| r.path.clone())
            .collect();
        self.observer.deleting_files(self.ctx, &announced).await;

        self.committer
            .commit(self.ident, requirements, updates, self.ctx)
            .await?;

        Ok(Some(GroupStats {
            files_removed: tasks.len(),
            deletes_retired: retirable.len(),
            files_written,
            bytes_read,
            bytes_written,
        }))
    }

    /// Remove delete files that apply to no live data file.
    ///
    /// These accumulate whenever a rewrite could not retire a delete file
    /// because it was shared, and the *other* files it applied to were later
    /// rewritten too. Nothing else ever cleans them up, and every scan still
    /// opens each one. Java's `RewriteDataFiles` does the same thing under
    /// `remove-dangling-deletes`.
    async fn drop_dangling_deletes(&self) -> Result<usize> {
        // Reloaded, because the commits above moved the table and the question
        // "does this delete file apply to anything" must be asked of the table
        // as it now is.
        let table = self.loader.reload(self.ident).await?;
        let Some(parent) = table.metadata().current_snapshot().cloned() else {
            return Ok(0);
        };

        let retention = BranchRetention::load(&table).await?;
        let producer = SnapshotProducer::new(&table, retention);

        // The cheap question first, from the manifest list alone. Most tables
        // hold no delete file at all, and for those the whole operation is one
        // small read rather than a second full walk of the table's manifests on
        // every cycle.
        if !producer.has_delete_manifests(&parent).await? {
            return Ok(0);
        }

        let tasks = plan_all(&table).await?;
        let still_applied: HashSet<String> = tasks
            .iter()
            .flat_map(|t| t.deletes().iter())
            .map(|d| normalize(&d.file_path))
            .collect();

        let dangling = producer.dangling_delete_files(&still_applied).await?;
        if dangling.is_empty() {
            return Ok(0);
        }

        let rewrite = RewriteFiles {
            removed: dangling.clone(),
            added: Vec::new(),
        };
        let Some((requirements, updates)) = producer.rewrite_files(&rewrite).await? else {
            return Ok(0);
        };

        // Whole files only, for the reason in `rewrite_once`: retiring a
        // deletion vector drops a manifest entry, never a Puffin file.
        let announced: Vec<String> = dangling
            .iter()
            .filter(|r| !r.is_blob())
            .map(|r| r.path.clone())
            .collect();
        self.observer.deleting_files(self.ctx, &announced).await;
        self.committer
            .commit(self.ident, requirements, updates, self.ctx)
            .await?;

        Ok(dangling.len())
    }
}

/// Whether any file in a chunk carries delete files.
///
/// A single file is worth rewriting on its own only when doing so retires
/// something; otherwise it would be read and written back byte-for-byte.
fn has_deletes(chunk: &[&FileScanTask]) -> bool {
    chunk.iter().any(|t| !t.deletes().is_empty())
}

/// What the manifests say a group's rewrite should produce: a closed interval.
///
/// A rewrite can only ever *remove* rows, and it can only remove rows a delete
/// file names. Those two facts give a floor and a ceiling, and checking both is
/// what makes the contract mean something on the tables it matters for:
///
/// - **Ceiling** — every row read, from every input. Exceeding it means rows
///   were duplicated, which is what a scan side executed twice looks like.
/// - **Floor** — the rows of the inputs that **no delete file applies to**.
///   Nothing in the pipeline is allowed to drop those, whatever happens to
///   their neighbours.
///
/// The floor is the half that earns its keep. With no delete applying, floor and
/// ceiling coincide and the check is an equality — the strongest claim metadata
/// supports. The moment a single delete file applies, a ceiling-only check stops
/// detecting row *loss* entirely: a rewrite that silently dropped every row
/// would sit comfortably under it. That would leave the weakest check on
/// precisely the streaming and CDC tables this engine exists for.
///
/// The exact figure remains unknowable, and deliberately so: a delete file's
/// `record_count` is an upper bound on what it removes — the same row may be
/// named twice, and a positional delete may name a row already gone — so
/// subtracting it would fail honest rewrites. Partitioning the inputs into
/// "deletes apply" and "deletes do not" needs no such guess, because
/// `FileScanTask::deletes` is exact per file.
///
/// `None` when the scan reported no record count for some input, which happens
/// when a task covers part of a file. Checking a number that was never complete
/// would fail every rewrite of such a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExpectedRows {
    /// Rows that no delete file can remove, so none may go missing.
    floor: u64,
    /// Rows read, so none may be added.
    ceiling: u64,
}

impl ExpectedRows {
    /// Why `produced` is wrong, if it is.
    fn violated_by(self, produced: u64) -> Option<String> {
        if produced > self.ceiling {
            return Some(format!(
                "read {} rows and wrote {produced}; \
                 a rewrite can only remove rows, so refusing to commit one that added them",
                self.ceiling
            ));
        }
        if produced < self.floor {
            return Some(if self.floor == self.ceiling {
                format!(
                    "read {} rows and wrote {produced}; \
                     refusing to commit a rewrite that lost rows",
                    self.ceiling
                )
            } else {
                format!(
                    "wrote {produced} rows, but {} of the {} rows read carry no delete file \
                     and cannot legitimately disappear; refusing to commit",
                    self.floor, self.ceiling
                )
            });
        }
        None
    }
}

fn expected_rows(tasks: &[FileScanTask]) -> Option<ExpectedRows> {
    let mut floor = 0u64;
    let mut ceiling = 0u64;
    for task in tasks {
        let rows = task.record_count()?;
        ceiling = ceiling.saturating_add(rows);
        if task.deletes().is_empty() {
            floor = floor.saturating_add(rows);
        }
    }
    Some(ExpectedRows { floor, ceiling })
}

/// Refuse sort columns the table does not have, before anything is read.
///
/// A typo in a policy should cost a metadata check, not a full partition read
/// followed by a failure.
fn check_sort_columns(
    table_ref: &TableRef,
    metadata: &iceberg::spec::TableMetadata,
    columns: &[SortColumn],
) -> Result<()> {
    let schema = metadata.current_schema();
    for column in columns {
        if schema.field_by_name(&column.name).is_none() {
            return Err(Error::refused(
                "compact",
                table_ref,
                format!(
                    "sort column {:?} is not a column of this table",
                    column.name
                ),
            ));
        }
    }
    Ok(())
}

/// Which delete files a group may retire.
///
/// Split out so the rule can be tested directly: it is the one that resurrects
/// deleted rows when it is wrong, and nothing fails visibly when it is.
fn retirable_deletes(in_group: &HashSet<FileRef>, elsewhere: &HashSet<FileRef>) -> Vec<FileRef> {
    // Compared as identities, not paths. A deletion vector shares its Puffin
    // file with the vectors of other data files, so "is this delete still used
    // elsewhere?" is a question about the vector — `(path, offset)` — and the
    // scan carries the offset. A path comparison would keep a group's own
    // vector because a sibling in the same container is still live.
    let mut out: Vec<FileRef> = in_group.difference(elsewhere).cloned().collect();
    out.sort();
    out
}

/// Whether Bergman's read path can apply this delete file.
///
/// Parquet position and equality delete files, and — the reader decodes them —
/// deletion vectors in Puffin. Anything else reaches upstream's reader as a
/// failure to find a Parquet footer, which is a baffling error where a named
/// refusal belongs.
fn readable_delete(delete: &iceberg::scan::FileScanTaskDeleteFile) -> bool {
    use iceberg::spec::DataContentType;
    matches!(
        (delete.file_type, delete.file_format),
        (
            DataContentType::PositionDeletes | DataContentType::EqualityDeletes,
            DataFileFormat::Parquet
        ) | (DataContentType::PositionDeletes, DataFileFormat::Puffin)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs(paths: &[&str]) -> HashSet<FileRef> {
        paths.iter().map(FileRef::path).collect()
    }

    fn job(max_group_bytes: u64, max_input_files: usize) -> Settings {
        Settings {
            target: 1024,
            sort: None,
            memory_budget: u64::MAX,
            max_group_bytes,
            max_input_files,
            small: 768,
            large: 1843,
            rewrite_all: false,
        }
    }

    fn task(size: u64) -> FileScanTask {
        task_with(size, Some(10))
    }

    fn task_with(size: u64, record_count: Option<u64>) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(size)
            .with_start(0)
            .with_length(size)
            .with_record_count(record_count)
            .with_data_file_path(format!(
                "s3://b/t/data/{size}-{}.parquet",
                uuid::Uuid::new_v4()
            ))
            .with_data_file_format(iceberg::spec::DataFileFormat::Parquet)
            .with_schema(iceberg::spec::Schema::builder().build().unwrap().into())
            .with_project_field_ids(vec![])
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    #[test]
    fn a_file_already_at_target_is_not_read() {
        // The rule that decides what compaction costs. A partition earns a
        // rewrite as a whole; only the files whose size is the problem are
        // read. Without this, a partition that triggers because a third of its
        // files are small has the other two thirds read and written back for
        // nothing — on a real table, the difference between rewriting gigabytes
        // and rewriting terabytes.
        let settings = job(u64::MAX, usize::MAX);

        assert!(settings.is_eligible(&task(10)), "a small file is read");
        assert!(
            settings.is_eligible(&task(5000)),
            "an oversized file is read — nothing else ever splits it"
        );
        assert!(
            !settings.is_eligible(&task(1024)),
            "a file at target gains nothing from being rewritten"
        );
        assert!(
            !settings.is_eligible(&task(768)),
            "the small band is exclusive"
        );
        assert!(
            !settings.is_eligible(&task(1843)),
            "so is the oversized band"
        );
    }

    #[test]
    fn a_file_carrying_deletes_is_read_whatever_its_size() {
        // Its size is not the point: the rewrite is what applies the deletes
        // and lets the delete files be retired.
        let settings = job(u64::MAX, usize::MAX);
        assert!(settings.is_eligible(&with_a_delete(task(1024))));
    }

    #[test]
    fn a_lone_at_target_file_is_not_a_group() {
        // It would be read and written back byte for byte.
        let settings = job(u64::MAX, usize::MAX);
        let ctx_table = crate::policy::TableRef::new("p", ["d"], "t");
        let ctx = OperationContext {
            run_id: "r",
            table: &ctx_table,
            kind: crate::plan::OperationKind::Compact,
            matched_rule: "*",
            reason: "test",
        };
        let committer = NoCommit;
        let job = Job {
            tuning: rewrite::Tuning {
                parallelism: 1,
                read_concurrency: 4,
            },
            ident: &TableIdent::from_strs(["d", "t"]).unwrap(),
            loader: &NoLoad,
            committer: &committer,
            settings: &settings,
            observer: &crate::obs::NoopObserver,
            ctx,
        };

        let at_target = task(1024);
        let small = task(10);
        let oversized = task(5000);
        let deleted = with_a_delete(task(1024));

        assert!(!job.worth_rewriting(&[]), "an empty group is not a commit");
        assert!(!job.worth_rewriting(&[&at_target]));
        assert!(
            job.worth_rewriting(&[&oversized]),
            "one unsplittable file is worth a commit alone"
        );
        assert!(
            job.worth_rewriting(&[&deleted]),
            "one file with deletes is worth a commit alone"
        );
        assert!(
            job.worth_rewriting(&[&small, &at_target]),
            "more than one file is worth merging"
        );
    }

    fn dv(path: &str, offset: i64, target: &str) -> iceberg::scan::FileScanTaskDeleteFile {
        iceberg::scan::FileScanTaskDeleteFile::builder()
            .with_file_path(path.into())
            .with_file_size_in_bytes(4096)
            .with_file_type(iceberg::spec::DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Puffin)
            .with_partition_spec_id(0)
            .with_referenced_data_file(Some(target.into()))
            .with_content_offset(Some(offset))
            .with_content_size_in_bytes(Some(64))
            .build()
    }

    #[test]
    fn a_deletion_vector_reference_from_a_scan_keeps_its_offset() {
        // A vector is a blob inside a Puffin file that may hold others. Its
        // identity is the offset as much as the path; a reference built from a
        // scan that dropped it would name the container, not the vector.
        let reference = FileRef::of_scan_delete(&dv("s3://b/t/data/dvs.puffin", 4, "a.parquet"));
        assert_eq!(reference.offset, Some(4));
        assert!(reference.is_blob());
    }

    #[test]
    fn a_groups_own_vector_is_retired_and_its_container_sibling_is_not() {
        // Two vectors in one Puffin file, one for a data file in the group and
        // one for a file outside it. Compared by path they are one file: the
        // group's vector would be kept for ever, or — under a rule loose in the
        // other direction — its sibling would be retired and the rows it hides
        // would come back. Compared by identity, exactly the group's own goes.
        let ours = FileRef::of_scan_delete(&dv("s3://b/t/data/dvs.puffin", 4, "a.parquet"));
        let theirs = FileRef::of_scan_delete(&dv("s3://b/t/data/dvs.puffin", 68, "z.parquet"));

        let in_group: HashSet<FileRef> = [ours.clone()].into();
        let elsewhere: HashSet<FileRef> = [theirs].into();
        assert_eq!(retirable_deletes(&in_group, &elsewhere), vec![ours]);
    }

    #[test]
    fn a_delete_file_shared_with_another_group_is_not_retired() {
        // The rule that matters. This delete file is still hiding rows in a
        // file outside the group; dropping it brings them back.
        let in_group = refs(&["s3://b/t/d1.parquet", "s3://b/t/shared.parquet"]);
        let elsewhere = refs(&["s3://b/t/shared.parquet"]);

        assert_eq!(
            retirable_deletes(&in_group, &elsewhere),
            vec![FileRef::path("s3://b/t/d1.parquet")]
        );
    }

    #[test]
    fn a_delete_file_exclusive_to_the_group_is_retired() {
        // Its rows have been applied and written out, so keeping it would make
        // every future read pay for a file that hides nothing.
        let in_group = refs(&["s3://b/t/d1.parquet"]);
        assert_eq!(
            retirable_deletes(&in_group, &HashSet::new()),
            vec![FileRef::path("s3://b/t/d1.parquet")]
        );
    }

    #[test]
    fn retirement_compares_normalized_paths() {
        // The scan reports `s3://`, the manifest may say `s3a://`. Treating
        // them as different files would retire one that is still in use.
        let in_group = refs(&["s3://b/t/d1.parquet"]);
        let elsewhere = refs(&["s3a://b/t//d1.parquet"]);
        assert!(retirable_deletes(&in_group, &elsewhere).is_empty());
    }

    #[test]
    fn a_partition_is_packed_into_groups_bounded_by_bytes() {
        // A partition is not a unit of work. Reading an arbitrarily large one
        // in a single pass is how a compactor runs out of memory, and how one
        // conflict throws away hours of rewriting.
        let settings = job(250, usize::MAX);
        let ctx_table = crate::policy::TableRef::new("p", ["d"], "t");
        let ctx = OperationContext {
            run_id: "r",
            table: &ctx_table,
            kind: crate::plan::OperationKind::Compact,
            matched_rule: "*",
            reason: "test",
        };
        let committer = NoCommit;
        let job = Job {
            tuning: rewrite::Tuning {
                parallelism: 1,
                read_concurrency: 4,
            },
            ident: &TableIdent::from_strs(["d", "t"]).unwrap(),
            loader: &NoLoad,
            committer: &committer,
            settings: &settings,
            observer: &crate::obs::NoopObserver,
            ctx,
        };

        let tasks: Vec<FileScanTask> = (0..5).map(|_| task(100)).collect();
        let refs: Vec<&FileScanTask> = tasks.iter().collect();
        let packed = job.pack(&refs);

        // 100-byte files under a 250-byte ceiling: two per group, then one.
        assert_eq!(packed.len(), 3);
        assert_eq!(packed[0].len(), 2);
        assert_eq!(packed[2].len(), 1);
    }

    #[test]
    fn a_partition_is_also_packed_by_file_count() {
        // The other shape of the same problem: a hundred thousand tiny files
        // fit any byte ceiling and still overwhelm a single pass.
        let settings = job(u64::MAX, 3);
        let ctx_table = crate::policy::TableRef::new("p", ["d"], "t");
        let ctx = OperationContext {
            run_id: "r",
            table: &ctx_table,
            kind: crate::plan::OperationKind::Compact,
            matched_rule: "*",
            reason: "test",
        };
        let committer = NoCommit;
        let job = Job {
            tuning: rewrite::Tuning {
                parallelism: 1,
                read_concurrency: 4,
            },
            ident: &TableIdent::from_strs(["d", "t"]).unwrap(),
            loader: &NoLoad,
            committer: &committer,
            settings: &settings,
            observer: &crate::obs::NoopObserver,
            ctx,
        };

        let tasks: Vec<FileScanTask> = (0..7).map(|_| task(1)).collect();
        let refs: Vec<&FileScanTask> = tasks.iter().collect();
        let packed = job.pack(&refs);

        assert_eq!(
            packed.iter().map(|g| g.len()).collect::<Vec<_>>(),
            vec![3, 3, 1]
        );
    }

    fn with_a_delete(task: FileScanTask) -> FileScanTask {
        let mut deletes = task.deletes().to_vec();
        deletes.push(
            iceberg::scan::FileScanTaskDeleteFile::builder()
                .with_file_path("s3://b/t/d.parquet".into())
                .with_file_size_in_bytes(1)
                .with_file_type(iceberg::spec::DataContentType::PositionDeletes)
                .with_file_format(iceberg::spec::DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .build(),
        );
        retask(&task, deletes, task.project_field_ids().to_vec()).unwrap()
    }

    #[test]
    fn rows_in_equal_rows_out_where_no_delete_applies() {
        // Two files of ten rows each and nothing deleting any of them: floor and
        // ceiling coincide, so the contract is an equality.
        let tasks = vec![task(10), task(20)];
        let expected = expected_rows(&tasks).unwrap();
        assert_eq!(
            expected,
            ExpectedRows {
                floor: 20,
                ceiling: 20
            }
        );

        assert!(expected.violated_by(20).is_none());
        assert!(expected.violated_by(19).is_some(), "a lost row is a fault");
        assert!(
            expected.violated_by(21).is_some(),
            "an added row is a fault"
        );
    }

    #[test]
    fn where_every_input_carries_a_delete_the_count_is_only_a_ceiling() {
        // A delete file's record count is an upper bound — the same row may be
        // named twice — so an exact equality would fail honest rewrites. With no
        // input exempt, the floor is zero and only duplication is detectable.
        let tasks = vec![with_a_delete(task(10)), with_a_delete(task(20))];
        let expected = expected_rows(&tasks).unwrap();
        assert_eq!(
            expected,
            ExpectedRows {
                floor: 0,
                ceiling: 20
            }
        );

        assert!(
            expected.violated_by(0).is_none(),
            "a partition whose rows were all deleted legitimately produces nothing"
        );
        assert!(expected.violated_by(20).is_none());
        assert!(
            expected.violated_by(21).is_some(),
            "a rewrite that added rows must be refused"
        );
    }

    #[test]
    fn rows_of_inputs_no_delete_touches_may_not_go_missing() {
        // The half a ceiling-only check cannot see. One input carries a delete
        // and one does not, so ten of the twenty rows read are exempt from
        // deletion and must survive. A rewrite that dropped them would pass a
        // ceiling test and produce a table that is wrong forever.
        let tasks = vec![with_a_delete(task(10)), task(20)];
        let expected = expected_rows(&tasks).unwrap();
        assert_eq!(
            expected,
            ExpectedRows {
                floor: 10,
                ceiling: 20
            }
        );

        assert!(
            expected.violated_by(10).is_none(),
            "the delete may legitimately have removed all ten of its file's rows"
        );
        assert!(expected.violated_by(15).is_none());
        assert!(
            expected.violated_by(9).is_some(),
            "dropping a row no delete file names is a fault, however many deletes applied"
        );
        assert!(expected.violated_by(21).is_some());
    }

    #[test]
    fn a_cheap_group_outranks_an_expensive_one_of_similar_benefit() {
        // The ordering defect this replaced: ranking by file count alone put a
        // hundred 100 MB files ahead of ninety-nine 1 KB files, spending ten
        // gigabytes of a bounded cycle to buy what ninety-nine kilobytes buys.
        // A realistic target, because the ratio is what is under test.
        let settings = Settings {
            target: 512 * 1024 * 1024,
            small: 384 * 1024 * 1024,
            large: 920 * 1024 * 1024,
            ..job(1 << 40, 100_000)
        };

        let expensive = FileGroup {
            partition: HealthPartitionKey::unpartitioned(0),
            index: 0,
            tasks: (0..100).map(|_| task(100 * 1024 * 1024)).collect(),
        };
        let cheap = FileGroup {
            partition: HealthPartitionKey::unpartitioned(0),
            index: 1,
            tasks: (0..99).map(|_| task(100)).collect(),
        };

        let (be, ce) = (expensive.benefit(&settings), expensive.bytes().max(1));
        let (bc, cc) = (cheap.benefit(&settings), cheap.bytes().max(1));
        assert!(
            bc as u128 * ce as u128 > be as u128 * cc as u128,
            "the cheap group must rank first: benefit {bc}/{cc} bytes vs {be}/{ce} bytes"
        );
        assert_eq!(be, 80, "a hundred 100 MB files become twenty 512 MB ones");
        assert_eq!(bc, 98, "ninety-nine tiny files become one");
    }

    #[test]
    fn a_group_that_retires_delete_files_is_worth_more_than_its_size_suggests() {
        // Retiring a delete file removes an object every scan of the partition
        // opens, so a delete-heavy group must outrank a plain small-file group
        // of the same cost.
        let settings = job(1 << 40, 100_000);
        let plain = FileGroup {
            partition: HealthPartitionKey::unpartitioned(0),
            index: 0,
            tasks: vec![task(100), task(100)],
        };
        let with_deletes = FileGroup {
            partition: HealthPartitionKey::unpartitioned(0),
            index: 1,
            tasks: vec![with_a_delete(task(100)), task(100)],
        };
        assert!(
            with_deletes.benefit(&settings) > plain.benefit(&settings),
            "an applying delete file is benefit the size histogram cannot see"
        );
    }

    #[test]
    fn benefit_is_never_zero() {
        // A group that earned its place by a rule `benefit` does not model must
        // still sort by cost rather than dividing to nothing.
        let settings = job(1 << 40, 100_000);
        let at_target = FileGroup {
            partition: HealthPartitionKey::unpartitioned(0),
            index: 0,
            tasks: vec![task(settings.small + 1)],
        };
        assert_eq!(at_target.benefit(&settings), 1);
    }

    #[test]
    fn expected_rows_are_unknown_when_a_task_covers_part_of_a_file() {
        let tasks = vec![task_with(10, None)];
        assert_eq!(expected_rows(&tasks), None);
    }

    /// A committer that must never be called.
    #[derive(Debug)]
    struct NoCommit;

    #[async_trait::async_trait]
    impl TableCommitter for NoCommit {
        async fn commit(
            &self,
            _: &TableIdent,
            _: Vec<iceberg::TableRequirement>,
            _: Vec<iceberg::TableUpdate>,
            _: crate::obs::OperationContext<'_>,
        ) -> Result<()> {
            panic!("packing must not commit")
        }
    }

    /// A loader that must never be called.
    #[derive(Debug)]
    struct NoLoad;

    #[async_trait::async_trait]
    impl TableLoader for NoLoad {
        async fn reload(&self, _: &TableIdent) -> Result<Table> {
            panic!("packing must not reload")
        }
    }
}
