//! Reading a file group with its deletes applied, and writing it back.
//!
//! | Stage | Who | Why |
//! |---|---|---|
//! | Scan + **positional** deletes | upstream `ArrowReader` | A positional delete becomes a Parquet `RowSelection`, so deleted rows are never decoded. |
//! | **Equality** deletes | `DataFusion` hash anti-join | Upstream evaluates one predicate term *per delete row* against every batch — `data rows × delete rows`. A hash anti-join is their sum, and spills. |
//! | Sort | `DataFusion` | Spills, so no group is too large to sort. |
//! | Write | upstream `RollingFileWriter` | Real Iceberg `DataFile`s with full column metrics. |
//!
//! # The sequence-number rule is already applied
//!
//! An equality delete applies only to data files with a *lower* sequence number.
//! Upstream's scan enforces that when it builds each task's delete list
//! (`delete_file_index.rs`), so `FileScanTask::deletes` holds exactly the deletes
//! that apply and the anti-join needs no sequence column.
//!
//! Tasks are grouped by their delete set because two files in one group can have
//! *different* ones, and anti-joining a file against a delete that does not apply
//! to it would remove live rows.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::Column;
use datafusion::common::JoinType;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{Expr, SessionContext, binary_expr};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIO;
use iceberg::metadata_columns::RESERVED_FIELD_ID_FILE;
use iceberg::scan::FileScanTask;
use iceberg::spec::DataContentType;
use iceberg::table::Table;
use iceberg::writer::IcebergWriter;

use crate::error::{Error, Result};
use crate::policy::SortColumn;

/// What one group's rewrite produced.
pub(super) struct Written {
    pub files: Vec<iceberg::spec::DataFile>,
    /// Rows actually written, for the row-count contract.
    pub rows: u64,
}

/// Read a file group with its deletes applied and write replacements.
///
/// One plan for the whole group: each bucket contributes a scan with its own
/// anti-join, the buckets are unioned, and the sort — if any — runs once over
/// the union. Sorting per bucket instead would be subtly wrong in the most
/// common case there is: deletes arriving incrementally put a partition's files
/// in *different* buckets (a delete at sequence 6 applies to a file written at
/// 5 but not to one written at 7), so a per-bucket sort would leave the output
/// files sorted in runs rather than globally — clustered-looking metadata over
/// unclustered files.
pub(super) async fn rewrite_group(
    table: &Table,
    group: &[&FileScanTask],
    target: u64,
    sort: Option<&[SortColumn]>,
    memory_budget: u64,
    tuning: Tuning,
) -> Result<Written> {
    let buckets = bucket_by_equality_deletes(group);
    let ctx = session(memory_budget, tuning.parallelism)?;

    let mut combined: Option<datafusion::prelude::DataFrame> = None;
    for (index, (deletes, tasks)) in buckets.iter().enumerate() {
        let df = bucket_frame(&ctx, table, tasks, deletes, index, tuning).await?;
        combined = Some(match combined {
            None => df,
            Some(existing) => existing.union(df).map_err(datafusion_error)?,
        });
    }

    let Some(mut df) = combined else {
        // An empty group is not an error; there is simply nothing to write.
        return Ok(Written {
            files: Vec::new(),
            rows: 0,
        });
    };

    if let Some(columns) = sort {
        // A global sort across everything this group will write, so each output
        // file carries a tight min/max range for the sort columns. It spills,
        // so the group's size does not bound what can be sorted.
        //
        // Direction and null placement come from the resolved column rather
        // than being assumed ascending: where the sort came from the table's own
        // `sort-order`, writing the rows back in the opposite direction would
        // leave the table's metadata claiming a clustering its files do not
        // have.
        let exprs: Vec<_> = columns
            .iter()
            .map(|c| column(None, &c.name).sort(!c.descending, c.nulls_first))
            .collect();
        df = df.sort(exprs).map_err(datafusion_error)?;
    }

    let mut stream = df.execute_stream().await.map_err(datafusion_error)?;
    super::writer::check_columns(table, &stream.schema())?;
    let mut writer = super::writer::open(table, group, target).await?;
    let mut rows = 0u64;

    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(datafusion_error)?;
        rows += batch.num_rows() as u64;
        writer
            .write(batch)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;
    }

    let files = writer
        .close()
        .await
        .map_err(|e| Error::Storage(Box::new(e)))?;

    let files = super::manifest_entry::finish(files, table.metadata(), sort)?;
    Ok(Written { files, rows })
}

/// Group a file group's tasks by the set of equality deletes applying to them.
///
/// Keyed by the sorted delete paths, so two files with the same applicable
/// deletes are scanned together and files with different ones are kept apart.
/// In practice a partition has one such set, so this is usually one bucket.
fn bucket_by_equality_deletes<'a>(
    group: &[&'a FileScanTask],
) -> Vec<(Vec<EqualityDelete>, Vec<&'a FileScanTask>)> {
    let mut buckets: HashMap<Vec<String>, (Vec<EqualityDelete>, Vec<&FileScanTask>)> =
        HashMap::new();

    for task in group {
        let mut deletes: Vec<EqualityDelete> = task
            .deletes()
            .iter()
            .filter(|d| d.file_type == DataContentType::EqualityDeletes)
            .map(|d| EqualityDelete {
                path: d.file_path.clone(),
                size: d.file_size_in_bytes,
                format: d.file_format,
                key_metadata: d.key_metadata.clone(),
                equality_ids: d.equality_ids.clone().unwrap_or_default(),
            })
            .collect();
        deletes.sort_by(|a, b| a.path.cmp(&b.path));

        let key: Vec<String> = deletes.iter().map(|d| d.path.clone()).collect();
        buckets
            .entry(key)
            .or_insert_with(|| (deletes, Vec::new()))
            .1
            .push(*task);
    }

    let mut out: Vec<_> = buckets.into_values().collect();
    // Deterministic order, so a rewrite of an unchanged group produces the same
    // output file layout twice.
    out.sort_by(|a, b| {
        a.0.first()
            .map(|d| &d.path)
            .cmp(&b.0.first().map(|d| &d.path))
    });
    out
}

/// One equality delete file and the columns it matches on.
#[derive(Debug, Clone)]
struct EqualityDelete {
    path: String,
    size: u64,
    /// As the manifest records it, rather than assumed to be Parquet.
    format: iceberg::spec::DataFileFormat,
    key_metadata: Option<Box<[u8]>>,
    equality_ids: Vec<i32>,
}

/// The name a `DataFusion` table is registered under.
const DATA_TABLE: &str = "data";
const DELETE_TABLE: &str = "eq_deletes";

/// Refer to a column by its exact name.
///
/// **Not** `datafusion::prelude::col`, which parses its argument as SQL and
/// normalizes an unquoted identifier to lower case. Iceberg column names are
/// case-sensitive and mixed case is ordinary — `customerId`, `eventTime` — so
/// `col("customerId")` looks for `customerid` and the plan fails to resolve.
/// Building the `Column` directly skips the parser and keeps the name verbatim.
fn column(table: Option<&str>, name: &str) -> Expr {
    match table {
        Some(table) => Expr::Column(Column::new(Some(table.to_string()), name)),
        None => Expr::Column(Column::new_unqualified(name)),
    }
}

/// One bucket's contribution to the plan: its scan, with its equality deletes
/// anti-joined away.
///
/// `index` disambiguates the registered table names, because every bucket in a
/// group shares one session.
async fn bucket_frame(
    ctx: &SessionContext,
    table: &Table,
    tasks: &[&FileScanTask],
    deletes: &[EqualityDelete],
    index: usize,
    tuning: Tuning,
) -> Result<datafusion::prelude::DataFrame> {
    // Positional deletes stay on the task, where upstream turns them into a
    // Parquet row selection. Equality deletes are stripped, because we are
    // about to do them properly.
    //
    // On a v3 table the read also asks for each row's lineage, which upstream's
    // reader supplies physical-value-first and inherits only where the file
    // holds none. It flows through the anti-join and the sort like any other
    // column and is written back physically (see `super::writer`), which is the
    // only way a row keeps its identity when it moves to another file.
    let lineage = super::writer::lineage_field_ids(table.metadata());
    let data_tasks: Vec<FileScanTask> = tasks
        .iter()
        .map(|task| {
            let positional = task
                .deletes()
                .iter()
                .filter(|d| d.file_type != DataContentType::EqualityDeletes)
                .cloned()
                .collect();
            let mut projection = task.project_field_ids().to_vec();
            for id in &lineage {
                if !projection.contains(id) {
                    projection.push(*id);
                }
            }
            super::retask(task, positional, projection)
        })
        .collect::<Result<_>>()?;

    let data_table = format!("{DATA_TABLE}_{index}");
    let data = read_tasks(table, data_tasks, tuning)?;
    let data_schema = data.schema();
    ctx.register_table(&data_table, streaming_table(data)?)
        .map_err(datafusion_error)?;

    let mut df = ctx.table(&data_table).await.map_err(datafusion_error)?;

    // One anti-join per distinct set of equality columns.
    //
    // The spec allows a table's delete files to match on different columns —
    // an upstream schema change moves a Flink sink's primary key, and both
    // generations of delete file stay live until compaction retires them — and
    // a group can therefore carry more than one set. Anti-joins compose
    // exactly: a row survives when it matches *none* of them, which is what
    // chaining `LeftAnti` computes, so no legal table is turned away for a
    // shape the arithmetic handles.
    //
    // `LeftAnti` keeps only the left side's columns and their qualifier, so
    // each join after the first still addresses `data_table` by name.
    for (set, (join_columns, deletes)) in equality_delete_sets(table, deletes)?
        .into_iter()
        .enumerate()
    {
        let delete_table = format!("{DELETE_TABLE}_{index}_{set}");
        let delete_tasks = delete_scan_tasks(table, &deletes, &join_columns)?;
        // A key that read back as null would match nothing, and every row the
        // delete hides would come back.
        let (delete_tasks, misread) =
            super::source::sift(table.file_io(), delete_tasks, tuning.read_concurrency).await?;
        if let Some(why) = misread.first() {
            return Err(Error::refused(
                "compact",
                table.identifier().to_string(),
                format!("equality delete {why}"),
            ));
        }
        let delete_rows = read_tasks(table, delete_tasks, tuning)?;

        ctx.register_table(&delete_table, streaming_table(delete_rows)?)
            .map_err(datafusion_error)?;
        let right = ctx.table(&delete_table).await.map_err(datafusion_error)?;

        // The whole point. `LeftAnti` keeps every data row with no match on the
        // delete side — a hash anti-join, linear in the two inputs, and
        // `DataFusion` spills its build side rather than failing.
        //
        // Null semantics: Iceberg's equality deletes match nulls, and SQL
        // equality does not, so the join uses `IS NOT DISTINCT FROM`. Plain
        // `=` would silently keep every row whose delete key contains a null.
        //
        // That operator is also what makes this a *hash* join rather than a
        // nested loop, which is the entire reason the `DataFusion` dependency
        // exists — see `the_equality_delete_join_is_a_hash_join` below, which
        // asserts the resulting physical plan rather than trusting it.
        let on: Vec<Expr> = join_columns
            .iter()
            .map(|name| {
                binary_expr(
                    column(Some(data_table.as_str()), name),
                    Operator::IsNotDistinctFrom,
                    column(Some(delete_table.as_str()), name),
                )
            })
            .collect();

        df = df
            .join_on(right, JoinType::LeftAnti, on)
            .map_err(datafusion_error)?;
    }

    // Projected back to exactly the table's columns, in order. The anti-join
    // does not add columns, but a union needs both sides to agree on shape and
    // being explicit means a future change to the plan cannot quietly alter
    // what is written.
    let projection: Vec<Expr> = data_schema
        .fields()
        .iter()
        .map(|f| column(None, f.name()))
        .collect();
    df.select(projection).map_err(datafusion_error)
}

/// How much machine one rewrite may use.
///
/// Two numbers with different units and different reasons, bundled so a caller
/// cannot swap them: one bounds **threads**, the other bounds **outstanding
/// object-store requests**. Conflating them is how a compactor ends up either
/// CPU-starved on a fat machine or hammering a bucket from a small one.
#[derive(Debug, Clone, Copy)]
pub(super) struct Tuning {
    /// `DataFusion`'s `target_partitions` — the CPU width of the plan.
    pub parallelism: usize,
    /// How many data files the Arrow reader fetches at once.
    pub read_concurrency: usize,
}

/// A session whose memory is bounded, whose spills go to disk, and whose plan
/// is as wide as the machine allows.
///
/// Real accounting rather than an estimate from compressed file sizes:
/// `DataFusion` tracks what its operators actually reserve, and spills the sort
/// and the join build side when they reach it.
fn session(memory_budget: u64, parallelism: usize) -> Result<SessionContext> {
    use datafusion::execution::disk_manager::DiskManagerBuilder;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;

    let runtime = RuntimeEnvBuilder::new()
        // Fair rather than greedy: the sort and the join build side are both
        // spillable and both want memory, and a greedy pool lets whichever
        // asks first starve the other.
        .with_memory_pool(Arc::new(FairSpillPool::new(memory_budget as usize)))
        .with_disk_manager_builder(DiskManagerBuilder::default())
        .build_arc()
        .map_err(datafusion_error)?;

    // The plan is as wide as the deployment allows. Groups within a table
    // commit sequentially by construction (each is offered against the
    // snapshot the last one produced), so the parallelism a single hot
    // partition gets is the parallelism inside its rewrite.
    //
    // Widening is safe with respect to the two things that could break:
    //
    // - **Memory** is bounded by the session's pool, not by partition count, so
    //   more partitions spill sooner rather than resident more.
    // - **Sort order** survives, because a global `Sort` plans as
    //   `SortPreservingMergeExec` over per-partition `SortExec`s and yields a
    //   single ordered output partition. Unsorted output is coalesced in
    //   arbitrary order, which is what bin-packing already assumes.
    let config = SessionConfig::new().with_target_partitions(parallelism.max(1));

    Ok(SessionContext::new_with_config_rt(config, runtime))
}

/// The number of bytes fetched speculatively from the end of each Parquet file
/// to find its footer.
///
/// Without a hint the reader fetches the 8-byte length, then the footer: two
/// round trips per file. One over-fetch of 64 KiB covers the footer of an
/// ordinary Iceberg data file outright, so the second trip disappears. On a
/// group of ten thousand small files that is ten thousand round trips against
/// object storage, which is the whole latency budget of a small-file compaction.
///
/// Sized to be generous and still cheap: over-fetching costs bandwidth that is
/// already being paid to read the file.
pub(super) const PARQUET_FOOTER_HINT: usize = 64 * 1024;

/// Read a set of scan tasks through upstream's Arrow reader, every column
/// resolved by field id.
///
/// The extra `_file` column is what guarantees that. `iceberg` 0.11.0 compares a
/// file's columns with the requested ones by *name and position* first, and
/// relabels them in place when only names seem to differ — which, for a file
/// whose columns are in another order, files each value under its neighbour's
/// name. No Parquet column has `_file`'s run-end-encoded type, so a projection
/// that contains it never compares as a relabelling and always takes the path
/// that looks each field id up. The column is constant, costs no I/O, and
/// [`conform`] drops it.
fn read_tasks(
    table: &Table,
    tasks: Vec<FileScanTask>,
    tuning: Tuning,
) -> Result<SendableRecordBatchStream> {
    let file_io: FileIO = table.file_io().clone();
    // Borrows the caller's runtime rather than creating one — the library's
    // "bring your own runtime" contract reaches even here.
    let runtime = iceberg::Runtime::try_current()
        .map_err(|e| Error::config(format!("compaction needs a tokio runtime: {e}")))?;

    let first = tasks
        .first()
        .ok_or_else(|| Error::config("a scan needs at least one file"))?;
    let schema: ArrowSchemaRef = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(&projected_schema(first)?)
            .map_err(|e| Error::Storage(Box::new(e)))?,
    );

    let tasks: Vec<FileScanTask> = tasks
        .iter()
        .map(|task| {
            let mut projection = task.project_field_ids().to_vec();
            projection.push(RESERVED_FIELD_ID_FILE);
            super::retask(task, task.deletes().to_vec(), projection)
        })
        .collect::<Result<_>>()?;
    let task_stream = futures::stream::iter(tasks.into_iter().map(Ok)).boxed();
    let reader = ArrowReaderBuilder::new(file_io, runtime)
        // Reading a file group is latency-bound, not CPU-bound: upstream
        // defaults this to the core count, which is the wrong unit for object
        // storage and far too low for a group of small files.
        .with_data_file_concurrency_limit(tuning.read_concurrency.max(1))
        .with_metadata_size_hint(PARQUET_FOOTER_HINT)
        .build();
    let batches = reader
        .read(task_stream)
        .map_err(|e| Error::Storage(Box::new(e)))?
        .stream()
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)));

    let declared = schema.clone();
    let batches = batches.and_then(move |batch| {
        let declared = declared.clone();
        async move { conform(batch, &declared) }
    });

    Ok(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        Box::pin(batches),
    )))
}

/// Bring a batch to exactly the declared schema, dropping the `_file` column
/// [`read_tasks`] added after it.
///
/// Upstream's reader is free to encode a column more compactly than its
/// declared type — an inherited `_last_updated_sequence_number` is one value
/// for a whole file and arrives run-end encoded. `DataFusion` trusts the
/// declared schema rather than checking it, so a batch that disagreed would
/// reach the writer and fail there. Decoded here instead, and every column is
/// checked rather than only the one known to differ, so a future encoding
/// change upstream is absorbed rather than discovered.
fn conform(
    batch: datafusion::arrow::array::RecordBatch,
    declared: &ArrowSchemaRef,
) -> datafusion::error::Result<datafusion::arrow::array::RecordBatch> {
    // A batch with a different number of columns is a different projection,
    // not a different encoding; pairing its columns with the declared fields
    // by position would write one column's values under another's name.
    if batch.num_columns() != declared.fields().len() + 1 {
        return Err(datafusion::error::DataFusionError::Internal(format!(
            "the reader produced {} columns where the scan declared {}",
            batch.num_columns(),
            declared.fields().len() + 1
        )));
    }
    let columns = declared
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            if column.data_type() == field.data_type() {
                Ok(column.clone())
            } else {
                datafusion::arrow::compute::cast(column, field.data_type())
            }
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(datafusion::arrow::array::RecordBatch::try_new(
        declared.clone(),
        columns,
    )?)
}

/// The schema a task's batches arrive in: its projected fields, in projection
/// order, with each reserved field id resolved to its metadata column.
///
/// Declared from the projection rather than from the task's table schema,
/// because the two differ exactly where it matters: a v3 rewrite projects
/// `_row_id` and `_last_updated_sequence_number`, which are in no table schema,
/// and a stream declared without them would have the plan drop the very
/// columns that carry each row's identity.
fn projected_schema(task: &FileScanTask) -> Result<iceberg::spec::Schema> {
    let fields = task
        .project_field_ids()
        .iter()
        .map(|id| match task.schema().field_by_id(*id) {
            Some(field) => Ok(field.clone()),
            None => iceberg::metadata_columns::get_metadata_field(*id).cloned(),
        })
        .collect::<iceberg::Result<Vec<_>>>()
        .map_err(|e| Error::Storage(Box::new(e)))?;
    iceberg::spec::Schema::builder()
        .with_schema_id(task.schema().schema_id())
        .with_fields(fields)
        .build()
        .map_err(|e| Error::Storage(Box::new(e)))
}

/// Wrap a record-batch stream as a `DataFusion` table.
///
/// Streaming rather than buffered on both sides: the data side is arbitrarily
/// large by definition, and the delete side is what the join spills.
fn streaming_table(stream: SendableRecordBatchStream) -> Result<Arc<dyn TableProvider>> {
    let schema = stream.schema();
    let partition: Arc<dyn PartitionStream> = Arc::new(OneShotStream {
        schema: schema.clone(),
        stream: std::sync::Mutex::new(Some(stream)),
    });

    Ok(Arc::new(
        StreamingTable::try_new(schema, vec![partition]).map_err(datafusion_error)?,
    ))
}

/// A `PartitionStream` that yields its stream exactly once.
///
/// `DataFusion`'s interface allows a partition to be executed more than once;
/// this one cannot be, because it wraps a live reader that has already been
/// consumed.
///
/// A second execution therefore **fails loudly**. The tempting alternative —
/// returning an empty stream — is the worst possible behaviour here: on the
/// delete side of the anti-join, "no delete rows" means "delete nothing", so a
/// re-executed plan would resurrect every deleted row and report success. The
/// plans built above execute each side once; if that ever stops being true,
/// this turns it into a failed rewrite rather than a corrupted table.
struct OneShotStream {
    schema: ArrowSchemaRef,
    stream: std::sync::Mutex<Option<SendableRecordBatchStream>>,
}

impl std::fmt::Debug for OneShotStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OneShotStream")
    }
}

impl PartitionStream for OneShotStream {
    fn schema(&self) -> &ArrowSchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        match self.stream.lock().expect("scan stream").take() {
            Some(stream) => stream,
            None => Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::once(async {
                    Err(datafusion::error::DataFusionError::Execution(
                        "a compaction scan was executed twice; its reader is already \
                         consumed and replaying it would silently drop rows"
                            .to_string(),
                    ))
                }),
            )),
        }
    }
}

/// Group equality delete files by the columns they match on.
///
/// A delete file names the *field ids* it matches on, and different files may
/// name different ones — legally, and for an ordinary reason: an upstream
/// schema change moves a sink's primary key, and both generations of delete
/// file stay live until a compaction retires them. Files matching on one set
/// can share a join; files matching on another need their own.
///
/// Returned in a deterministic order (by column names), so a rewrite of an
/// unchanged group builds the same plan twice.
///
/// A delete file whose field ids the *current* schema does not carry is a hard
/// error rather than a skip. It is unusual — a dropped column with delete files
/// still live — and the two ways of guessing are both wrong: applying it needs
/// a column that is gone, and ignoring it silently un-deletes every row it
/// hides.
#[allow(clippy::type_complexity)]
fn equality_delete_sets(
    table: &Table,
    deletes: &[EqualityDelete],
) -> Result<Vec<(Vec<String>, Vec<EqualityDelete>)>> {
    let schema = table.metadata().current_schema();
    let mut sets: HashMap<Vec<String>, Vec<EqualityDelete>> = HashMap::new();

    for delete in deletes {
        if delete.equality_ids.is_empty() {
            return Err(Error::metadata(
                table.identifier().to_string(),
                format!(
                    "equality delete {:?} names no equality field ids; it cannot be applied",
                    delete.path
                ),
            ));
        }

        let names: Vec<String> = delete
            .equality_ids
            .iter()
            .map(|id| {
                schema
                    .field_by_id(*id)
                    .map(|f| f.name.clone())
                    .ok_or_else(|| {
                        Error::metadata(
                            table.identifier().to_string(),
                            format!(
                                "equality delete {:?} matches on field id {id}, which the \
                                 current schema does not have",
                                delete.path
                            ),
                        )
                    })
            })
            .collect::<Result<_>>()?;

        sets.entry(names).or_default().push(delete.clone());
    }

    let mut out: Vec<(Vec<String>, Vec<EqualityDelete>)> = sets.into_iter().collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// Turn equality delete files into scan tasks that read only their key columns.
///
/// Each task carries the delete file's format as the manifest records it. The
/// caller refuses a group whose equality deletes are anything but Parquet (see
/// `crate::ops::compact::rewrite_once`), because upstream's reader opens a
/// Parquet stream whatever the field says.
fn delete_scan_tasks(
    table: &Table,
    deletes: &[EqualityDelete],
    columns: &[String],
) -> Result<Vec<FileScanTask>> {
    let schema = table.metadata().current_schema();

    // Only the equality columns are read. A delete file may carry the whole
    // row, and the join needs none of it.
    let field_ids: Vec<i32> = columns
        .iter()
        .map(|name| {
            schema.field_by_name(name).map(|f| f.id).ok_or_else(|| {
                Error::metadata(
                    table.identifier().to_string(),
                    format!("no column {name:?}"),
                )
            })
        })
        .collect::<Result<_>>()?;

    // Built rather than projected: upstream's `Schema` has no projection
    // helper, and the delete files only ever need their key columns.
    let fields: Vec<iceberg::spec::NestedFieldRef> = field_ids
        .iter()
        .map(|id| {
            schema.field_by_id(*id).cloned().ok_or_else(|| {
                Error::metadata(
                    table.identifier().to_string(),
                    format!("no field with id {id}"),
                )
            })
        })
        .collect::<Result<_>>()?;

    let projected = Arc::new(
        iceberg::spec::Schema::builder()
            .with_schema_id(schema.schema_id())
            .with_fields(fields)
            .build()
            .map_err(|e| Error::Storage(Box::new(e)))?,
    );

    deletes
        .iter()
        .map(|delete| {
            FileScanTask::builder()
                .with_file_size_in_bytes(delete.size)
                .with_start(0)
                .with_length(delete.size)
                .with_data_file_path(delete.path.clone())
                .with_data_file_format(delete.format)
                .with_schema(projected.clone())
                .with_project_field_ids(field_ids.clone())
                // A delete file has no deletes of its own, and no partition:
                // it is read for its key columns only.
                .with_case_sensitive(true)
                .with_key_metadata(delete.key_metadata.clone())
                .build()
                .map_err(|e| Error::Storage(Box::new(e)))
        })
        .collect()
}

fn datafusion_error(e: impl std::fmt::Display) -> Error {
    Error::Storage(Box::new(iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        e.to_string(),
    )))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::RecordBatch;

    use super::*;

    fn task(path: &str, deletes: Vec<(&str, DataContentType)>) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(100)
            .with_start(0)
            .with_length(100)
            .with_record_count(Some(10))
            .with_data_file_path(path.to_string())
            .with_data_file_format(iceberg::spec::DataFileFormat::Parquet)
            .with_schema(iceberg::spec::Schema::builder().build().unwrap().into())
            .with_project_field_ids(vec![])
            .with_deletes(
                deletes
                    .into_iter()
                    .map(|(p, t)| {
                        iceberg::scan::FileScanTaskDeleteFile::builder()
                            .with_file_path(p.to_string())
                            .with_file_size_in_bytes(1)
                            .with_file_type(t)
                            .with_file_format(iceberg::spec::DataFileFormat::Parquet)
                            .with_partition_spec_id(0)
                            .with_equality_ids(Some(vec![1]))
                            .build()
                    })
                    .collect(),
            )
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    #[test]
    fn files_sharing_a_delete_set_are_scanned_together() {
        let a = task(
            "a.parquet",
            vec![("d1.parquet", DataContentType::EqualityDeletes)],
        );
        let b = task(
            "b.parquet",
            vec![("d1.parquet", DataContentType::EqualityDeletes)],
        );
        let group = [&a, &b];

        let buckets = bucket_by_equality_deletes(&group);
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].1.len(), 2);
    }

    #[test]
    fn files_with_different_delete_sets_are_kept_apart() {
        // The rule the module docs exist for. Upstream has already decided
        // which deletes apply to which file by sequence number, so anti-joining
        // `a` against `d2` — which does not apply to it — would remove rows
        // that are still live. Nothing would fail; the table would just lose
        // data.
        let a = task(
            "a.parquet",
            vec![("d1.parquet", DataContentType::EqualityDeletes)],
        );
        let b = task(
            "b.parquet",
            vec![("d2.parquet", DataContentType::EqualityDeletes)],
        );
        let group = [&a, &b];

        let buckets = bucket_by_equality_deletes(&group);
        assert_eq!(buckets.len(), 2);
        assert!(buckets.iter().all(|(_, tasks)| tasks.len() == 1));
    }

    #[test]
    fn positional_deletes_do_not_split_a_group_and_stay_on_the_task() {
        // A positional delete becomes a Parquet row selection inside the
        // reader, which never decodes the deleted rows. Pulling it into the
        // join would be slower and would gain nothing.
        let a = task(
            "a.parquet",
            vec![("p1.parquet", DataContentType::PositionDeletes)],
        );
        let b = task(
            "b.parquet",
            vec![("p2.parquet", DataContentType::PositionDeletes)],
        );
        let group = [&a, &b];

        let buckets = bucket_by_equality_deletes(&group);
        assert_eq!(
            buckets.len(),
            1,
            "positional deletes must not fragment a group"
        );
        assert!(buckets[0].0.is_empty(), "no equality deletes to join");
    }

    #[test]
    fn a_group_with_no_deletes_is_one_bucket_with_no_join() {
        let a = task("a.parquet", vec![]);
        let b = task("b.parquet", vec![]);
        let group = [&a, &b];

        let buckets = bucket_by_equality_deletes(&group);
        assert_eq!(buckets.len(), 1);
        assert!(buckets[0].0.is_empty());
    }

    #[test]
    fn delete_sets_are_compared_regardless_of_order() {
        let a = task(
            "a.parquet",
            vec![
                ("d1.parquet", DataContentType::EqualityDeletes),
                ("d2.parquet", DataContentType::EqualityDeletes),
            ],
        );
        let b = task(
            "b.parquet",
            vec![
                ("d2.parquet", DataContentType::EqualityDeletes),
                ("d1.parquet", DataContentType::EqualityDeletes),
            ],
        );
        let group = [&a, &b];

        assert_eq!(bucket_by_equality_deletes(&group).len(), 1);
    }

    /// The anti-join, exercised on its own against in-memory tables.
    ///
    /// The Iceberg-specific hazard here is null semantics: an equality delete
    /// naming `NULL` deletes rows whose value *is* null, while SQL `=` never
    /// matches null against null. A join written with `=` would therefore keep
    /// every row whose key is null — silently, and forever.
    async fn anti_join(data: Vec<Option<i32>>, deletes: Vec<Option<i32>>) -> Vec<Option<i32>> {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let table = |rows: Vec<Option<i32>>| {
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(rows))])
                    .unwrap();
            Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap())
        };

        let ctx = SessionContext::new();
        ctx.register_table(DATA_TABLE, table(data)).unwrap();
        ctx.register_table(DELETE_TABLE, table(deletes)).unwrap();

        let left = ctx.table(DATA_TABLE).await.unwrap();
        let right = ctx.table(DELETE_TABLE).await.unwrap();

        let on = vec![binary_expr(
            column(Some(DATA_TABLE), "id"),
            Operator::IsNotDistinctFrom,
            column(Some(DELETE_TABLE), "id"),
        )];

        let batches = left
            .join_on(right, JoinType::LeftAnti, on)
            .unwrap()
            .sort(vec![column(None, "id").sort(true, true)])
            .unwrap()
            .collect()
            .await
            .unwrap();

        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Build the physical plan for an anti-join on `columns`, and describe it.
    ///
    /// The shape of this plan is the reason `DataFusion` is a dependency at all,
    /// so it is asserted rather than assumed — see the test below.
    async fn anti_join_plan(columns: &[&str], parallelism: usize) -> String {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use datafusion::physical_plan::displayable;

        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|name| Field::new(*name, DataType::Int32, true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            schema.clone(),
            columns
                .iter()
                .map(|_| Arc::new(Int32Array::from(vec![1, 2])) as _)
                .collect(),
        )
        .unwrap();
        let table =
            || Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch.clone()]]).unwrap());

        // Bergman's **own** session, not a default one. The property under test
        // is a property of the plan this crate builds, and a default context
        // shares neither its memory pool nor its `target_partitions` — so a
        // change to `session` could turn the join into a nested loop with this
        // test still passing.
        let ctx = session(64 * 1024 * 1024, parallelism).unwrap();
        ctx.register_table("data_0", table()).unwrap();
        ctx.register_table("eq_deletes_0", table()).unwrap();

        let on: Vec<Expr> = columns
            .iter()
            .map(|name| {
                binary_expr(
                    column(Some("data_0"), name),
                    Operator::IsNotDistinctFrom,
                    column(Some("eq_deletes_0"), name),
                )
            })
            .collect();

        let plan = ctx
            .table("data_0")
            .await
            .unwrap()
            .join_on(
                ctx.table("eq_deletes_0").await.unwrap(),
                JoinType::LeftAnti,
                on,
            )
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();

        displayable(plan.as_ref()).indent(false).to_string()
    }

    #[tokio::test]
    async fn the_equality_delete_join_is_a_hash_join() {
        // `DataFusion` is a dependency for one reason: a hash anti-join costs
        // `data rows + delete rows`, where upstream's predicate tree costs their
        // product.
        //
        // `join_on` puts every expression in the join *filter*, and the optimizer
        // rule `ExtractEquijoinPredicate` turns `IS NOT DISTINCT FROM` back into
        // keys — but only when there is no other equijoin predicate. A plan that
        // grew an ordinary `=`, or a release that tightened that guard, would fall
        // back to `NestedLoopJoinExec` with no error. So the physical plan is
        // asserted, on one column and on several, at both widths: widening the
        // plan is what puts `RepartitionExec` between the scan and the join.
        for parallelism in [1usize, 4] {
            for columns in [&["id"][..], &["id", "region"][..]] {
                let plan = anti_join_plan(columns, parallelism).await;
                assert!(
                    plan.contains("HashJoinExec"),
                    "the anti-join must be a hash join, got:\n{plan}"
                );
                assert!(
                    !plan.contains("NestedLoopJoinExec"),
                    "a nested-loop join is quadratic in the delete count:\n{plan}"
                );
                // And it must still be null-safe. Nulls-equal is what makes an
                // Iceberg equality delete naming NULL remove rows whose value is
                // null; a hash join that lost it would be fast and wrong, and the
                // rows it failed to delete would stay visible forever.
                assert!(
                    plan.contains("NullsEqual: true"),
                    "the join must keep Iceberg's null-matching semantics:\n{plan}"
                );
                // Every column must become a join key. One left behind in the
                // filter is one the hash table does not probe on, which is a
                // slower plan reached silently.
                for name in columns {
                    assert!(
                        plan.contains(&format!("{name}@")),
                        "{name} is not a join key:\n{plan}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn the_anti_join_removes_exactly_the_deleted_keys() {
        let surviving = anti_join(
            vec![Some(1), Some(2), Some(3), Some(4)],
            vec![Some(2), Some(4)],
        )
        .await;
        assert_eq!(surviving, vec![Some(1), Some(3)]);
    }

    #[tokio::test]
    async fn a_null_delete_key_deletes_null_rows() {
        // Iceberg's equality deletes match nulls. Plain SQL `=` does not, so a
        // join written with `=` would keep this row — and keep it forever,
        // with nothing failing.
        let surviving = anti_join(vec![Some(1), None, Some(3)], vec![None]).await;
        assert_eq!(surviving, vec![Some(1), Some(3)]);
    }

    #[tokio::test]
    async fn a_null_row_survives_when_no_delete_names_null() {
        // The other direction of the same rule: null-safe equality must not
        // make nulls match *everything*.
        let surviving = anti_join(vec![Some(1), None, Some(3)], vec![Some(1)]).await;
        assert_eq!(surviving, vec![None, Some(3)]);
    }

    #[tokio::test]
    async fn chained_anti_joins_remove_the_union_of_what_each_names() {
        // Why more than one equality-column set is a loop rather than a
        // refusal. An upstream schema change moves a sink's primary key, and
        // both generations of delete file stay live until compaction retires
        // them — so one group legitimately carries deletes matching on
        // different columns. Anti-joins compose: a row survives when it matches
        // *none* of them, which is exactly what chaining computes.
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("region", DataType::Int32, true),
        ]));
        let rows = |ids: Vec<i32>, regions: Vec<i32>| {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(regions)),
                ],
            )
            .unwrap();
            Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap())
        };

        let ctx = SessionContext::new();
        // Four rows; one delete set names id=2, the other names region=30.
        ctx.register_table("data_0", rows(vec![1, 2, 3, 4], vec![10, 20, 30, 40]))
            .unwrap();
        ctx.register_table("eq_deletes_0_0", rows(vec![2], vec![0]))
            .unwrap();
        ctx.register_table("eq_deletes_0_1", rows(vec![0], vec![30]))
            .unwrap();

        let anti = |df: datafusion::prelude::DataFrame, right: &str, on_column: &str| {
            let ctx = &ctx;
            let right = right.to_string();
            let on_column = on_column.to_string();
            async move {
                let other = ctx.table(&right).await.unwrap();
                df.join_on(
                    other,
                    JoinType::LeftAnti,
                    vec![binary_expr(
                        column(Some("data_0"), &on_column),
                        Operator::IsNotDistinctFrom,
                        column(Some(right.as_str()), &on_column),
                    )],
                )
                .unwrap()
            }
        };

        let df = ctx.table("data_0").await.unwrap();
        let df = anti(df, "eq_deletes_0_0", "id").await;
        let df = anti(df, "eq_deletes_0_1", "region").await;

        let surviving: Vec<i32> = df
            .sort(vec![column(None, "id").sort(true, true)])
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();

        assert_eq!(surviving, vec![1, 4], "both delete sets must apply");
    }

    #[tokio::test]
    async fn deleting_nothing_keeps_everything() {
        let surviving = anti_join(vec![Some(1), Some(2)], vec![]).await;
        assert_eq!(surviving, vec![Some(1), Some(2)]);
    }

    #[tokio::test]
    async fn a_delete_key_matching_no_row_removes_nothing() {
        let surviving = anti_join(vec![Some(1), Some(2)], vec![Some(9)]).await;
        assert_eq!(surviving, vec![Some(1), Some(2)]);
    }

    #[tokio::test]
    async fn a_mixed_case_column_resolves() {
        // `datafusion::prelude::col` parses its argument as SQL and normalizes
        // an unquoted identifier to lower case. Iceberg names are
        // case-sensitive and `customerId` is ordinary, so using `col` here
        // makes the plan fail to resolve on any such table — and the tables
        // that hit it are a large fraction of real ones.
        use datafusion::arrow::array::{Int32Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "customerId",
            DataType::Int32,
            true,
        )]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();

        let ctx = SessionContext::new();
        ctx.register_table(
            "data_0",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
        )
        .unwrap();

        let rows: usize = ctx
            .table("data_0")
            .await
            .unwrap()
            .select(vec![column(None, "customerId")])
            .expect("a mixed-case column must resolve")
            .sort(vec![column(None, "customerId").sort(true, true)])
            .expect("and must be sortable")
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();

        assert_eq!(rows, 2);
    }

    #[tokio::test]
    async fn a_qualified_mixed_case_column_resolves() {
        // The join side of the same hazard: the anti-join qualifies both
        // columns with their table name.
        let expr = column(Some("data_0"), "customerId");
        match expr {
            Expr::Column(c) => {
                assert_eq!(c.name, "customerId", "the name must survive verbatim");
                assert_eq!(
                    c.relation.map(|r| r.to_string()),
                    Some("data_0".to_string())
                );
            }
            other => panic!("expected a column, got {other:?}"),
        }
    }
}
