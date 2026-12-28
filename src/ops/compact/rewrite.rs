//! Reading a file group with its deletes applied, and writing it back.
//!
//! | Stage | Who | Why |
//! |---|---|---|
//! | Scan + **positional** deletes | upstream `ArrowReader` | A positional delete becomes a Parquet `RowSelection`, so deleted rows are never decoded. |
//! | **Equality** deletes | `DataFusion` hash anti-join | Upstream evaluates one predicate term *per delete row* against every batch — `data rows × delete rows`. A hash anti-join is their sum. |
//! | Sort | `DataFusion` | Spills, so no group is too large to sort. |
//! | Write | upstream `RollingFileWriter` | Real Iceberg `DataFile`s with full column metrics. |
//!
//! # The sequence-number rule is part of the join
//!
//! An equality delete applies only to data files with a *lower* sequence number,
//! so two files of one group can have different deletes, and matching a file
//! against one that does not apply to it would remove live rows. Each data row
//! therefore carries its file's sequence number and each delete the highest one
//! it applies to, and a match needs the first not to exceed the second.
//!
//! With that, one scan of the data and one read of each delete file serve the
//! whole group, however the deletes arrived: a stream that commits one a minute
//! leaves every data file with a set of its own.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, Int64Array};
use datafusion::arrow::datatypes::{
    DataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use datafusion::catalog::TableProvider;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::{Column, JoinType, NullEquality};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{DataFrame, Expr, SessionContext};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIO;
use iceberg::metadata_columns::RESERVED_FIELD_ID_FILE;
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{DataContentType, NestedFieldRef};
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
/// One plan for the whole group, so that the sort — if any — runs once over all
/// of it and each output file covers a range of its own.
pub(super) async fn rewrite_group(
    table: &Table,
    group: &[&FileScanTask],
    target: u64,
    sort: Option<&[SortColumn]>,
    memory_budget: u64,
    tuning: Tuning,
) -> Result<Written> {
    if group.is_empty() {
        return Ok(Written {
            files: Vec::new(),
            rows: 0,
        });
    }
    let ctx = session(memory_budget, tuning.parallelism)?;
    let mut df = live_rows(&ctx, table, group, tuning).await?;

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
            .map(|c| column(&c.name).sort(!c.descending, c.nulls_first))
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

/// The sequence number of the file a data row comes from.
const SEQUENCE: &str = "bergman:sequence";
/// The highest sequence number of a data file that an equality delete applies to.
const REACH: &str = "bergman:reach";

/// Refer to a column by its exact name.
///
/// **Not** `datafusion::prelude::col`, which parses its argument as SQL and
/// normalizes an unquoted identifier to lower case. Iceberg column names are
/// case-sensitive and mixed case is ordinary — `customerId`, `eventTime` — so
/// `col("customerId")` looks for `customerid` and the plan fails to resolve.
fn column(name: &str) -> Expr {
    Expr::Column(Column::new_unqualified(name))
}

/// The group's rows that no delete names, in the table's columns.
async fn live_rows(
    ctx: &SessionContext,
    table: &Table,
    group: &[&FileScanTask],
    tuning: Tuning,
) -> Result<DataFrame> {
    let deletes = equality_deletes(group)
        .map_err(|why| Error::refused("compact", table.identifier().to_string(), why))?;

    // Positional deletes stay on the task, where upstream turns them into a
    // Parquet row selection. Equality deletes are stripped, because the join
    // applies them.
    //
    // On a v3 table the read also asks for each row's lineage, which upstream's
    // reader supplies physical-value-first and inherits only where the file
    // holds none. It flows through the join and the sort like any other
    // column and is written back physically (see `super::writer`), which is the
    // only way a row keeps its identity when it moves to another file.
    let lineage = super::writer::lineage_field_ids(table.metadata());
    let tasks: Vec<FileScanTask> = group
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

    if deletes.is_empty() {
        let data = read_tasks(table, tasks, None, tuning)?;
        return ctx
            .read_table(streaming_table(data)?)
            .map_err(datafusion_error);
    }

    let sequences = group
        .iter()
        .map(|task| (task.data_file_path().to_string(), sequence(task)))
        .collect();
    let data = read_tasks(table, tasks, Some((SEQUENCE, sequences)), tuning)?;
    let columns: Vec<String> = data
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| name != SEQUENCE)
        .collect();
    let mut rows = ctx
        .read_table(streaming_table(data)?)
        .map_err(datafusion_error)?;

    // One join per distinct set of key columns. A table's delete files may match
    // on different ones: an upstream schema change moves a sink's primary key,
    // and both generations stay live until a compaction retires them. A row
    // survives when it matches none of them, which is what chaining computes.
    for (keys, deletes) in by_key(table, deletes)? {
        let reaches = deletes
            .iter()
            .map(|(delete, reach)| (delete.file_path.clone(), *reach))
            .collect();
        let tasks = delete_scan_tasks(table, &deletes, &keys)?;
        // A key that read back as null would match nothing, and every row the
        // delete hides would come back.
        let (tasks, misread) =
            super::source::sift(table.file_io(), tasks, tuning.read_concurrency).await?;
        if let Some(why) = misread.first() {
            return Err(Error::refused(
                "compact",
                table.identifier().to_string(),
                format!("equality delete {why}"),
            ));
        }
        let deletes = read_tasks(table, tasks, Some((REACH, reaches)), tuning)?;
        let deletes = ctx
            .read_table(streaming_table(deletes)?)
            .map_err(datafusion_error)?;
        let names: Vec<&str> = keys.iter().map(|key| key.name.as_str()).collect();
        rows = without_deleted(rows, deletes, &names)?;
    }

    rows.select(columns.iter().map(|name| column(name)))
        .map_err(datafusion_error)
}

/// The rows of `data` that no row of `deletes` names.
///
/// A row is deleted when its `keys` equal those of a delete, **null matching
/// null** as Iceberg defines it, and its [`SEQUENCE`] is within the delete's
/// [`REACH`].
///
/// The deletes are the build side, which is the one held in memory: `DataFusion`
/// 54.1 builds from the left input and cannot spill it. A group holds as much
/// data as `max_group_bytes` allows, and a stream of upserts names the same keys
/// again and again, so the deletes are reduced to one row per key first.
fn without_deleted(data: DataFrame, deletes: DataFrame, keys: &[&str]) -> Result<DataFrame> {
    // Renamed, so that no column of the join has two possible origins.
    let renamed: Vec<String> = (0..keys.len())
        .map(|n| format!("bergman:key:{n}"))
        .collect();
    let deletes = deletes
        .aggregate(
            keys.iter().map(|key| column(key)).collect(),
            vec![max(column(REACH)).alias("bergman:max")],
        )
        .and_then(|deletes| {
            let keys = keys.iter().zip(&renamed);
            deletes.select(
                keys.map(|(key, name)| column(key).alias(name))
                    .chain([column("bergman:max").alias(REACH)]),
            )
        })
        .map_err(datafusion_error)?;

    let (state, data) = data.into_parts();
    let on = (
        renamed.iter().map(Column::new_unqualified).collect(),
        keys.iter()
            .map(|key| Column::new_unqualified(*key))
            .collect::<Vec<_>>(),
    );
    let plan = LogicalPlanBuilder::from(deletes.into_unoptimized_plan())
        .join_detailed(
            data,
            JoinType::RightAnti,
            on,
            Some(column(SEQUENCE).lt_eq(column(REACH))),
            NullEquality::NullEqualsNull,
        )
        .and_then(LogicalPlanBuilder::build)
        .map_err(datafusion_error)?;
    Ok(DataFrame::new(state, plan))
}

/// A data file's sequence number, for comparing it with a delete's reach.
///
/// The scan applies every delete to a file that has none, and so does this.
fn sequence(task: &FileScanTask) -> i64 {
    task.data_sequence_number().unwrap_or(i64::MIN)
}

/// The equality deletes of a group, once each, with the reach of each one.
///
/// The scan says which deletes apply to a file and not their sequence numbers.
/// It decided by comparing those, so a delete that applies to one file of a
/// partition applies to every older one, and the newest file it applies to says
/// as much as its own number would. That is checked rather than believed: where
/// the scan disagrees, a row would be lost or come back.
fn equality_deletes(
    group: &[&FileScanTask],
) -> std::result::Result<Vec<(FileScanTaskDeleteFile, i64)>, String> {
    let equality = |task: &FileScanTask| {
        task.deletes()
            .iter()
            .filter(|d| d.file_type == DataContentType::EqualityDeletes)
            .cloned()
            .collect::<Vec<_>>()
    };

    // By path, so that a group which has not changed is planned the same twice.
    let mut deletes: BTreeMap<String, (FileScanTaskDeleteFile, i64)> = BTreeMap::new();
    for task in group {
        for delete in equality(task) {
            deletes
                .entry(delete.file_path.clone())
                .and_modify(|(_, reach)| *reach = (*reach).max(sequence(task)))
                .or_insert((delete, sequence(task)));
        }
    }
    for task in group {
        let applied = equality(task).len();
        let within = deletes
            .values()
            .filter(|(_, reach)| sequence(task) <= *reach)
            .count();
        if applied != within {
            return Err(format!(
                "{applied} equality deletes apply to {}, and by their sequence numbers {within} \
                 should",
                task.data_file_path()
            ));
        }
    }
    Ok(deletes.into_values().collect())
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
/// `DataFusion` tracks what its operators actually reserve. The sort and the
/// reduction of the deletes spill when they reach it. The deletes a join holds
/// cannot, and a group whose deletes do not fit fails with an error that says so.
fn session(memory_budget: u64, parallelism: usize) -> Result<SessionContext> {
    use datafusion::execution::disk_manager::DiskManagerBuilder;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;

    let runtime = RuntimeEnvBuilder::new()
        // Fair rather than greedy: a greedy pool lets whichever operator asks
        // first starve the others.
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
/// that looks each field id up. The column is constant and costs no I/O.
///
/// `per_file` replaces it by a number of the caller's, under the caller's name,
/// looked up by the file's path. Without one it is dropped.
fn read_tasks(
    table: &Table,
    tasks: Vec<FileScanTask>,
    per_file: Option<(&str, HashMap<String, i64>)>,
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
    let mut schema = iceberg::arrow::schema_to_arrow_schema(&projected_schema(first)?)
        .map_err(|e| Error::Storage(Box::new(e)))?;
    let numbers = per_file.map(|(name, numbers)| {
        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new(name, DataType::Int64, false)));
        schema = ArrowSchema::new(fields);
        Arc::new(numbers)
    });
    let schema: ArrowSchemaRef = Arc::new(schema);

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
        let (declared, numbers) = (declared.clone(), numbers.clone());
        async move { conform(batch, &declared, numbers.as_deref()) }
    });

    Ok(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        Box::pin(batches),
    )))
}

/// Bring a batch to exactly the declared schema, with the `_file` column that
/// [`read_tasks`] added after it dropped, or replaced by the file's number.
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
    numbers: Option<&HashMap<String, i64>>,
) -> datafusion::error::Result<datafusion::arrow::array::RecordBatch> {
    let internal = |why: String| Err(datafusion::error::DataFusionError::Internal(why));

    // A batch with a different number of columns is a different projection,
    // not a different encoding; pairing its columns with the declared fields
    // by position would write one column's values under another's name.
    let read = declared.fields().len() - usize::from(numbers.is_some());
    if batch.num_columns() != read + 1 {
        return internal(format!(
            "the reader produced {} columns where the scan declared {}",
            batch.num_columns(),
            read + 1
        ));
    }
    let mut columns = declared
        .fields()
        .iter()
        .zip(&batch.columns()[..read])
        .map(|(field, column)| {
            if column.data_type() == field.data_type() {
                Ok(column.clone())
            } else {
                datafusion::arrow::compute::cast(column, field.data_type())
            }
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    if let Some(numbers) = numbers {
        let rows = batch.num_rows();
        let number = if rows == 0 {
            0
        } else {
            // The reader's batches hold rows of one file each.
            let path_at = |row: usize| {
                let cell = batch.column(read).slice(row, 1);
                let cell = datafusion::arrow::compute::cast(&cell, &DataType::Utf8)?;
                Ok::<_, datafusion::error::DataFusionError>(
                    cell.as_string::<i32>().value(0).to_string(),
                )
            };
            let path = path_at(0)?;
            if path_at(rows - 1)? != path {
                return internal(format!("a batch of {path} holds rows of another file"));
            }
            match numbers.get(&path) {
                Some(number) => *number,
                None => return internal(format!("{path} was read and never asked for")),
            }
        };
        columns.push(Arc::new(Int64Array::from(vec![number; rows])));
    }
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
/// Streaming rather than buffered: a group is larger than memory by design.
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

/// Equality deletes by the columns they match on, in a deterministic order.
type Keyed = BTreeMap<Vec<i32>, (Vec<NestedFieldRef>, Vec<(FileScanTaskDeleteFile, i64)>)>;

/// Group equality deletes by the columns they match on.
///
/// A delete file names *field ids*, and is refused unless each is a top-level
/// column of the current schema. The two other cases have no safe guess. A
/// column that was dropped cannot be matched on, and ignoring the delete brings
/// back every row it hides. A field inside a struct shares its name with columns
/// it has nothing to do with, and matching one of those deletes live rows.
#[allow(clippy::type_complexity)]
fn by_key(
    table: &Table,
    deletes: Vec<(FileScanTaskDeleteFile, i64)>,
) -> Result<Vec<(Vec<NestedFieldRef>, Vec<(FileScanTaskDeleteFile, i64)>)>> {
    let schema = table.metadata().current_schema();
    let mut keyed = Keyed::new();
    for (delete, reach) in deletes {
        let refuse = |why: String| {
            Error::refused(
                "compact",
                table.identifier().to_string(),
                format!("equality delete {} {why}", delete.file_path),
            )
        };
        let mut ids = delete.equality_ids.clone().unwrap_or_default();
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() {
            return Err(refuse("names no field to match on".into()));
        }
        let top_level = schema.as_struct().fields();
        let fields = ids
            .iter()
            .map(|id| match top_level.iter().find(|field| field.id == *id) {
                Some(field) => Ok(field.clone()),
                None => Err(refuse(match schema.name_by_field_id(*id) {
                    Some(name) => format!("matches on the nested field {name:?}"),
                    None => format!("matches on field id {id}, which the table no longer has"),
                })),
            })
            .collect::<Result<_>>()?;
        keyed
            .entry(ids)
            .or_insert_with(|| (fields, Vec::new()))
            .1
            .push((delete, reach));
    }
    Ok(keyed.into_values().collect())
}

/// Turn equality delete files into scan tasks that read only their key columns.
///
/// Each task carries the delete file's format as the manifest records it. The
/// caller refuses a group whose equality deletes are anything but Parquet (see
/// `crate::ops::compact::rewrite_once`), because upstream's reader opens a
/// Parquet stream whatever the field says.
fn delete_scan_tasks(
    table: &Table,
    deletes: &[(FileScanTaskDeleteFile, i64)],
    keys: &[NestedFieldRef],
) -> Result<Vec<FileScanTask>> {
    let projected = Arc::new(
        iceberg::spec::Schema::builder()
            .with_schema_id(table.metadata().current_schema_id())
            .with_fields(keys.to_vec())
            .build()
            .map_err(|e| Error::Storage(Box::new(e)))?,
    );
    deletes
        .iter()
        .map(|(delete, _)| {
            FileScanTask::builder()
                .with_file_size_in_bytes(delete.file_size_in_bytes)
                .with_start(0)
                .with_length(delete.file_size_in_bytes)
                .with_data_file_path(delete.file_path.clone())
                .with_data_file_format(delete.file_format)
                .with_schema(projected.clone())
                .with_project_field_ids(keys.iter().map(|key| key.id).collect())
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
    use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use datafusion::datasource::MemTable;

    use super::*;

    fn task(path: &str, sequence: i64, deletes: &[(&str, DataContentType)]) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(100)
            .with_start(0)
            .with_length(100)
            .with_record_count(Some(10))
            .with_data_sequence_number(Some(sequence))
            .with_data_file_path(path.to_string())
            .with_data_file_format(iceberg::spec::DataFileFormat::Parquet)
            .with_schema(iceberg::spec::Schema::builder().build().unwrap().into())
            .with_project_field_ids(vec![])
            .with_deletes(
                deletes
                    .iter()
                    .map(|(path, kind)| {
                        FileScanTaskDeleteFile::builder()
                            .with_file_path(path.to_string())
                            .with_file_size_in_bytes(1)
                            .with_file_type(*kind)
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

    const EQUALITY: DataContentType = DataContentType::EqualityDeletes;

    fn reaches(group: &[&FileScanTask]) -> std::result::Result<Vec<(String, i64)>, String> {
        let deletes = equality_deletes(group)?;
        Ok(deletes
            .into_iter()
            .map(|(delete, reach)| (delete.file_path, reach))
            .collect())
    }

    #[test]
    fn each_delete_is_read_once_and_reaches_the_newest_file_it_applies_to() {
        // A stream that writes and deletes in turn: d2 at 2, d4 at 4.
        let a = task("a", 1, &[("d2", EQUALITY), ("d4", EQUALITY)]);
        let b = task("b", 3, &[("d4", EQUALITY)]);
        let c = task("c", 5, &[("p", DataContentType::PositionDeletes)]);
        assert_eq!(
            reaches(&[&a, &b, &c]),
            Ok(vec![("d2".into(), 1), ("d4".into(), 3)])
        );
        assert_eq!(reaches(&[&c]), Ok(vec![]));
    }

    #[test]
    fn a_scan_that_contradicts_the_sequence_numbers_is_refused() {
        // `d` applies to the newer file, so it has to apply to the older one.
        let old = task("old", 1, &[]);
        let new = task("new", 3, &[("d", EQUALITY)]);
        assert!(reaches(&[&old, &new]).is_err());
    }

    /// Two nullable integer columns and the number each side carries.
    fn table(name: &str, rows: &[(Option<i32>, Option<i32>, i64)]) -> Arc<MemTable> {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("customerId", DataType::Int32, true),
            Field::new("region", DataType::Int32, true),
            Field::new(name, DataType::Int64, false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(rows.iter().map(|r| r.0).collect::<Int32Array>()),
            Arc::new(rows.iter().map(|r| r.1).collect::<Int32Array>()),
            Arc::new(rows.iter().map(|r| r.2).collect::<Int64Array>()),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap())
    }

    type Rows<'a> = &'a [(Option<i32>, Option<i32>, i64)];

    /// The production join in the production session: a default one shares
    /// neither the memory pool nor the width.
    fn joined(data: Rows, deletes: &[(&[&str], Rows)], parallelism: usize) -> DataFrame {
        let ctx = session(64 * 1024 * 1024, parallelism).unwrap();
        let mut rows = ctx.read_table(table(SEQUENCE, data)).unwrap();
        for (keys, deletes) in deletes {
            let deletes = ctx.read_table(table(REACH, deletes)).unwrap();
            rows = without_deleted(rows, deletes, keys).unwrap();
        }
        rows
    }

    async fn left(data: Rows<'_>, deletes: &[(&[&str], Rows<'_>)]) -> Vec<Option<i32>> {
        let batches = joined(data, deletes, 2)
            .sort(vec![column("customerId").sort(true, true)])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = |b: &RecordBatch| {
            let ids = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            ids.iter().collect::<Vec<_>>()
        };
        batches.iter().flat_map(ids).collect()
    }

    fn ids(ids: &[Option<i32>]) -> Vec<(Option<i32>, Option<i32>, i64)> {
        ids.iter().map(|id| (*id, None, 1)).collect()
    }

    #[tokio::test]
    async fn exactly_the_named_keys_are_removed_and_null_matches_null() {
        let (one, two, three) = (Some(1), Some(2), Some(3));
        let data = [None, one, two, three];
        for (deletes, expected) in [
            (vec![], vec![None, one, two, three]),
            (vec![Some(9)], vec![None, one, two, three]),
            (vec![two], vec![None, one, three]),
            // SQL's `=` never matches a null, and would keep the row for ever.
            (vec![None], vec![one, two, three]),
            // The same key again, as every update of a row writes it.
            (vec![one, one, three, one], vec![None, two]),
        ] {
            let found = left(&ids(&data), &[(&["customerId"], &ids(&deletes))]).await;
            assert_eq!(found, expected, "deleting {deletes:?}");
        }
    }

    #[tokio::test]
    async fn a_row_written_after_the_delete_survives_it() {
        // Key 7 deleted twice, reaching 1 and 3, and written again at 5.
        let data = [
            (Some(7), Some(1), 1),
            (Some(7), Some(3), 3),
            (Some(7), Some(5), 5),
            (Some(8), None, 1),
        ];
        let deletes = [(Some(7), None, 3), (Some(7), None, 1)];
        let found = left(&data, &[(&["customerId"], &deletes)]).await;
        assert_eq!(found, [Some(7), Some(8)]);
    }

    #[tokio::test]
    async fn a_row_goes_when_any_set_of_keys_names_it() {
        let data: Vec<_> = (1..5).map(|n| (Some(n), Some(n * 10), 1)).collect();
        let by_id: Rows = &[(Some(2), Some(0), 1)];
        let by_region: Rows = &[(Some(0), Some(30), 1)];
        let by_both: Rows = &[(Some(1), Some(10), 1), (Some(4), Some(10), 1)];
        let found = left(
            &data,
            &[
                (&["customerId"], by_id),
                (&["region"], by_region),
                (&["customerId", "region"], by_both),
            ],
        )
        .await;
        assert_eq!(found, [Some(4)]);
    }

    /// What `DataFusion` is a dependency for: a hash join costs data rows plus
    /// delete rows, where upstream's predicate costs their product. Which input
    /// it builds from decides whether a large group fits in memory. Neither is
    /// visible in a result.
    #[tokio::test]
    async fn the_equality_delete_join_hashes_the_deletes() {
        use datafusion::physical_plan::displayable;

        for parallelism in [1, 4] {
            for keys in [&["customerId"][..], &["customerId", "region"][..]] {
                let rows = ids(&[Some(1), Some(2)]);
                let plan = joined(&rows, &[(keys, &rows)], parallelism)
                    .create_physical_plan()
                    .await
                    .unwrap();
                let plan = displayable(plan.as_ref()).indent(false).to_string();
                let join = plan.lines().find(|line| line.contains("Join")).unwrap();
                assert!(join.contains("HashJoinExec"), "{plan}");
                // The build side is the left one, and the deletes are on it.
                assert!(join.contains("join_type=RightAnti"), "{plan}");
                assert!(join.contains("NullsEqual: true"), "{plan}");
                for (n, key) in keys.iter().enumerate() {
                    assert!(join.contains(&format!("(bergman:key:{n}@")), "{plan}");
                    assert!(join.contains(&format!(" {key}@")), "{plan}");
                }
            }
        }
    }
}
