//! Which files a rewrite may read.
//!
//! A rewrite makes whatever the reader returned permanent, so a column that is
//! read back wrong once is wrong forever. Upstream's reader resolves top-level
//! columns by field id, and [`super::rewrite`] makes sure it always does. What
//! `iceberg` 0.11.0 still gets wrong is a column whose *type* in the file is not
//! the one the table declares:
//!
//! - **A type it cannot promote** — `date` where the table says `timestamp`,
//!   `binary` where it says `string` — is treated as absent and reads as null.
//! - **A nested column in a file without field ids** reads as null too, though
//!   the table's name mapping names every field of it.
//! - **A nested field renamed, moved or replaced** is matched by position, and
//!   one that was added fails the read.
//!
//! None of these is an error a row count could catch. The question is asked of
//! each file's own footer, because nothing else answers it: a manifest records
//! no types, and a file imported with `add_files` was never written under any
//! schema the table's metadata lists. That costs one small read per input file.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowFileReader, arrow_schema_to_schema};
use iceberg::io::FileIO;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFileFormat, NestedFieldRef, PrimitiveType, Type};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

use crate::error::{Error, Result};

/// Split tasks into those that read back correctly and, for the others, why not.
pub(super) async fn sift(
    file_io: &FileIO,
    tasks: Vec<FileScanTask>,
    concurrency: usize,
) -> Result<(Vec<FileScanTask>, Vec<String>)> {
    let judged: Vec<(FileScanTask, Option<String>)> = futures::stream::iter(tasks)
        .map(|task| async move {
            let hazard = hazard(file_io, &task).await?;
            Ok::<_, Error>((task, hazard))
        })
        // Ordered, so an unchanged group is rewritten the same way twice.
        .buffered(concurrency.max(1))
        .try_collect()
        .await?;

    let (mut readable, mut refused) = (Vec::new(), Vec::new());
    for (task, hazard) in judged {
        match hazard {
            None => readable.push(task),
            Some(why) => refused.push(format!("{}: {why}", task.data_file_path())),
        }
    }
    Ok((readable, refused))
}

/// Why reading this file under the task's schema would return wrong values.
async fn hazard(file_io: &FileIO, task: &FileScanTask) -> Result<Option<String>> {
    // Upstream's reader opens a Parquet stream whatever the format says, so an
    // Avro or ORC file would fail on a missing footer. A table can hold one
    // while writing Parquet: `write.format.default` describes the next file.
    if task.data_file_format() != DataFileFormat::Parquet {
        return Ok(Some(format!(
            "a {:?} data file; Bergman reads only Parquet",
            task.data_file_format()
        )));
    }

    let storage = |e| Error::Storage(Box::new(e));
    let footer = |e: parquet::errors::ParquetError| {
        storage(iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            format!("{}: {e}", task.data_file_path()),
        ))
    };

    let size = task.file_size_in_bytes();
    let input = file_io.new_input(task.data_file_path()).map_err(storage)?;
    let mut reader = ArrowFileReader::new(
        iceberg::io::FileMetadata { size },
        input.reader().await.map_err(storage)?,
    );
    let parquet = ParquetMetaDataReader::new()
        .with_prefetch_hint(Some(super::rewrite::PARQUET_FOOTER_HINT))
        .load_and_finish(&mut reader, size)
        .await
        .map_err(footer)?;
    let parquet = Arc::new(parquet);
    let arrow =
        ArrowReaderMetadata::try_new(parquet.clone(), ArrowReaderOptions::new()).map_err(footer)?;
    Ok(misread(task, &parquet, arrow.schema()))
}

/// The first projected column this file stores in a way upstream misreads.
fn misread(task: &FileScanTask, parquet: &ParquetMetaData, file: &ArrowSchema) -> Option<String> {
    let table = task.schema();
    let ids = top_level_ids(task, file);
    let int96 = int96_ids(parquet, file, &ids);

    for (field, id) in file.fields().iter().zip(ids) {
        let Some(id) = id.filter(|id| task.project_field_ids().contains(id)) else {
            continue;
        };
        let Some(wanted) = table.field_by_id(id) else {
            continue;
        };
        if !nested_ids(field) {
            return Some(format!(
                "nested column {:?} carries no field ids, and would be read back as null",
                wanted.name
            ));
        }
        let mut metadata = field.metadata().clone();
        metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
        let field = field.as_ref().clone().with_metadata(metadata);
        let stored = match arrow_schema_to_schema(&ArrowSchema::new(vec![field])) {
            Ok(schema) => schema.as_struct().fields()[0].clone(),
            Err(e) => return Some(format!("column {:?} cannot be read: {e}", wanted.name)),
        };
        if !(Reader { int96: &int96 }).reads(&stored, wanted) {
            return Some(match (&*stored.field_type, &*wanted.field_type) {
                (Type::Primitive(from), Type::Primitive(to)) => format!(
                    "column {:?} is stored as {from} and the table declares {to}, which would \
                     be read back as null",
                    wanted.name
                ),
                _ => format!(
                    "nested column {:?} is stored with other fields than the table declares, \
                     and would be read back wrong",
                    wanted.name
                ),
            });
        }
    }
    None
}

/// The table's field id for each top-level column, resolved the way upstream's
/// reader does: ids in the file, else the table's name mapping, else position.
fn top_level_ids(task: &FileScanTask, file: &ArrowSchema) -> Vec<Option<i32>> {
    let fields = file.fields();
    if fields.first().is_some_and(|f| embedded_id(f).is_some()) {
        return fields.iter().map(|f| embedded_id(f)).collect();
    }
    match task.name_mapping() {
        Some(mapping) => {
            let by_name: HashMap<&str, i32> = mapping
                .fields()
                .iter()
                .filter_map(|m| m.field_id().map(|id| (m.names(), id)))
                .flat_map(|(names, id)| names.iter().map(move |n| (n.as_str(), id)))
                .collect();
            fields
                .iter()
                .map(|f| by_name.get(f.name().as_str()).copied())
                .collect()
        }
        None => (1..).take(fields.len()).map(Some).collect(),
    }
}

fn embedded_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)?
        .parse()
        .ok()
}

/// Whether every field nested in this one carries a field id.
fn nested_ids(field: &Field) -> bool {
    let has = |f: &Arc<Field>| embedded_id(f).is_some() && nested_ids(f);
    match field.data_type() {
        DataType::Struct(children) => children.iter().all(has),
        DataType::List(child) | DataType::LargeList(child) => has(child),
        // The `entries` struct is Arrow's own and has no field id.
        DataType::Map(entries, _) => nested_ids(entries),
        _ => true,
    }
}

/// The ids of the columns stored as INT96, the legacy timestamp whose
/// resolution the reader takes from the table rather than from the file.
fn int96_ids(parquet: &ParquetMetaData, file: &ArrowSchema, ids: &[Option<i32>]) -> HashSet<i32> {
    let schema = parquet.file_metadata().schema_descr();
    let mut out = HashSet::new();
    file.fields().filter_leaves(|leaf, field| {
        if schema.column(leaf).physical_type() == PhysicalType::INT96 {
            let top = schema.get_column_root_idx(leaf);
            let is_top = !file.field(top).data_type().is_nested();
            out.extend(if is_top { ids[top] } else { embedded_id(field) });
        }
        false
    });
    out
}

/// What upstream's reader turns a stored column into.
struct Reader<'a> {
    int96: &'a HashSet<i32>,
}

impl Reader<'_> {
    /// Whether a column stored as `old` reads back correctly as `new`.
    fn reads(&self, old: &NestedFieldRef, new: &NestedFieldRef) -> bool {
        use PrimitiveType::{Timestamp, TimestampNs, Timestamptz, TimestamptzNs};
        if self.int96.contains(&old.id)
            && let Type::Primitive(Timestamp | Timestamptz | TimestampNs | TimestamptzNs) =
                *new.field_type
        {
            return true;
        }
        old.id == new.id && self.same_shape(&old.field_type, &new.field_type)
    }

    /// Dropped children are projected away by id. A child that was renamed,
    /// moved or replaced comes back wrong, and an added one fails the read.
    fn same_shape(&self, old: &Type, new: &Type) -> bool {
        match (old, new) {
            (Type::Struct(old), Type::Struct(new)) => {
                let kept: Vec<_> = old
                    .fields()
                    .iter()
                    .filter(|o| new.fields().iter().any(|n| n.id == o.id))
                    .collect();
                kept.len() == new.fields().len()
                    && kept
                        .iter()
                        .zip(new.fields())
                        .all(|(o, n)| o.name == n.name && self.reads(o, n))
            }
            (Type::List(old), Type::List(new)) => {
                self.reads(&old.element_field, &new.element_field)
            }
            (Type::Map(old), Type::Map(new)) => {
                self.reads(&old.key_field, &new.key_field)
                    && self.reads(&old.value_field, &new.value_field)
            }
            (Type::Primitive(old), Type::Primitive(new)) => promotes(old, new),
            (old, new) => old == new,
        }
    }
}

/// The promotions upstream's reader applies.
fn promotes(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    use PrimitiveType::{Decimal, Double, Fixed, Float, Int, Long, Uuid};
    match (from, to) {
        // Parquet has no uuid of its own.
        (Int, Long) | (Float, Double) | (Fixed(16), Uuid) => true,
        (
            Decimal {
                precision: p,
                scale: s,
            },
            Decimal {
                precision: q,
                scale: t,
            },
        ) => q >= p && s == t,
        (from, to) => from == to,
    }
}
