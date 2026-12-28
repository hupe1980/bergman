//! A real Iceberg table on the local filesystem, and a committer that applies
//! commits to it.
//!
//! Compaction and manifest rewriting write Parquet, write manifests, and commit
//! snapshots that *remove* files. Unit tests can check the rules those
//! operations follow; only an actual table can check that following them
//! produces a table an engine can still read.
//!
//! No containers and no cloud credentials: a temporary directory, upstream's
//! own writers, and an in-memory catalog built on the two public entry points
//! `TableRequirement::check` and `TableUpdate::apply` — which is exactly what a
//! REST catalog does with a commit when it receives one.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bergman::commit::TableCommitter;
use bergman::error::{Error, Result};
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, DataFileFormat, NestedField, PrimitiveType, Schema, TableMetadata,
    TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{TableIdent, TableRequirement, TableUpdate};

use arrow::array::{Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

/// A table in a temporary directory, plus the committer that maintains it.
#[derive(Debug)]
pub struct TestTable {
    pub dir: tempfile::TempDir,
    pub ident: TableIdent,
    pub file_io: FileIO,
    pub committer: Arc<InMemoryCommitter>,
}

impl TestTable {
    /// Create an unpartitioned two-column v2 table with no snapshots.
    pub fn new() -> Result<Self> {
        Self::with_format(iceberg::spec::FormatVersion::V2)
    }

    /// The same, at a chosen format version.
    ///
    /// v3 exists here so the refusal can be tested against a real table rather
    /// than asserted about a constant: what has to hold is that Bergman *stops*,
    /// not that a function returns a string.
    pub fn with_format(format: iceberg::spec::FormatVersion) -> Result<Self> {
        Self::build(format, iceberg::spec::SortOrder::unsorted_order())
    }

    /// An unpartitioned v2 table carrying the given table properties.
    ///
    /// A rewrite inherits every opinion the table has about how its files are
    /// written, and most of those opinions are properties.
    pub fn with_properties(properties: &[(&str, &str)]) -> Result<Self> {
        Self::build_with(
            iceberg::spec::FormatVersion::V2,
            iceberg::spec::SortOrder::unsorted_order(),
            properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    /// A table that declares a sort order of its own.
    ///
    /// The layer that stops a rewrite destroying a layout the table configured
    /// can only be checked against a table that actually declares one.
    pub fn sorted_by(fields: Vec<(i32, iceberg::spec::SortDirection)>) -> Result<Self> {
        use iceberg::spec::{NullOrder, SortField, SortOrder, Transform};

        let order = SortOrder::builder()
            .with_order_id(1)
            .with_fields(
                fields
                    .into_iter()
                    .map(|(source_id, direction)| SortField {
                        source_id,
                        transform: Transform::Identity,
                        direction,
                        null_order: match direction {
                            iceberg::spec::SortDirection::Ascending => NullOrder::First,
                            iceberg::spec::SortDirection::Descending => NullOrder::Last,
                        },
                    })
                    .collect::<Vec<_>>(),
            )
            .build(&Self::schema())
            .expect("sort order");

        Self::build(iceberg::spec::FormatVersion::V2, order)
    }

    /// A table partitioned by `id` (identity).
    ///
    /// The scan API does not report which partition spec produced a file's
    /// partition tuple, so anything that groups scanned files by partition has
    /// to get that from somewhere else. Only a partitioned table shows whether
    /// it does.
    pub fn partitioned() -> Result<Self> {
        Self::partitioned_as("id", iceberg::spec::Transform::Identity)
    }

    /// Partitioned by `id` under one field of this name and transform.
    pub fn partitioned_as(name: &str, transform: iceberg::spec::Transform) -> Result<Self> {
        use iceberg::spec::UnboundPartitionSpec;

        let dir = tempfile::tempdir().expect("temp dir");
        let location = format!("file://{}", dir.path().display());

        let spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(1, name, transform)
            .expect("partition field")
            .build();

        let metadata = TableMetadataBuilder::new(
            Self::schema(),
            spec,
            iceberg::spec::SortOrder::unsorted_order(),
            location,
            iceberg::spec::FormatVersion::V2,
            HashMap::new(),
        )
        .expect("metadata builder")
        .build()
        .expect("metadata")
        .metadata;

        Ok(Self {
            dir,
            ident: TableIdent::from_strs(["db", "events"]).expect("ident"),
            file_io: FileIO::new_with_fs(),
            committer: Arc::new(InMemoryCommitter::new(metadata)),
        })
    }

    fn schema() -> Schema {
        Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema")
    }

    fn build(
        format: iceberg::spec::FormatVersion,
        sort_order: iceberg::spec::SortOrder,
    ) -> Result<Self> {
        Self::build_with(format, sort_order, HashMap::new())
    }

    /// The same, in a directory under `parent` — for a table another process
    /// reads after this one exits.
    pub fn with_format_in(
        format: iceberg::spec::FormatVersion,
        parent: &std::path::Path,
    ) -> Result<Self> {
        Self::build_in(
            format,
            iceberg::spec::SortOrder::unsorted_order(),
            HashMap::new(),
            tempfile::tempdir_in(parent).expect("temp dir"),
        )
    }

    fn build_with(
        format: iceberg::spec::FormatVersion,
        sort_order: iceberg::spec::SortOrder,
        properties: HashMap<String, String>,
    ) -> Result<Self> {
        Self::build_in(
            format,
            sort_order,
            properties,
            tempfile::tempdir().expect("temp dir"),
        )
    }

    /// An unpartitioned table with columns of the caller's choosing, for tests
    /// where the schema is the subject. Pairs with [`Self::write_columns`],
    /// [`Self::evolve`] and [`read_by_field_id`].
    pub fn with_schema(
        schema: iceberg::spec::Schema,
        format: iceberg::spec::FormatVersion,
        properties: &[(&str, &str)],
    ) -> Result<Self> {
        Self::build_schema_in(
            schema,
            format,
            iceberg::spec::SortOrder::unsorted_order(),
            properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            tempfile::tempdir().expect("temp dir"),
        )
    }

    fn build_in(
        format: iceberg::spec::FormatVersion,
        sort_order: iceberg::spec::SortOrder,
        properties: HashMap<String, String>,
        dir: tempfile::TempDir,
    ) -> Result<Self> {
        Self::build_schema_in(Self::schema(), format, sort_order, properties, dir)
    }

    fn build_schema_in(
        schema: iceberg::spec::Schema,
        format: iceberg::spec::FormatVersion,
        sort_order: iceberg::spec::SortOrder,
        properties: HashMap<String, String>,
        dir: tempfile::TempDir,
    ) -> Result<Self> {
        let location = format!("file://{}", dir.path().display());

        let metadata = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            sort_order,
            location,
            format,
            properties,
        )
        .expect("metadata builder")
        .build()
        .expect("metadata")
        .metadata;

        let file_io = FileIO::new_with_fs();
        let ident = TableIdent::from_strs(["db", "events"]).expect("ident");

        Ok(Self {
            dir,
            ident,
            file_io,
            committer: Arc::new(InMemoryCommitter::new(metadata)),
        })
    }

    /// The table as it currently stands.
    pub fn table(&self) -> Table {
        let metadata = self.committer.metadata();
        Table::builder()
            .identifier(self.ident.clone())
            .metadata(metadata)
            .file_io(self.file_io.clone())
            // Iceberg never spawns a runtime of its own; it borrows the
            // caller's, which is the same contract Bergman's library API has.
            .runtime(iceberg::Runtime::try_current().expect("inside a tokio runtime"))
            .metadata_location(format!("{}/metadata/v1.metadata.json", self.location()))
            .build()
            .expect("table")
    }

    pub fn location(&self) -> String {
        format!("file://{}", self.dir.path().display())
    }

    /// A catalog over this fixture's metadata.
    pub fn catalog(&self) -> Arc<dyn iceberg::Catalog> {
        Arc::new(FixtureCatalog {
            committer: Arc::clone(&self.committer),
            file_io: self.file_io.clone(),
            location: self.location(),
        })
    }

    /// A loader over this fixture's metadata.
    pub fn loader(&self) -> FixtureLoader {
        FixtureLoader {
            committer: Arc::clone(&self.committer),
            file_io: self.file_io.clone(),
            location: self.location(),
        }
    }

    /// Write one Parquet data file holding these rows, null in every partition
    /// field the table has.
    pub async fn write_data_file(&self, rows: &[(i32, &str)]) -> Result<DataFile> {
        let table = self.table();
        let metadata = table.metadata();
        let spec = metadata.default_partition_spec().as_ref().clone();
        let nulls = iceberg::spec::Struct::from_iter(spec.fields().iter().map(|_| None));
        let key = (!spec.fields().is_empty()).then(|| {
            iceberg::spec::PartitionKey::new(spec, metadata.current_schema().clone(), nulls)
        });
        self.write_data_file_into(rows, key).await
    }

    /// The same, into a named partition value.
    pub async fn write_partitioned_data_file(
        &self,
        rows: &[(i32, &str)],
        partition_id: i32,
    ) -> Result<DataFile> {
        use iceberg::spec::{Literal, PartitionKey, Struct};

        let table = self.table();
        let metadata = table.metadata();
        let key = PartitionKey::new(
            metadata.default_partition_spec().as_ref().clone(),
            metadata.current_schema().clone(),
            Struct::from_iter([Some(Literal::int(partition_id))]),
        );
        self.write_data_file_into(rows, Some(key)).await
    }

    async fn write_data_file_into(
        &self,
        rows: &[(i32, &str)],
        partition: Option<iceberg::spec::PartitionKey>,
    ) -> Result<DataFile> {
        let table = self.table();
        let metadata = table.metadata();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_string(),
                "1".to_string(),
            )])),
            Field::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_string(),
                "2".to_string(),
            )])),
        ]));

        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(
                    rows.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch");

        let location_generator =
            DefaultLocationGenerator::new(metadata).map_err(|e| Error::Storage(Box::new(e)))?;
        let file_name_generator = DefaultFileNameGenerator::new(
            "test".to_string(),
            Some(uuid::Uuid::new_v4().to_string()),
            DataFileFormat::Parquet,
        );

        let rolling = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(
                parquet::file::properties::WriterProperties::builder().build(),
                metadata.current_schema().clone(),
            ),
            // Large enough that each call produces exactly one file, so a test
            // controls how many files the table has.
            1024 * 1024 * 1024,
            self.file_io.clone(),
            location_generator,
            file_name_generator,
        );

        let mut writer = DataFileWriterBuilder::new(rolling)
            .build(partition)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        writer
            .write(batch)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let mut files = writer
            .close()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        Ok(files.pop().expect("one data file"))
    }

    /// Serialize a `deletion-vector-v1` blob: the bytes that go inside a Puffin
    /// file for one data file's deleted positions.
    ///
    /// Written by hand because `iceberg` 0.11.0 has no writer for one, and a v3
    /// fixture that cannot produce a deletion vector cannot exercise any of the
    /// v3 claims.
    /// The layout is the Puffin spec's, quoted here because every field of it is
    /// a way to get this silently wrong:
    ///
    /// ```text
    /// [u32 BE: len(magic + vector)] [magic D1 D3 39 64] [vector] [u32 BE: CRC-32]
    /// ```
    ///
    /// Three details the spec is explicit about and a reader would not guess:
    ///
    /// - The length prefix counts the **magic and the vector**, not itself and
    ///   not the CRC.
    /// - The CRC covers the **magic and the vector** too — the same bytes the
    ///   length describes.
    /// - The length and CRC are **big**-endian while the Roaring bitmap inside
    ///   is little-endian. The spec says why: big-endian was chosen for
    ///   compatibility with Delta's deletion vectors.
    ///
    /// `RoaringTreemap::serialize_into` is already the "portable" format the
    /// spec requires, so the vector needs no hand-rolling.
    fn deletion_vector_blob(positions: &[u64]) -> Vec<u8> {
        use roaring::RoaringTreemap;

        const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

        let mut vector = Vec::new();
        positions
            .iter()
            .copied()
            .collect::<RoaringTreemap>()
            .serialize_into(&mut vector)
            .expect("serializing into a Vec cannot fail");

        let mut body = Vec::with_capacity(MAGIC.len() + vector.len());
        body.extend_from_slice(&MAGIC);
        body.extend_from_slice(&vector);

        let mut blob = Vec::with_capacity(4 + body.len() + 4);
        blob.extend_from_slice(&(body.len() as u32).to_be_bytes());
        blob.extend_from_slice(&body);
        blob.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
        blob
    }

    /// Write **one Puffin file** holding a deletion vector for each
    /// `(data file, deleted positions)` pair, and return the delete entries that
    /// reference them.
    ///
    /// One file for all of them on purpose. A Puffin file is a *container*: the
    /// spec tracks each vector by location, offset and length, so one file holds
    /// the vectors of many data files, and that sharing is the single most
    /// dangerous thing about the v3 delete model — removing one dead vector by
    /// path takes its live siblings and resurrects every row they hid. A fixture
    /// that could only write one vector per file could not express the shape
    /// that goes wrong.
    ///
    /// The offsets come from reading the finished file's footer back rather than
    /// from arithmetic over what was written. A `content_offset` computed by the
    /// fixture and a `content_offset` the file actually has are different
    /// claims, and only the second one is worth asserting against.
    pub async fn write_deletion_vectors(
        &self,
        vectors: &[(&DataFile, &[u64])],
    ) -> Result<Vec<DataFile>> {
        use iceberg::puffin::{
            Blob, CompressionCodec, DELETION_VECTOR_V1, PuffinReader, PuffinWriter,
        };
        use iceberg::spec::{DataContentType, DataFileBuilder};

        let location = format!(
            "{}/data/{}-deletes.puffin",
            self.location(),
            uuid::Uuid::new_v4()
        );
        let output = self
            .file_io
            .new_output(&location)
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let mut writer = PuffinWriter::new(&output, HashMap::new(), false)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        for (data_file, positions) in vectors {
            // The spec *requires* both of these properties on the blob, and
            // requires `compression-codec` to be absent — a deletion vector is
            // never compressed.
            let properties = HashMap::from([
                (
                    "referenced-data-file".to_string(),
                    data_file.file_path().to_string(),
                ),
                ("cardinality".to_string(), positions.len().to_string()),
            ]);

            writer
                .add(
                    Blob::builder()
                        .r#type(DELETION_VECTOR_V1.to_string())
                        .fields(vec![])
                        .snapshot_id(0)
                        .sequence_number(0)
                        .data(Self::deletion_vector_blob(positions))
                        .properties(properties)
                        .build(),
                    CompressionCodec::None,
                )
                .await
                .map_err(|e| Error::Storage(Box::new(e)))?;
        }

        writer
            .close()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        // Read the footer back for the offsets the file really has.
        let input = self
            .file_io
            .new_input(&location)
            .map_err(|e| Error::Storage(Box::new(e)))?;
        let reader = PuffinReader::new(input)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;
        let metadata = reader
            .file_metadata()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?
            .clone();

        let size = self
            .file_io
            .new_input(&location)
            .map_err(|e| Error::Storage(Box::new(e)))?
            .metadata()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?
            .size;

        let mut entries = Vec::with_capacity(vectors.len());
        for (blob, (data_file, positions)) in metadata.blobs().iter().zip(vectors) {
            entries.push(
                DataFileBuilder::default()
                    .content(DataContentType::PositionDeletes)
                    .file_path(location.clone())
                    .file_format(DataFileFormat::Puffin)
                    // A delete entry carries the partition of the data it
                    // deletes from; a tuple from another partition would make
                    // it apply to files it was never about.
                    .partition(data_file.partition().clone())
                    .record_count(positions.len() as u64)
                    .file_size_in_bytes(size)
                    .referenced_data_file(Some(data_file.file_path().to_string()))
                    .content_offset(Some(blob.offset() as i64))
                    .content_size_in_bytes(Some(blob.length() as i64))
                    .build()
                    .map_err(|e| Error::config(format!("delete entry: {e}")))?,
            );
        }
        Ok(entries)
    }

    /// Append data files as a new snapshot.
    ///
    /// Uses Bergman's own snapshot producer where it can, so the fixture and
    /// the code under test agree about what a commit looks like.
    ///
    /// A v3 table is the exception, and deliberately so: its appends are
    /// written the way an independent writer would — assigning row lineage
    /// itself — so the v3 tests check Bergman against another author's
    /// snapshots rather than against its own.
    pub async fn append(&self, files: Vec<DataFile>) -> Result<()> {
        if self.committer.metadata().format_version() == iceberg::spec::FormatVersion::V3 {
            return self.append_as_a_writer_would(files, Vec::new()).await;
        }

        self.rewrite(&bergman::commit::RewriteFiles {
            removed: Vec::new(),
            added: files,
        })
        .await
    }

    /// Commit a rewrite through Bergman's own producer.
    pub async fn rewrite(&self, rewrite: &bergman::commit::RewriteFiles) -> Result<()> {
        let table = self.table();
        let (requirements, updates) = bergman::commit::SnapshotProducer::new(&table, 8)
            .rewrite_files(rewrite)
            .await?
            .expect("a rewrite changes something");

        self.committer
            .commit(&self.ident, requirements, updates, fixture_ctx())
            .await
    }

    /// Append with row lineage, the way a v3-capable writer does.
    ///
    /// The snapshot declares the row-id range it consumes: `first-row-id` is
    /// the table's current `next-row-id`, and `added-rows` is what it appends.
    /// `TableMetadataBuilder::add_snapshot` rejects a v3 snapshot without it —
    /// which is one of the reasons Bergman refuses to write one rather than
    /// guessing at the numbers.
    async fn append_as_a_writer_would(
        &self,
        files: Vec<DataFile>,
        deletes: Vec<DataFile>,
    ) -> Result<()> {
        use iceberg::spec::{
            FormatVersion, ManifestFile, ManifestListWriter, ManifestWriterBuilder, Operation,
            Snapshot, SnapshotReference, SnapshotRetention, Summary,
        };

        let table = self.table();
        let metadata = table.metadata();
        let parent = metadata.current_snapshot().cloned();
        let snapshot_id = i64::from(uuid::Uuid::new_v4().as_u128() as u32)
            .abs()
            .max(1);
        let sequence_number = metadata.next_sequence_number();
        let added_rows: u64 = files.iter().map(|f| f.record_count()).sum();

        let mut manifests: Vec<ManifestFile> = match &parent {
            Some(parent) => {
                let bytes = self
                    .file_io
                    .new_input(parent.manifest_list())
                    .map_err(|e| Error::Storage(Box::new(e)))?
                    .read()
                    .await
                    .map_err(|e| Error::Storage(Box::new(e)))?;
                iceberg::spec::ManifestList::parse_with_version(&bytes, FormatVersion::V3)
                    .map_err(|e| Error::Storage(Box::new(e)))?
                    .entries()
                    .to_vec()
            }
            None => Vec::new(),
        };

        if !files.is_empty() {
            let location = format!(
                "{}/metadata/{snapshot_id}-data-{}.avro",
                self.location(),
                uuid::Uuid::new_v4()
            );
            let output = self
                .file_io
                .new_output(&location)
                .map_err(|e| Error::Storage(Box::new(e)))?;

            let mut writer = ManifestWriterBuilder::new(
                output,
                Some(snapshot_id),
                metadata.current_schema().clone(),
                metadata.default_partition_spec().as_ref().clone(),
            )
            .build_v3_data();
            for file in files {
                writer
                    .add_file(file, sequence_number)
                    .map_err(|e| Error::Storage(Box::new(e)))?;
            }
            manifests.push(
                writer
                    .write_manifest_file()
                    .await
                    .map_err(|e| Error::Storage(Box::new(e)))?,
            );
        }

        // A *delete* manifest, which is a different kind rather than a data
        // manifest holding different entries: `ManifestContentType` is on the
        // manifest-list entry, and reachability, health analysis and the
        // dangling-delete scan all branch on it.
        if !deletes.is_empty() {
            let location = format!(
                "{}/metadata/{snapshot_id}-delete-{}.avro",
                self.location(),
                uuid::Uuid::new_v4()
            );
            let output = self
                .file_io
                .new_output(&location)
                .map_err(|e| Error::Storage(Box::new(e)))?;

            let mut writer = ManifestWriterBuilder::new(
                output,
                Some(snapshot_id),
                metadata.current_schema().clone(),
                metadata.default_partition_spec().as_ref().clone(),
            )
            .build_v3_deletes();
            for delete in deletes {
                writer
                    .add_file(delete, sequence_number)
                    .map_err(|e| Error::Storage(Box::new(e)))?;
            }
            manifests.push(
                writer
                    .write_manifest_file()
                    .await
                    .map_err(|e| Error::Storage(Box::new(e)))?,
            );
        }

        let list_location = format!(
            "{}/metadata/snap-{snapshot_id}-{}.avro",
            self.location(),
            uuid::Uuid::new_v4()
        );
        let list_output = self
            .file_io
            .new_output(&list_location)
            .map_err(|e| Error::Storage(Box::new(e)))?
            .writer()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let mut list = ManifestListWriter::v3(
            list_output,
            snapshot_id,
            parent.as_ref().map(|p| p.snapshot_id()),
            sequence_number,
            Some(metadata.next_row_id()),
        );
        list.add_manifests(manifests.into_iter())
            .map_err(|e| Error::Storage(Box::new(e)))?;
        list.close()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent.as_ref().map(|p| p.snapshot_id()))
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_manifest_list(list_location)
            .with_schema_id(metadata.current_schema_id())
            .with_row_range(metadata.next_row_id(), added_rows)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();

        self.committer
            .commit(
                &self.ident,
                vec![TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".to_string(),
                    snapshot_id: parent.as_ref().map(|p| p.snapshot_id()),
                }],
                vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: "main".to_string(),
                        reference: SnapshotReference::new(
                            snapshot_id,
                            SnapshotRetention::Branch {
                                min_snapshots_to_keep: None,
                                max_snapshot_age_ms: None,
                                max_ref_age_ms: None,
                            },
                        ),
                    },
                ],
                fixture_ctx(),
            )
            .await
    }
}

/// Serves the fixture's current metadata as a table.
///
/// Orphan removal reloads the table between listing and deleting, and this is
/// the whole of what it needs — one method rather than a catalog.
#[derive(Debug)]
pub struct FixtureLoader {
    committer: Arc<InMemoryCommitter>,
    file_io: FileIO,
    location: String,
}

impl FixtureLoader {
    /// A loader for a table this fixture did not create — one another engine
    /// wrote, whose metadata the cross-engine suite hands to an
    /// [`InMemoryCommitter`].
    pub fn new(committer: Arc<InMemoryCommitter>, file_io: FileIO, location: String) -> Self {
        Self {
            committer,
            file_io,
            location,
        }
    }
}

#[async_trait::async_trait]
impl bergman::ops::TableLoader for FixtureLoader {
    async fn reload(&self, ident: &TableIdent) -> Result<Table> {
        Table::builder()
            .identifier(ident.clone())
            .metadata(self.committer.metadata())
            .file_io(self.file_io.clone())
            .runtime(iceberg::Runtime::try_current().expect("inside a tokio runtime"))
            .metadata_location(format!("{}/metadata/v1.metadata.json", self.location))
            .build()
            .map_err(Into::into)
    }
}

/// A catalog that lives in a `Mutex`.
///
/// It does what a REST catalog does with a commit: check every requirement
/// against the current metadata, then apply the updates. Both entry points are
/// upstream's own (`TableRequirement::check`, `TableUpdate::apply`), so a commit
/// that this accepts is one a real catalog accepts.
#[derive(Debug)]
pub struct InMemoryCommitter {
    metadata: Mutex<TableMetadata>,
    /// Commits accepted so far, for assertions.
    pub commits: Mutex<usize>,
    /// Commits *offered*, accepted or not.
    ///
    /// The difference between this and `commits` is wasted work: a rewrite whose
    /// compare-and-swap is rejected has already read and written its whole file
    /// group by the time it is refused. A test that only counted successes could
    /// not see a compactor doing everything twice.
    pub attempts: Mutex<usize>,
    /// When set, the next commit is rejected as a conflict.
    pub fail_next_as_conflict: Mutex<bool>,
    /// When set, every commit is rejected as a conflict.
    ///
    /// For exercising the give-up path: a table being written hard keeps
    /// winning, and the right response is to come back next cycle.
    pub always_conflict: Mutex<bool>,
    /// When set, the next commit's answer is lost: `Some(true)` after it was
    /// applied, `Some(false)` without it being applied.
    pub lose_next_answer: Mutex<Option<bool>>,
    /// When set, the next commit is applied and answered as a conflict: what a
    /// request that was sent twice is told the second time.
    pub conflict_after_applying: Mutex<bool>,
}

impl InMemoryCommitter {
    pub fn new(metadata: TableMetadata) -> Self {
        Self {
            metadata: Mutex::new(metadata),
            commits: Mutex::new(0),
            attempts: Mutex::new(0),
            fail_next_as_conflict: Mutex::new(false),
            always_conflict: Mutex::new(false),
            lose_next_answer: Mutex::new(None),
            conflict_after_applying: Mutex::new(false),
        }
    }

    pub fn metadata(&self) -> TableMetadata {
        self.metadata.lock().unwrap().clone()
    }

    /// Date the oldest `count` snapshots `by` earlier, as if the table had been
    /// written over that time.
    pub fn age_snapshots(&self, count: usize, by: chrono::Duration) {
        let mut metadata = self.metadata.lock().unwrap();
        let mut json = serde_json::to_value(&*metadata).unwrap();
        for list in ["snapshots", "snapshot-log"] {
            let entries = json[list].as_array_mut().unwrap();
            entries.sort_by_key(|entry| entry["timestamp-ms"].as_i64());
            for entry in entries.iter_mut().take(count) {
                let at = entry["timestamp-ms"].as_i64().unwrap();
                entry["timestamp-ms"] = (at - by.num_milliseconds()).into();
            }
        }
        *metadata = serde_json::from_value(json).unwrap();
    }

    pub fn commit_count(&self) -> usize {
        *self.commits.lock().unwrap()
    }

    /// How many commits were offered, accepted or not.
    pub fn attempt_count(&self) -> usize {
        *self.attempts.lock().unwrap()
    }
}

#[async_trait::async_trait]
impl TableCommitter for InMemoryCommitter {
    async fn commit(
        &self,
        ident: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
        _ctx: bergman::obs::OperationContext<'_>,
    ) -> Result<()> {
        *self.attempts.lock().unwrap() += 1;
        if *self.always_conflict.lock().unwrap()
            || std::mem::replace(&mut *self.fail_next_as_conflict.lock().unwrap(), false)
        {
            return Err(Error::CommitConflict {
                table: ident.to_string(),
                detail: "injected".into(),
            });
        }

        let lost = self.lose_next_answer.lock().unwrap().take();
        let unanswered = || {
            Err(Error::CommitUnknown {
                table: ident.to_string(),
                detail: "504 Gateway Timeout".into(),
            })
        };
        if lost == Some(false) {
            return unanswered();
        }

        let mut current = self.metadata.lock().unwrap();

        // Exactly what a catalog does: every precondition, then the updates.
        for requirement in requirements {
            requirement
                .check(Some(&current))
                .map_err(|e| Error::CommitConflict {
                    table: ident.to_string(),
                    detail: e.to_string(),
                })?;
        }

        let mut builder = current.clone().into_builder(None);
        for update in updates {
            builder = update.apply(builder).map_err(Error::from)?;
        }

        *current = builder.build().map_err(Error::from)?.metadata;
        *self.commits.lock().unwrap() += 1;
        if lost.is_some() {
            return unanswered();
        }
        if std::mem::replace(&mut *self.conflict_after_applying.lock().unwrap(), false) {
            return Err(Error::CommitConflict {
                table: ident.to_string(),
                detail: "main has moved".into(),
            });
        }
        Ok(())
    }
}

/// A catalog over the fixture's metadata.
///
/// Snapshot expiration goes through upstream's `Transaction`, which commits to
/// an `iceberg::Catalog` — so unlike orphan removal, it cannot be tested through
/// a narrower seam. Only two methods carry weight: `load_table` and
/// `update_table`, the latter doing exactly what a REST catalog does with a
/// commit. The rest are unreachable from any path under test, and saying so
/// loudly beats returning a plausible wrong answer.
#[derive(Debug)]
pub struct FixtureCatalog {
    committer: Arc<InMemoryCommitter>,
    file_io: FileIO,
    location: String,
}

impl FixtureCatalog {
    fn table_for(&self, ident: &TableIdent) -> Result<Table> {
        Table::builder()
            .identifier(ident.clone())
            .metadata(self.committer.metadata())
            .file_io(self.file_io.clone())
            .runtime(iceberg::Runtime::try_current().expect("inside a tokio runtime"))
            .metadata_location(format!("{}/metadata/v1.metadata.json", self.location))
            .build()
            .map_err(Into::into)
    }
}

#[async_trait::async_trait]
impl iceberg::Catalog for FixtureCatalog {
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        self.table_for(ident)
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string()))
    }

    async fn update_table(&self, mut commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        let ident = commit.identifier().clone();
        let requirements = commit.take_requirements();
        let updates = commit.take_updates();

        self.committer
            .commit(&ident, requirements, updates, fixture_ctx())
            .await
            .map_err(|e| {
                // Conflicts keep their identity across the boundary, or the
                // retry logic under test would see a generic failure.
                let kind = if e.is_replan() {
                    iceberg::ErrorKind::CatalogCommitConflicts
                } else {
                    iceberg::ErrorKind::Unexpected
                };
                iceberg::Error::new(kind, e.to_string())
            })?;

        self.load_table(&ident).await
    }

    async fn list_namespaces(
        &self,
        _parent: Option<&iceberg::NamespaceIdent>,
    ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
        unimplemented!("no path under test lists namespaces")
    }
    async fn create_namespace(
        &self,
        _ns: &iceberg::NamespaceIdent,
        _props: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        unimplemented!("no path under test creates namespaces")
    }
    async fn get_namespace(
        &self,
        _ns: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        unimplemented!("no path under test reads namespaces")
    }
    async fn namespace_exists(&self, _ns: &iceberg::NamespaceIdent) -> iceberg::Result<bool> {
        unimplemented!("no path under test checks namespaces")
    }
    async fn update_namespace(
        &self,
        _ns: &iceberg::NamespaceIdent,
        _props: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        unimplemented!("no path under test updates namespaces")
    }
    async fn drop_namespace(&self, _ns: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
        unimplemented!("no path under test drops namespaces")
    }
    async fn list_tables(&self, _ns: &iceberg::NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        unimplemented!("no path under test lists tables")
    }
    async fn create_table(
        &self,
        _ns: &iceberg::NamespaceIdent,
        _creation: iceberg::TableCreation,
    ) -> iceberg::Result<Table> {
        unimplemented!("no path under test creates tables")
    }
    async fn drop_table(&self, _ident: &TableIdent) -> iceberg::Result<()> {
        unimplemented!("no path under test drops tables")
    }
    async fn purge_table(&self, _ident: &TableIdent) -> iceberg::Result<()> {
        unimplemented!("no path under test purges tables")
    }
    async fn table_exists(&self, _ident: &TableIdent) -> iceberg::Result<bool> {
        unimplemented!("no path under test checks tables")
    }
    async fn rename_table(&self, _src: &TableIdent, _dst: &TableIdent) -> iceberg::Result<()> {
        unimplemented!("no path under test renames tables")
    }
    async fn register_table(
        &self,
        _ident: &TableIdent,
        _location: String,
    ) -> iceberg::Result<Table> {
        unimplemented!("no path under test registers tables")
    }
}

/// Read every row of a table, in file order.
pub async fn read_all(table: &Table) -> Result<Vec<(i32, String)>> {
    use futures::StreamExt;

    let scan = table.scan().build()?;
    let mut stream = scan.to_arrow().await?;

    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| Error::Storage(Box::new(e)))?;
        let ids = batch
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int32");
        let names = batch
            .column_by_name("name")
            .expect("name column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");

        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), names.value(i).to_string()));
        }
    }
    Ok(rows)
}

/// The manifest paths the current snapshot references.
pub async fn manifest_paths(table: &Table) -> Result<Vec<String>> {
    let metadata = table.metadata();
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(Vec::new());
    };

    let bytes = table
        .file_io()
        .new_input(snapshot.manifest_list())
        .map_err(|e| Error::Storage(Box::new(e)))?
        .read()
        .await
        .map_err(|e| Error::Storage(Box::new(e)))?;

    let list = iceberg::spec::ManifestList::parse_with_version(&bytes, metadata.format_version())
        .map_err(Error::from)?;

    let mut paths: Vec<String> = list
        .entries()
        .iter()
        .map(|m| m.manifest_path.clone())
        .collect();
    paths.sort();
    Ok(paths)
}

/// Every live data file path in the current snapshot.
pub async fn live_data_files(table: &Table) -> Result<Vec<String>> {
    use futures::StreamExt;

    let scan = table.scan().build()?;
    let mut stream = scan.plan_files().await?;

    let mut paths = Vec::new();
    while let Some(task) = stream.next().await {
        paths.push(task?.data_file_path().to_string());
    }
    paths.sort();
    Ok(paths)
}

/// Every delete file the scan still associates with a live data file.
///
/// A delete file that survives a rewrite it was fully applied in is pure read
/// overhead — every scan opens it and it hides nothing — so tests assert on
/// this directly rather than trusting a summary line.
pub async fn live_delete_files(table: &Table) -> Result<Vec<String>> {
    use futures::StreamExt;

    let scan = table.scan().build()?;
    let mut stream = scan.plan_files().await?;

    let mut paths = Vec::new();
    while let Some(task) = stream.next().await {
        for delete in task?.deletes() {
            paths.push(delete.file_path.clone());
        }
    }
    paths.sort();
    paths.dedup();
    Ok(paths)
}

/// The environment every operation takes, assembled from a fixture.
///
/// Operations receive one `OpEnv` rather than eight positional handles, and
/// tests should build it the same way the engine does — otherwise a change to
/// what an operation needs shows up as eight edits per test.
/// The context the *fixture's own* commits carry.
///
/// The fixture plays the foreground writer — appends, equality deletes — which
/// is not maintenance at all, so nothing here needs to be true of a real run.
/// It exists because [`bergman::commit::TableCommitter`] asks every commit to
/// say which run produced it, and a writer that could not answer would be a
/// writer Bergman's own commit path could not be tested against.
pub fn fixture_ctx() -> bergman::obs::OperationContext<'static> {
    static TABLE: std::sync::LazyLock<bergman::policy::TableRef> =
        std::sync::LazyLock::new(|| bergman::policy::TableRef::new("prod", ["db"], "events"));

    bergman::obs::OperationContext {
        run_id: "fixture",
        table: &TABLE,
        kind: bergman::plan::OperationKind::Compact,
        matched_rule: "fixture",
        reason: "the test fixture writing as a foreground writer would",
    }
}

pub fn op_env<'a>(
    table: &'a Table,
    ident: &'a TableIdent,
    loader: &'a FixtureLoader,
    committer: &'a InMemoryCommitter,
    ctx: bergman::obs::OperationContext<'a>,
) -> bergman::ops::OpEnv<'a> {
    static NOOP: bergman::obs::NoopObserver = bergman::obs::NoopObserver;
    bergman::ops::OpEnv {
        io_concurrency: 8,
        compaction_parallelism: 2,
        table,
        ident,
        loader,
        committer,
        observer: &NOOP,
        ctx,
        now: chrono::Utc::now(),
        max_deletes_per_run: 100_000,
        deadline: None,
    }
}

impl TestTable {
    /// Write an equality delete file naming these `id` values.
    ///
    /// This is what a streaming writer produces: a file listing the *key* of
    /// every row that should stop being visible, matched by value rather than
    /// by position. Bergman never writes one — the fixture does, because
    /// applying them is the thing under test.
    pub async fn write_equality_delete(&self, ids: &[i32]) -> Result<DataFile> {
        use iceberg::writer::base_writer::equality_delete_writer::{
            EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
        };

        let table = self.table();
        let metadata = table.metadata();
        let schema = metadata.current_schema().clone();

        // The delete file carries only the equality columns — here `id`,
        // field 1 — and the writer projects the batch down to them.
        let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone())
            .map_err(|e| Error::Storage(Box::new(e)))?;

        // The delete file holds only the equality columns, so the Parquet
        // writer is given the *projected* schema. Handing it the table's full
        // schema makes it look for a column the projected batch does not have.
        let delete_schema = Arc::new(
            iceberg::arrow::arrow_schema_to_schema(config.projected_arrow_schema_ref())
                .map_err(|e| Error::Storage(Box::new(e)))?,
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_string(),
                "1".to_string(),
            )])),
            Field::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_string(),
                "2".to_string(),
            )])),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                // Projected away by the writer; present because the config
                // projects from the table's full schema.
                Arc::new(StringArray::from(vec![""; ids.len()])),
            ],
        )
        .expect("batch");

        let location_generator =
            DefaultLocationGenerator::new(metadata).map_err(|e| Error::Storage(Box::new(e)))?;
        let file_name_generator = DefaultFileNameGenerator::new(
            "test-eq-delete".to_string(),
            Some(uuid::Uuid::new_v4().to_string()),
            DataFileFormat::Parquet,
        );

        let rolling = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(
                parquet::file::properties::WriterProperties::builder().build(),
                delete_schema,
            ),
            1024 * 1024 * 1024,
            self.file_io.clone(),
            location_generator,
            file_name_generator,
        );

        // A spec whose every field is void still writes a tuple: one null each.
        let spec = metadata.default_partition_spec();
        let partition = (!spec.fields().is_empty() && spec.is_unpartitioned()).then(|| {
            iceberg::spec::PartitionKey::new(
                spec.as_ref().clone(),
                schema.clone(),
                iceberg::spec::Struct::from_iter(spec.fields().iter().map(|_| None)),
            )
        });
        let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
            .build(partition)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        writer
            .write(batch)
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let mut files = writer
            .close()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        Ok(files.pop().expect("one delete file"))
    }

    /// Commit delete files as a new snapshot.
    ///
    /// Bergman's `SnapshotProducer` puts everything it adds in a *data*
    /// manifest, because Bergman only ever adds data files. A delete file has
    /// to go in a delete manifest, so the fixture builds this commit itself
    /// with upstream's writers — which is exactly what a streaming writer does.
    ///
    /// A v3 table goes the other way, for the same reason [`Self::append`] does:
    /// its snapshot must declare a row-id range, which this path does not write.
    pub async fn append_deletes(&self, deletes: Vec<DataFile>) -> Result<()> {
        if self.committer.metadata().format_version() == iceberg::spec::FormatVersion::V3 {
            return self.append_as_a_writer_would(Vec::new(), deletes).await;
        }

        use iceberg::spec::{
            FormatVersion, ManifestFile, ManifestListWriter, ManifestWriterBuilder, Operation,
            Snapshot, SnapshotReference, SnapshotRetention, Summary,
        };
        use iceberg::{TableRequirement, TableUpdate};

        let table = self.table();
        let metadata = table.metadata();
        let parent = metadata.current_snapshot().cloned();
        let snapshot_id = i64::from(std::process::id()) * 1_000_000
            + i64::from(uuid::Uuid::new_v4().as_u128() as u32 % 1_000_000);
        let sequence_number = metadata.next_sequence_number();

        // Everything the parent snapshot already had, carried by reference.
        let mut manifests: Vec<ManifestFile> = match &parent {
            Some(parent) => {
                let bytes = self
                    .file_io
                    .new_input(parent.manifest_list())
                    .map_err(|e| Error::Storage(Box::new(e)))?
                    .read()
                    .await
                    .map_err(|e| Error::Storage(Box::new(e)))?;
                iceberg::spec::ManifestList::parse_with_version(&bytes, FormatVersion::V2)
                    .map_err(|e| Error::Storage(Box::new(e)))?
                    .entries()
                    .to_vec()
            }
            None => Vec::new(),
        };

        // Plus one new delete manifest.
        let location = format!(
            "{}/metadata/{snapshot_id}-delete-{}.avro",
            self.location(),
            uuid::Uuid::new_v4()
        );
        let output = self
            .file_io
            .new_output(&location)
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let mut writer = ManifestWriterBuilder::new(
            output,
            Some(snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v2_deletes();

        for delete in deletes {
            writer
                .add_file(delete, sequence_number)
                .map_err(|e| Error::Storage(Box::new(e)))?;
        }
        manifests.push(
            writer
                .write_manifest_file()
                .await
                .map_err(|e| Error::Storage(Box::new(e)))?,
        );

        let list_location = format!(
            "{}/metadata/snap-{snapshot_id}-{}.avro",
            self.location(),
            uuid::Uuid::new_v4()
        );
        let list_output = self
            .file_io
            .new_output(&list_location)
            .map_err(|e| Error::Storage(Box::new(e)))?
            .writer()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let mut list = ManifestListWriter::v2(
            list_output,
            snapshot_id,
            parent.as_ref().map(|p| p.snapshot_id()),
            sequence_number,
        );
        list.add_manifests(manifests.into_iter())
            .map_err(|e| Error::Storage(Box::new(e)))?;
        list.close()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent.as_ref().map(|p| p.snapshot_id()))
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_manifest_list(list_location)
            .with_schema_id(metadata.current_schema_id())
            .with_summary(Summary {
                // A row-level delete, which is what an equality delete is.
                operation: Operation::Delete,
                additional_properties: HashMap::new(),
            })
            .build();

        self.committer
            .commit(
                &self.ident,
                vec![TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".to_string(),
                    snapshot_id: parent.as_ref().map(|p| p.snapshot_id()),
                }],
                vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: "main".to_string(),
                        reference: SnapshotReference::new(
                            snapshot_id,
                            SnapshotRetention::Branch {
                                min_snapshots_to_keep: None,
                                max_snapshot_age_ms: None,
                                max_ref_age_ms: None,
                            },
                        ),
                    },
                ],
                fixture_ctx(),
            )
            .await
    }
}

/// Every live data file with its size, for tests about which files a rewrite
/// reads.
///
/// A rewrite is eligibility-filtered by size, so a test about that rule has to
/// see sizes rather than paths — and reading them from the scan is what the
/// executor itself does.
pub async fn live_data_files_with_sizes(table: &Table) -> Result<Vec<(String, u64)>> {
    use futures::StreamExt;

    let scan = table.scan().build()?;
    let mut stream = scan.plan_files().await?;

    let mut files = Vec::new();
    while let Some(task) = stream.next().await {
        let task = task?;
        files.push((task.data_file_path().to_string(), task.file_size_in_bytes()));
    }
    files.sort();
    Ok(files)
}

/// Every row's `(id, _row_id, _last_updated_sequence_number)`, read through
/// upstream's own scan — the reader every engine's lineage claim is checked by,
/// and independent of Bergman's read path. Sorted by `id`.
pub async fn read_lineage(table: &Table) -> Result<Vec<(i32, Option<i64>, Option<i64>)>> {
    use arrow::array::{Array, Int64Array};
    use futures::StreamExt;

    let scan = table
        .scan()
        .select(["id", "_row_id", "_last_updated_sequence_number"])
        .build()?;
    let mut stream = scan.to_arrow().await?;

    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| Error::Storage(Box::new(e)))?;
        let ids = batch
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int32");
        // Synthesized lineage can arrive as a run-end or dictionary encoding
        // of a constant, so it is cast to plain `Int64` before being read.
        let column = |name: &str| {
            let raw = batch
                .column_by_name(name)
                .unwrap_or_else(|| panic!("{name} column"));
            arrow::compute::cast(raw, &DataType::Int64)
                .unwrap_or_else(|e| panic!("{name} ({}) is not an integer: {e}", raw.data_type()))
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .clone()
        };
        let row_ids = column("_row_id");
        let seqs = column("_last_updated_sequence_number");
        for i in 0..batch.num_rows() {
            rows.push((
                ids.value(i),
                (!row_ids.is_null(i)).then(|| row_ids.value(i)),
                (!seqs.is_null(i)).then(|| seqs.value(i)),
            ));
        }
    }
    rows.sort();
    Ok(rows)
}

impl TestTable {
    /// Append one data file holding these columns, in the current schema's order.
    pub async fn write_columns(&self, columns: Vec<arrow::array::ArrayRef>) -> Result<()> {
        let table = self.table();
        let metadata = table.metadata();
        let arrow = iceberg::arrow::schema_to_arrow_schema(metadata.current_schema())?;
        let batch = RecordBatch::try_new(Arc::new(arrow), columns).expect("batch");
        let rolling = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(Default::default(), metadata.current_schema().clone()),
            1 << 30,
            self.file_io.clone(),
            DefaultLocationGenerator::new(metadata)?,
            DefaultFileNameGenerator::new(
                "columns".into(),
                Some(uuid::Uuid::new_v4().to_string()),
                iceberg::spec::DataFileFormat::Parquet,
            ),
        );
        let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
        writer.write(batch).await?;
        self.append(writer.close().await?).await
    }

    /// Replace the current schema, as an `ALTER TABLE` does: no snapshot is made.
    pub async fn evolve(&self, schema: iceberg::spec::Schema) -> Result<()> {
        use bergman::commit::TableCommitter;
        self.committer
            .commit(
                &self.ident,
                vec![],
                vec![
                    iceberg::TableUpdate::AddSchema { schema },
                    iceberg::TableUpdate::SetCurrentSchema { schema_id: -1 },
                ],
                fixture_ctx(),
            )
            .await?;
        Ok(())
    }
}

/// Every row under the table's **current** schema, each value looked up by field
/// id, sorted. A scan answers under the snapshot's schema, so a column the
/// snapshot has not seen yet reads as `NULL`.
pub async fn read_by_field_id(table: &Table) -> Result<Vec<String>> {
    use futures::StreamExt;

    let schema = table.metadata().current_schema().clone();
    let mut stream = table.scan().build()?.to_arrow().await?;
    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        for row in 0..batch.num_rows() {
            let values: Vec<String> = schema
                .as_struct()
                .fields()
                .iter()
                .map(|field| {
                    let id = field.id.to_string();
                    let column = batch
                        .schema()
                        .fields()
                        .iter()
                        .position(|f| f.metadata().get("PARQUET:field_id") == Some(&id));
                    let value = column.map_or_else(String::new, |c| {
                        arrow::util::display::array_value_to_string(batch.column(c), row)
                            .expect("displayable")
                    });
                    let value = if value.is_empty() {
                        "NULL".into()
                    } else {
                        value
                    };
                    format!("{}={value}", field.name)
                })
                .collect();
            rows.push(values.join(" "));
        }
    }
    rows.sort();
    Ok(rows)
}

/// The same data file recorded under another path.
pub fn with_path(file: &DataFile, path: &str) -> DataFile {
    iceberg::spec::DataFileBuilder::default()
        .content(file.content_type())
        .file_path(path.to_string())
        .file_format(file.file_format())
        .record_count(file.record_count())
        .file_size_in_bytes(file.file_size_in_bytes())
        .partition(file.partition().clone())
        .partition_spec_id(0)
        .build()
        .expect("data file")
}

/// The files a writer that planned on snapshot `since` learns were removed
/// meanwhile.
///
/// The rule Java's `MergingSnapshotProducer.validateDataFilesExist` applies
/// before Spark commits a position delete: in the manifests that newer snapshots
/// added, an entry one of them marked deleted. A file that is merely missing
/// from the new snapshot is not noticed, and the delete is committed against it.
pub async fn removed_since(table: &Table, since: i64) -> Result<Vec<String>> {
    use iceberg::spec::{ManifestList, ManifestStatus, Operation};
    use std::collections::HashSet;

    let metadata = table.metadata();
    let mut newer = Vec::new();
    let mut next = metadata.current_snapshot().cloned();
    while let Some(snapshot) = next.filter(|s| s.snapshot_id() != since) {
        next = snapshot
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id).cloned());
        newer.push(snapshot);
    }
    let ids: HashSet<i64> = newer.iter().map(|s| s.snapshot_id()).collect();

    let mut removed = Vec::new();
    for snapshot in newer
        .iter()
        .filter(|s| s.summary().operation != Operation::Append)
    {
        let list = table.file_io().new_input(snapshot.manifest_list())?;
        let list =
            ManifestList::parse_with_version(&list.read().await?, metadata.format_version())?;
        for manifest in list.entries() {
            if !ids.contains(&manifest.added_snapshot_id) {
                continue;
            }
            for entry in table.manifest_reader().read(manifest).await?.entries() {
                if entry.status() == ManifestStatus::Deleted
                    && entry.snapshot_id().is_some_and(|id| ids.contains(&id))
                {
                    removed.push(entry.file_path().to_string());
                }
            }
        }
    }
    removed.sort();
    removed.dedup();
    Ok(removed)
}
