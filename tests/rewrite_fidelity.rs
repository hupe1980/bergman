//! What a rewrite must not change: which column a value is in, and which files a
//! filtered read opens.
//!
//! Neither failure is visible in a row count or a type check, so every test here
//! reads the table back the way another engine would — each value by its field
//! id, each filter through the manifest's bounds — and compares it with the same
//! read before the rewrite.

mod common;

use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray, StructArray};
use arrow::datatypes::DataType;
use bergman::health::PartitionKey;
use bergman::obs::OperationContext;
use bergman::ops::compact;
use bergman::plan::{OperationKind, OperationResult};
use bergman::policy::{Config, Decision, EffectiveCompaction, Policy, TableFacts, TableRef};
use common::{TestTable, op_env, read_by_field_id, read_lineage};
use futures::StreamExt;
use iceberg::expr::Reference;
use iceberg::spec::{
    DataFile, Datum, FormatVersion, Manifest, ManifestList, NestedField, NestedFieldRef,
    PrimitiveType::{self, Date, Int, Long, String as Str, Timestamp},
    Schema, StructType, Type,
};

fn policy(table: &iceberg::table::Table, extra: &str) -> EffectiveCompaction {
    let config = Config::from_toml(&format!(
        "[[rules]]\nmatch = \"prod.db.events\"\n[rules.compaction]\nenabled = true\n\
         target_file_size = 1073741824\n{extra}"
    ))
    .unwrap();
    match Policy::compile(&config)
        .unwrap()
        .decide(&table_ref(), &TableFacts::from_metadata(table.metadata()))
    {
        Decision::Maintain(effective) => effective.compaction,
        other => panic!("expected Maintain, got {other:?}"),
    }
}

fn table_ref() -> TableRef {
    TableRef::new("prod", ["db"], "events")
}

async fn rewrite(
    fixture: &TestTable,
    extra: &str,
    all: bool,
) -> bergman::error::Result<OperationResult> {
    let (table, name, loader) = (fixture.table(), table_ref(), fixture.loader());
    let ctx = OperationContext {
        run_id: "test",
        table: &name,
        kind: OperationKind::Compact,
        matched_rule: "prod.db.events",
        reason: "test",
    };
    let env = op_env(
        &table,
        &fixture.ident,
        &loader,
        fixture.committer.as_ref(),
        ctx,
    );
    let (policy, partitions) = (policy(&table, extra), [PartitionKey::unpartitioned(0)]);
    if all {
        compact::run_all(&env, &policy, &partitions).await
    } else {
        compact::run(&env, &policy, &partitions).await
    }
}

fn col(id: i32, name: &str, t: PrimitiveType) -> NestedFieldRef {
    NestedField::optional(id, name, Type::Primitive(t)).into()
}

fn schema(fields: Vec<NestedFieldRef>) -> Schema {
    Schema::builder()
        .with_schema_id(1)
        .with_fields(fields)
        .build()
        .unwrap()
}

fn strings<S: AsRef<str>>(values: impl IntoIterator<Item = S>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values))
}

/// Three one-row files of `(id int, b, c)`, where `b` and `c` share a type and
/// therefore can be mistaken for each other.
async fn three_files(format: FormatVersion, t: PrimitiveType) -> TestTable {
    let fixture = TestTable::with_schema(
        schema(vec![
            col(1, "id", Int),
            col(2, "b", t.clone()),
            col(3, "c", t.clone()),
        ]),
        format,
        &[],
    )
    .unwrap();
    for i in 0..3 {
        let values = |prefix: &str, base: i64| -> ArrayRef {
            match t {
                Str => strings([format!("{prefix}{i}")]),
                _ => Arc::new(Int64Array::from(vec![base + i64::from(i)])),
            }
        };
        fixture
            .write_columns(vec![
                Arc::new(Int32Array::from(vec![i])),
                values("B", 100),
                values("C", 200),
            ])
            .await
            .unwrap();
    }
    fixture
}

#[tokio::test]
async fn every_value_stays_in_its_column_across_a_schema_change() {
    let changes = || {
        [
            ("drop", vec![col(1, "id", Int), col(3, "c", Str)]),
            (
                "reorder",
                vec![col(1, "id", Int), col(3, "c", Str), col(2, "b", Str)],
            ),
            (
                "rename",
                vec![col(1, "id", Int), col(2, "bb", Str), col(3, "c", Str)],
            ),
            (
                "rename and reorder",
                vec![col(1, "id", Int), col(3, "c", Str), col(2, "bb", Str)],
            ),
            (
                "replace every column",
                vec![col(7, "id", Int), col(8, "b", Str), col(9, "c", Str)],
            ),
            (
                "names exchanged",
                vec![col(1, "id", Int), col(2, "c", Str), col(3, "b", Str)],
            ),
            (
                "add",
                vec![
                    col(1, "id", Int),
                    col(2, "b", Str),
                    col(3, "c", Str),
                    col(4, "d", Str),
                ],
            ),
            (
                "drop, then add one of the same name",
                vec![col(1, "id", Int), col(4, "b", Str), col(3, "c", Str)],
            ),
            (
                "promote",
                vec![col(1, "id", Long), col(2, "b", Str), col(3, "c", Str)],
            ),
        ]
    };
    // Sorted and unsorted take different plans through DataFusion.
    for sort in ["", "sort = [\"id\"]"] {
        for (what, fields) in changes() {
            let fixture = three_files(FormatVersion::V2, Str).await;
            // Expected from the values written, not from a scan: upstream's
            // own scan is one of the things that can get this wrong.
            let expected: Vec<String> = (0..3)
                .map(|i| {
                    let row: Vec<String> = fields
                        .iter()
                        .map(|f| match f.id {
                            1 => format!("{}={i}", f.name),
                            2 => format!("{}=B{i}", f.name),
                            3 => format!("{}=C{i}", f.name),
                            _ => format!("{}=NULL", f.name),
                        })
                        .collect();
                    row.join(" ")
                })
                .collect();
            fixture.evolve(schema(fields)).await.unwrap();

            let result = rewrite(&fixture, sort, false).await.unwrap();
            assert!(
                matches!(result, OperationResult::Succeeded { .. }),
                "{what}: {result:?}"
            );
            assert_eq!(
                common::live_data_files(&fixture.table())
                    .await
                    .unwrap()
                    .len(),
                1,
                "{what}"
            );
            assert_eq!(
                read_by_field_id(&fixture.table()).await.unwrap(),
                expected,
                "{what}"
            );
        }
    }
}

#[tokio::test]
async fn a_v3_row_keeps_its_id_when_a_long_column_beside_it_is_dropped() {
    // The lineage columns are longs too, and follow the table's own.
    let fixture = three_files(FormatVersion::V3, Long).await;
    fixture
        .evolve(schema(vec![col(1, "id", Int), col(3, "c", Long)]))
        .await
        .unwrap();
    let mut before = read_lineage(&fixture.table()).await.unwrap();
    let rows = read_by_field_id(&fixture.table()).await.unwrap();

    let result = rewrite(&fixture, "", false).await.unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );

    let mut after = read_lineage(&fixture.table()).await.unwrap();
    before.sort();
    after.sort();
    assert_eq!(after, before);
    assert_eq!(read_by_field_id(&fixture.table()).await.unwrap(), rows);
}

#[tokio::test]
async fn an_equality_delete_still_applies_after_the_columns_were_reordered() {
    let fixture = TestTable::new().unwrap();
    for i in 0..3 {
        let file = fixture.write_data_file(&[(i, "x")]).await.unwrap();
        fixture.append(vec![file]).await.unwrap();
    }
    let deletes = fixture.write_equality_delete(&[1]).await.unwrap();
    fixture.append_deletes(vec![deletes]).await.unwrap();

    let current = fixture.table().metadata().current_schema().clone();
    let mut fields = current.as_struct().fields().to_vec();
    fields.reverse();
    fixture.evolve(schema(fields)).await.unwrap();

    let result = rewrite(&fixture, "", false).await.unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
    assert_eq!(
        read_by_field_id(&fixture.table()).await.unwrap(),
        ["name=x id=0", "name=x id=2"]
    );
}

/// Two files with a struct column `s {x, y}`, evolved to `children`.
async fn nested(children: Vec<NestedFieldRef>) -> TestTable {
    let with = |children| {
        schema(vec![
            col(1, "id", Int),
            NestedField::optional(2, "s", Type::Struct(StructType::new(children))).into(),
        ])
    };
    let old = with(vec![col(3, "x", Str), col(4, "y", Str)]);
    let fixture = TestTable::with_schema(old, FormatVersion::V2, &[]).unwrap();
    for i in 0..2 {
        let arrow =
            iceberg::arrow::schema_to_arrow_schema(fixture.table().metadata().current_schema())
                .unwrap();
        let DataType::Struct(fields) = arrow.field(1).data_type() else {
            panic!("a struct")
        };
        let s = StructArray::new(
            fields.clone(),
            vec![strings([format!("X{i}")]), strings([format!("Y{i}")])],
            None,
        );
        fixture
            .write_columns(vec![Arc::new(Int32Array::from(vec![i])), Arc::new(s)])
            .await
            .unwrap();
    }
    fixture.evolve(with(children)).await.unwrap();
    fixture
}

#[tokio::test]
async fn a_dropped_nested_field_is_rewritten_and_a_renamed_one_is_refused() {
    let dropped = nested(vec![col(4, "y", Str)]).await;
    let result = rewrite(&dropped, "", false).await.unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
    assert_eq!(
        read_by_field_id(&dropped.table()).await.unwrap(),
        ["id=0 s={y: Y0}", "id=1 s={y: Y1}"]
    );

    let renamed = nested(vec![col(4, "x", Str), col(3, "y", Str)]).await;
    let files = common::live_data_files(&renamed.table()).await.unwrap();
    let reason = refused(rewrite(&renamed, "", false).await.unwrap());
    assert!(reason.contains("other fields"), "{reason}");
    assert_eq!(
        common::live_data_files(&renamed.table()).await.unwrap(),
        files
    );
}

#[tokio::test]
async fn an_added_nested_field_costs_the_old_files_their_rewrite_and_no_data() {
    let fixture = nested(vec![col(3, "x", Str), col(4, "y", Str), col(5, "z", Str)]).await;
    let files = common::live_data_files(&fixture.table()).await.unwrap();

    // Not a no-op: a table whose every file is refused still has work to do.
    refused(rewrite(&fixture, "", false).await.unwrap());
    assert_eq!(
        common::live_data_files(&fixture.table()).await.unwrap(),
        files
    );
}

#[tokio::test]
async fn a_promotion_the_reader_does_not_know_is_refused_rather_than_read_as_null() {
    let dates = |t| schema(vec![col(1, "id", Int), col(2, "at", t)]);
    let fixture = TestTable::with_schema(dates(Date), FormatVersion::V2, &[]).unwrap();
    for i in 0..2 {
        fixture
            .write_columns(vec![
                Arc::new(Int32Array::from(vec![i])),
                Arc::new(arrow::array::Date32Array::from(vec![i])),
            ])
            .await
            .unwrap();
    }
    fixture.evolve(dates(Timestamp)).await.unwrap();
    let reason = refused(rewrite(&fixture, "", false).await.unwrap());
    assert!(reason.contains("stored as date"), "{reason}");
}

fn refused(result: OperationResult) -> String {
    match result {
        OperationResult::Refused { reason } => reason,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Register a Parquet file another tool wrote, as `add_files` does.
async fn import(fixture: &TestTable, columns: Vec<(&str, ArrayRef)>) -> String {
    let columns = columns
        .into_iter()
        .map(|(name, a)| {
            let field = arrow::datatypes::Field::new(name, a.data_type().clone(), true);
            (field, a)
        })
        .collect();
    import_with_ids(fixture, columns).await
}

/// The same, with whatever field ids the caller's fields carry.
async fn import_with_ids(
    fixture: &TestTable,
    columns: Vec<(arrow::datatypes::Field, ArrayRef)>,
) -> String {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    let schema = Arc::new(arrow::datatypes::Schema::new(fields));
    let batch = arrow::array::RecordBatch::try_new(schema, arrays).unwrap();
    let path = fixture
        .dir
        .path()
        .join(format!("import-{}.parquet", uuid::Uuid::new_v4()));
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let location = format!("file://{}", path.display());
    let data = iceberg::spec::DataFileBuilder::default()
        .content(iceberg::spec::DataContentType::Data)
        .file_path(location.clone())
        .file_format(iceberg::spec::DataFileFormat::Parquet)
        .record_count(batch.num_rows() as u64)
        .file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
        .partition(iceberg::spec::Struct::empty())
        .partition_spec_id(0)
        .build()
        .unwrap();
    fixture.append(vec![data]).await.unwrap();
    location
}

const NAME_MAPPING: &str = "schema.name-mapping.default";

fn ints(value: i32) -> ArrayRef {
    Arc::new(Int32Array::from(vec![value]))
}

#[tokio::test]
async fn an_imported_file_in_another_column_order_keeps_its_values_through_a_rename() {
    // The order is the file's own, so no schema the table ever had shows it.
    let mapping = r#"[{"field-id":1,"names":["id"]},{"field-id":2,"names":["b"]},
                      {"field-id":3,"names":["c"]}]"#;
    let fixture = TestTable::with_schema(
        schema(vec![col(1, "id", Int), col(2, "b", Str), col(3, "c", Str)]),
        FormatVersion::V2,
        &[(NAME_MAPPING, mapping)],
    )
    .unwrap();
    for i in 0..3 {
        import(
            &fixture,
            vec![
                ("id", ints(i)),
                ("c", strings([format!("C{i}")])),
                ("b", strings([format!("B{i}")])),
            ],
        )
        .await;
    }
    fixture
        .evolve(schema(vec![
            col(1, "id", Int),
            col(2, "bb", Str),
            col(3, "c", Str),
        ]))
        .await
        .unwrap();

    let result = rewrite(&fixture, "", false).await.unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
    assert_eq!(
        read_by_field_id(&fixture.table()).await.unwrap(),
        ["id=0 bb=B0 c=C0", "id=1 bb=B1 c=C1", "id=2 bb=B2 c=C2"]
    );
}

#[tokio::test]
async fn a_file_with_field_ids_in_another_order_keeps_its_values_through_a_rename() {
    let three = |b| schema(vec![col(1, "id", Int), col(2, b, Str), col(3, "c", Str)]);
    let fixture = TestTable::with_schema(three("b"), FormatVersion::V2, &[]).unwrap();
    let ours = iceberg::arrow::schema_to_arrow_schema(&three("b")).unwrap();
    for _ in 0..2 {
        import_with_ids(
            &fixture,
            vec![
                (ours.field(0).clone(), ints(0)),
                (ours.field(2).clone(), strings(["C"])),
                (ours.field(1).clone(), strings(["B"])),
            ],
        )
        .await;
    }
    fixture.evolve(three("bb")).await.unwrap();

    let result = rewrite(&fixture, "", false).await.unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
    assert_eq!(
        read_by_field_id(&fixture.table()).await.unwrap(),
        ["id=0 bb=B c=C", "id=0 bb=B c=C"]
    );
}

#[tokio::test]
async fn a_column_the_reader_would_null_is_refused_and_a_readable_one_is_not() {
    use arrow::array::{BinaryArray, TimestampMicrosecondArray};
    let cases: [(&str, PrimitiveType, ArrayRef, bool); 5] = [
        ("string", Str, strings(["x"]), true),
        ("int to long", Long, ints(7), true),
        (
            "binary as string",
            Str,
            Arc::new(BinaryArray::from(vec![b"x".as_ref()])),
            false,
        ),
        (
            "long as int",
            Int,
            Arc::new(Int64Array::from(vec![7])),
            false,
        ),
        (
            "timestamptz as timestamp",
            Timestamp,
            Arc::new(TimestampMicrosecondArray::from(vec![7]).with_timezone("UTC")),
            false,
        ),
    ];
    for (what, declared, stored, readable) in cases {
        let mapping = r#"[{"field-id":1,"names":["id"]},{"field-id":2,"names":["v"]}]"#;
        let fixture = TestTable::with_schema(
            schema(vec![col(1, "id", Int), col(2, "v", declared)]),
            FormatVersion::V2,
            &[(NAME_MAPPING, mapping)],
        )
        .unwrap();
        for i in 0..2 {
            import(&fixture, vec![("id", ints(i)), ("v", stored.clone())]).await;
        }
        let files = common::live_data_files(&fixture.table()).await.unwrap();
        let result = rewrite(&fixture, "", false).await.unwrap();
        let after = common::live_data_files(&fixture.table()).await.unwrap();
        if readable {
            assert_eq!(after.len(), 1, "{what}: {result:?}");
            let rows = read_by_field_id(&fixture.table()).await.unwrap();
            assert!(!rows[0].contains("NULL"), "{what}: {rows:?}");
        } else {
            let reason = refused(result);
            assert!(reason.contains("read back as null"), "{what}: {reason}");
            assert_eq!(after, files, "{what}");
        }
    }
}

#[tokio::test]
async fn an_imported_nested_column_is_left_alone_and_the_files_beside_it_are_compacted() {
    // What PyIceberg's `add_files` leaves: no field ids, and a name mapping
    // whose nested half `iceberg` 0.11.0 does not apply.
    let mapping = r#"[{"field-id":1,"names":["id"]},{"field-id":2,"names":["s"],"fields":[
        {"field-id":3,"names":["x"]},{"field-id":4,"names":["y"]}]}]"#;
    let fields = vec![
        col(1, "id", Int),
        NestedField::optional(
            2,
            "s",
            Type::Struct(StructType::new(vec![col(3, "x", Str), col(4, "y", Str)])),
        )
        .into(),
    ];
    let fixture = TestTable::with_schema(
        schema(fields),
        FormatVersion::V2,
        &[(NAME_MAPPING, mapping)],
    )
    .unwrap();
    let arrow = iceberg::arrow::schema_to_arrow_schema(fixture.table().metadata().current_schema())
        .unwrap();
    let DataType::Struct(with_ids) = arrow.field(1).data_type().clone() else {
        panic!("a struct")
    };
    let without_ids: arrow::datatypes::Fields = with_ids
        .iter()
        .map(|f| arrow::datatypes::Field::new(f.name(), f.data_type().clone(), true))
        .collect();
    let s = |fields: &arrow::datatypes::Fields| -> ArrayRef {
        Arc::new(StructArray::new(
            fields.clone(),
            vec![strings(["X"]), strings(["Y"])],
            None,
        ))
    };

    let imported = import(&fixture, vec![("id", ints(0)), ("s", s(&without_ids))]).await;
    let reason = refused(rewrite(&fixture, "", true).await.unwrap());
    assert!(reason.contains("no field ids"), "{reason}");

    for i in 1..4 {
        fixture
            .write_columns(vec![ints(i), s(&with_ids)])
            .await
            .unwrap();
    }
    let result = rewrite(&fixture, "", false).await.unwrap();
    let OperationResult::Succeeded { detail, changes } = result else {
        panic!("{result:?}")
    };
    assert_eq!(changes.data_files_read, Some(3));
    assert!(detail.contains("no field ids"), "{detail}");
    let files = common::live_data_files(&fixture.table()).await.unwrap();
    assert_eq!(files.len(), 2);
    assert!(files.contains(&imported), "{files:?}");
}

#[tokio::test]
async fn a_struct_whose_file_orders_its_fields_differently_is_refused() {
    let with = |children| {
        schema(vec![
            col(1, "id", Int),
            NestedField::optional(2, "s", Type::Struct(StructType::new(children))).into(),
        ])
    };
    let (x, y) = (|| col(3, "x", Str), || col(4, "y", Str));
    let fixture = TestTable::with_schema(with(vec![x(), y()]), FormatVersion::V2, &[]).unwrap();
    let theirs = iceberg::arrow::schema_to_arrow_schema(&with(vec![y(), x()])).unwrap();
    let DataType::Struct(fields) = theirs.field(1).data_type().clone() else {
        panic!("a struct")
    };
    let id = theirs.field(0).clone();
    for _ in 0..2 {
        let s: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![strings(["Y"]), strings(["X"])],
            None,
        ));
        import_with_ids(
            &fixture,
            vec![(id.clone(), ints(0)), (theirs.field(1).clone(), s)],
        )
        .await;
    }
    let reason = refused(rewrite(&fixture, "", false).await.unwrap());
    assert!(reason.contains("other fields"), "{reason}");
}

async fn entries(fixture: &TestTable) -> Vec<DataFile> {
    let table = fixture.table();
    let snapshot = table.metadata().current_snapshot().unwrap().clone();
    let bytes = fixture
        .file_io
        .new_input(snapshot.manifest_list())
        .unwrap()
        .read()
        .await
        .unwrap();
    let list = ManifestList::parse_with_version(&bytes, table.metadata().format_version()).unwrap();
    let mut files = Vec::new();
    for manifest in list.entries() {
        let input = fixture.file_io.new_input(&manifest.manifest_path).unwrap();
        let manifest = Manifest::parse_avro(&input.read().await.unwrap()).unwrap();
        files.extend(
            manifest
                .entries()
                .iter()
                .filter(|e| e.is_alive())
                .map(|e| e.data_file().clone()),
        );
    }
    files
}

async fn rows_where_url_is(fixture: &TestTable, url: &str) -> usize {
    let table = fixture.table();
    let mut stream = table
        .scan()
        .with_filter(Reference::new("url").equal_to(Datum::string(url)))
        .build()
        .unwrap()
        .to_arrow()
        .await
        .unwrap();
    let mut rows = 0;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().num_rows();
    }
    rows
}

/// Two files of `(id, url)`, sorted by id into row groups that each hold one
/// prefix. parquet cuts a statistic longer than 64 bytes, and upstream then
/// leaves that row group out of the file's bound.
async fn urls(prefixes: [&str; 2]) -> TestTable {
    const ROWS: i32 = 6_000;
    let fixture = TestTable::with_schema(
        schema(vec![col(1, "id", Int), col(2, "url", Str)]),
        FormatVersion::V2,
        &[("write.parquet.row-group-size-bytes", "50000")],
    )
    .unwrap();
    for (n, prefix) in (0..).zip(prefixes) {
        let ids = n * ROWS..(n + 1) * ROWS;
        fixture
            .write_columns(vec![
                Arc::new(Int32Array::from_iter_values(ids.clone())),
                strings(ids.map(|id| format!("{prefix}/{id}"))),
            ])
            .await
            .unwrap();
    }
    fixture
}

#[tokio::test]
async fn a_long_value_is_still_found_by_a_filter_after_a_rewrite() {
    let long = "p".repeat(90);
    let (highest, lowest) = (format!("z{long}"), format!("A{long}"));
    for (what, prefixes, probe) in [
        ("upper bound", [highest.as_str(), "a"], &highest),
        ("lower bound", [lowest.as_str(), "m"], &lowest),
    ] {
        let fixture = urls(prefixes).await;
        let probe = format!("{probe}/5");
        assert_eq!(rows_where_url_is(&fixture, &probe).await, 1, "{what}");

        rewrite(&fixture, "sort = [\"id\"]", false).await.unwrap();

        let files = entries(&fixture).await;
        assert_eq!(files.len(), 1);
        assert!(
            files[0].split_offsets().unwrap().len() > 1,
            "several row groups, or the fixture shows nothing"
        );
        assert_eq!(rows_where_url_is(&fixture, &probe).await, 1, "{what}");

        // Sound, and still short: a bound is copied into every reader's plan.
        for bound in [files[0].lower_bounds(), files[0].upper_bounds()] {
            assert!(bound[&2].to_string().len() <= 20, "{:?}", bound[&2]);
        }
    }
}

#[tokio::test]
async fn rewriting_everything_reaches_a_file_no_trigger_would_select() {
    // One file without deletes: merging it with nothing would gain nothing.
    let table = || async {
        let fixture = TestTable::new().unwrap();
        let rows: Vec<(i32, &str)> = (0..4_000).map(|i| (4_000 - i, "x")).collect();
        let file = fixture.write_data_file(&rows).await.unwrap();
        fixture.append(vec![file]).await.unwrap();
        fixture
    };

    let selected = table().await;
    let result = rewrite(&selected, "sort = [\"id\"]", false).await.unwrap();
    assert!(matches!(result, OperationResult::NoOp { .. }), "{result:?}");

    let all = table().await;
    let result = rewrite(&all, "sort = [\"id\"]", true).await.unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
    let rows = common::read_all(&all.table()).await.unwrap();
    assert!(rows.is_sorted(), "the new sort order reached the file");
}

#[tokio::test]
async fn a_file_in_the_tables_own_order_says_so_and_any_other_does_not() {
    use iceberg::spec::SortDirection::Ascending;
    for (sort, claims) in [("", true), ("sort = [\"name\"]", false)] {
        let fixture = TestTable::sorted_by(vec![(1, Ascending)]).unwrap();
        for i in 0..3 {
            let file = fixture.write_data_file(&[(i, "x")]).await.unwrap();
            fixture.append(vec![file]).await.unwrap();
        }
        rewrite(&fixture, sort, false).await.unwrap();
        let order = fixture.table().metadata().default_sort_order_id();
        let files = entries(&fixture).await;
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0]
                .sort_order_id()
                .is_some_and(|id| i64::from(id) == order),
            claims,
            "{sort:?}: {:?}",
            files[0].sort_order_id()
        );
    }
}

#[tokio::test]
async fn the_reported_figures_are_those_of_the_committed_files() {
    let fixture = three_files(FormatVersion::V2, Str).await;
    let read: u64 = entries(&fixture)
        .await
        .iter()
        .map(DataFile::file_size_in_bytes)
        .sum();

    let result = rewrite(&fixture, "", false).await.unwrap();
    let OperationResult::Succeeded { changes, .. } = result else {
        panic!("{result:?}")
    };
    let written: u64 = entries(&fixture)
        .await
        .iter()
        .map(DataFile::file_size_in_bytes)
        .sum();
    assert_eq!(changes.data_files_read, Some(3));
    assert_eq!(changes.data_bytes_read, Some(read));
    assert_eq!(changes.data_files_written, Some(1));
    assert_eq!(changes.data_bytes_written, Some(written));
    // Not an operation that expires or deletes, so it does not claim zero.
    assert_eq!(changes.snapshots_expired, None);
    assert_eq!(changes.bytes_deleted, None);
}

/// A delete names its column by field id. `s.id` and `id` share a name and
/// nothing else, so a delete on the one says nothing about rows with that `id`.
/// Nor can one on a column that was dropped be matched, or left out.
#[tokio::test]
async fn an_equality_delete_on_a_nested_column_is_not_applied_to_its_namesake() {
    let nested = Type::Struct(StructType::new(vec![col(3, "id", Int)]));
    let columns = schema(vec![
        col(1, "id", Int),
        NestedField::optional(2, "s", nested).into(),
    ]);
    let cases = [(1, None), (3, Some("nested")), (7, Some("no longer has"))];
    for (field_id, refused) in cases {
        let fixture = TestTable::with_schema(columns.clone(), FormatVersion::V2, &[]).unwrap();
        for i in 0..3 {
            let arrow = iceberg::arrow::schema_to_arrow_schema(&columns).unwrap();
            let DataType::Struct(fields) = arrow.field(1).data_type() else {
                panic!("a struct")
            };
            let inner: ArrayRef = Arc::new(Int32Array::from(vec![i + 10]));
            let s = StructArray::new(fields.clone(), vec![inner], None);
            let id: ArrayRef = Arc::new(Int32Array::from(vec![i]));
            fixture.write_columns(vec![id, Arc::new(s)]).await.unwrap();
        }
        // A delete file of one column, taken from a table that has one.
        let flat = TestTable::new().unwrap();
        let delete = flat.write_equality_delete(&[1]).await.unwrap();
        let delete = iceberg::spec::DataFileBuilder::default()
            .content(delete.content_type())
            .file_path(delete.file_path().to_string())
            .file_format(delete.file_format())
            .record_count(delete.record_count())
            .file_size_in_bytes(delete.file_size_in_bytes())
            .partition(delete.partition().clone())
            .partition_spec_id(0)
            .equality_ids(Some(vec![field_id]))
            .build()
            .unwrap();
        fixture.append_deletes(vec![delete]).await.unwrap();

        let result = rewrite(&fixture, "", false).await.unwrap();
        let left = fixture.table();
        if let Some(why) = refused {
            assert!(
                matches!(&result, OperationResult::Refused { reason } if reason.contains(why)),
                "{result:?}"
            );
            assert_eq!(common::live_data_files(&left).await.unwrap().len(), 3);
        } else {
            assert!(
                matches!(result, OperationResult::Succeeded { .. }),
                "{result:?}"
            );
            assert_eq!(read_by_field_id(&left).await.unwrap().len(), 2);
        }
    }
}

/// The deletes have to fit in memory and the data does not: a group holds as
/// much data as `max_group_bytes` allows, and a few deletes.
#[tokio::test]
async fn applying_an_equality_delete_does_not_hold_the_data_in_memory() {
    const ROWS: i32 = 400_000;
    let columns = schema(vec![col(1, "id", Int), col(2, "name", Str)]);
    let fixture = TestTable::with_schema(columns, FormatVersion::V2, &[]).unwrap();
    for n in 0..2 {
        let ids = n * ROWS..(n + 1) * ROWS;
        fixture
            .write_columns(vec![
                Arc::new(Int32Array::from_iter_values(ids.clone())),
                strings(ids.map(|id| format!("a value of some length for {id}"))),
            ])
            .await
            .unwrap();
    }
    let delete = fixture.write_equality_delete(&[1, 2, 3]).await.unwrap();
    fixture.append_deletes(vec![delete]).await.unwrap();

    let result = rewrite(&fixture, "max_sort_memory = 16777216", false)
        .await
        .unwrap();
    assert!(
        matches!(result, OperationResult::Succeeded { .. }),
        "{result:?}"
    );
    let entries = entries(&fixture).await;
    let rows: u64 = entries.iter().map(|file| file.record_count()).sum();
    assert_eq!(rows, 2 * ROWS as u64 - 3);
}
