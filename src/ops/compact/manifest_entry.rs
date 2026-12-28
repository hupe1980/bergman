//! What a rewritten file's manifest entry says about it.
//!
//! The writer reports exact column bounds. This is where they become the ones
//! the table asked for, and where a file sorted by the table's own order says so.

use std::collections::HashMap;

use iceberg::metadata_columns::{
    RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_FIELD_ID_ROW_ID,
};
use iceberg::spec::{
    DataFile, DataFileBuilder, Datum, NullOrder, PrimitiveLiteral, PrimitiveType, SortDirection,
    TableMetadata, Transform,
};

use crate::error::{Error, Result};
use crate::policy::SortColumn;

const DEFAULT_MODE: &str = "write.metadata.metrics.default";
const COLUMN_MODE: &str = "write.metadata.metrics.column.";

const LINEAGE: [i32; 2] = [
    RESERVED_FIELD_ID_ROW_ID,
    RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER,
];

/// Finish the entries of files written with exact bounds.
pub(super) fn finish(
    files: Vec<DataFile>,
    metadata: &TableMetadata,
    sort: Option<&[SortColumn]>,
) -> Result<Vec<DataFile>> {
    let modes = Modes::of(metadata);
    let sort_order_id = sort.and_then(|sort| declared_order(metadata, sort));
    files
        .into_iter()
        .map(|file| {
            let mut entry = DataFileBuilder::default();
            entry
                .content(file.content_type())
                .file_path(file.file_path().to_string())
                .file_format(file.file_format())
                .partition(file.partition().clone())
                .partition_spec_id(metadata.default_partition_spec_id())
                .record_count(file.record_count())
                .file_size_in_bytes(file.file_size_in_bytes())
                .column_sizes(file.column_sizes().clone())
                .value_counts(modes.counts(file.value_counts()))
                .null_value_counts(modes.counts(file.null_value_counts()))
                .nan_value_counts(modes.counts(file.nan_value_counts()))
                .lower_bounds(modes.bounds(file.lower_bounds(), lower))
                .upper_bounds(modes.bounds(file.upper_bounds(), upper))
                .key_metadata(file.key_metadata().map(<[u8]>::to_vec))
                .split_offsets(file.split_offsets().map(<[i64]>::to_vec))
                .first_row_id(file.first_row_id());
            if let Some(id) = sort_order_id {
                entry.sort_order_id(id);
            }
            entry
                .build()
                .map_err(|e| Error::metadata(file.file_path(), e.to_string()))
        })
        .collect()
}

/// How much a manifest entry says about one column: Iceberg's metrics modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    None,
    Counts,
    Truncate(usize),
    Full,
}

impl Mode {
    /// Iceberg's own default.
    const DEFAULT: Self = Self::Truncate(16);

    fn parse(raw: &str) -> Option<Self> {
        let raw = raw.trim().to_ascii_lowercase();
        match raw.as_str() {
            "none" => Some(Self::None),
            "counts" => Some(Self::Counts),
            "full" => Some(Self::Full),
            _ => raw
                .strip_prefix("truncate(")?
                .strip_suffix(')')?
                .trim()
                .parse()
                .ok()
                .filter(|n| *n > 0)
                .map(Self::Truncate),
        }
    }
}

/// The metrics mode of every column that departs from the default.
struct Modes {
    default: Mode,
    columns: HashMap<i32, Mode>,
}

impl Modes {
    /// A mode that does not parse is ignored, like every other malformed
    /// `write.*` property a rewrite meets.
    fn of(metadata: &TableMetadata) -> Self {
        let properties = metadata.properties();
        let default = properties
            .get(DEFAULT_MODE)
            .and_then(|raw| Mode::parse(raw))
            .unwrap_or(Mode::DEFAULT);

        let mut columns = HashMap::new();
        // Readers prune on the sort columns, so as in Iceberg's Java writer a
        // table-wide mode that would drop their bounds does not apply to them.
        if matches!(default, Mode::None | Mode::Counts) {
            for field in &metadata.default_sort_order().fields {
                columns.insert(field.source_id, Mode::DEFAULT);
            }
        }
        for (key, raw) in properties {
            if let Some(name) = key.strip_prefix(COLUMN_MODE)
                && let Some(id) = metadata.current_schema().field_id_by_name(name)
                && let Some(mode) = Mode::parse(raw)
            {
                columns.insert(id, mode);
            }
        }
        Self { default, columns }
    }

    fn mode(&self, id: i32) -> Mode {
        self.columns.get(&id).copied().unwrap_or(self.default)
    }

    fn counts(&self, counts: &HashMap<i32, u64>) -> HashMap<i32, u64> {
        counts
            .iter()
            // The lineage columns are Bergman's and not the table's to switch
            // off: their counts are how the snapshot producer knows that a file
            // carries them.
            .filter(|(id, _)| self.mode(**id) != Mode::None || LINEAGE.contains(id))
            .map(|(id, n)| (*id, *n))
            .collect()
    }

    fn bounds(
        &self,
        bounds: &HashMap<i32, Datum>,
        shorten: fn(&Datum, usize) -> Option<Datum>,
    ) -> HashMap<i32, Datum> {
        bounds
            .iter()
            .filter_map(|(id, bound)| {
                let bound = match self.mode(*id) {
                    Mode::None | Mode::Counts => return None,
                    Mode::Full => bound.clone(),
                    Mode::Truncate(n) => shorten(bound, n)?,
                };
                Some((*id, bound))
            })
            .collect()
    }
}

/// A prefix sorts before everything that starts with it, so a lower bound may
/// simply be cut.
fn lower(bound: &Datum, n: usize) -> Option<Datum> {
    Some(match (bound.data_type(), bound.literal()) {
        (PrimitiveType::String, PrimitiveLiteral::String(s)) => {
            Datum::string(s.chars().take(n).collect::<String>())
        }
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(b)) => {
            Datum::binary(b.iter().copied().take(n))
        }
        _ => bound.clone(),
    })
}

/// An upper bound that is cut must be rounded up, or it falls below the values
/// it was cut from. `None` when nothing of that length is greater.
fn upper(bound: &Datum, n: usize) -> Option<Datum> {
    match (bound.data_type(), bound.literal()) {
        (PrimitiveType::String, PrimitiveLiteral::String(s)) if s.chars().count() > n => {
            let mut chars: Vec<char> = s.chars().take(n).collect();
            while let Some(last) = chars.pop() {
                // Stepping over the surrogates, which are not characters.
                if let Some(next) = (last..=char::MAX).nth(1) {
                    chars.push(next);
                    return Some(Datum::string(chars.into_iter().collect::<String>()));
                }
            }
            None
        }
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(b)) if b.len() > n => {
            let mut bytes = b[..n].to_vec();
            while let Some(last) = bytes.pop() {
                if let Some(next) = last.checked_add(1) {
                    bytes.push(next);
                    return Some(Datum::binary(bytes));
                }
            }
            None
        }
        _ => Some(bound.clone()),
    }
}

/// The table's sort order id, when `sort` is that order in full.
///
/// A reader that trusts the id skips its own sort, so an order reproduced only
/// in part — a transform Bergman cannot sort by, a policy that asked for other
/// columns — must not claim it.
fn declared_order(metadata: &TableMetadata, sort: &[SortColumn]) -> Option<i32> {
    let order = metadata.default_sort_order();
    let schema = metadata.current_schema();
    let same = !order.fields.is_empty()
        && order.fields.len() == sort.len()
        && order.fields.iter().zip(sort).all(|(field, column)| {
            field.transform == Transform::Identity
                && schema.name_by_field_id(field.source_id) == Some(column.name.as_str())
                && (field.direction == SortDirection::Descending) == column.descending
                && (field.null_order == NullOrder::First) == column.nulls_first
        });
    same.then(|| i32::try_from(order.order_id).ok()).flatten()
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{
        FormatVersion, NestedField, Schema, SortField, SortOrder, TableMetadataBuilder, Type,
        UnboundPartitionSpec,
    };

    use super::*;

    fn metadata(properties: &[(&str, &str)], transform: Transform) -> TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "url", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "ua", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let order = SortOrder::builder()
            .with_order_id(1)
            .with_fields(vec![SortField {
                source_id: 2,
                transform,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }])
            .build(&schema)
            .unwrap();
        TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            order,
            "file:///tmp/t".into(),
            FormatVersion::V2,
            properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn a_shortened_bound_still_contains_the_value_it_was_cut_from() {
        for value in [
            "abcdef",
            "ab\u{d7ff}xyz",
            "ab\u{10ffff}xyz",
            "żółć-gęś",
            "ab",
        ] {
            let bound = Datum::string(value);
            assert!(lower(&bound, 3).unwrap() <= bound, "{value:?}");
            assert!(upper(&bound, 3).unwrap() >= bound, "{value:?}");
        }
        let bytes = Datum::binary([1u8, 0xff, 0xff, 7]);
        assert!(lower(&bytes, 3).unwrap() <= bytes);
        assert!(upper(&bytes, 3).unwrap() >= bytes);
    }

    #[test]
    fn a_bound_with_nothing_above_it_is_left_out() {
        assert_eq!(upper(&Datum::string("\u{10ffff}".repeat(5)), 3), None);
        assert_eq!(upper(&Datum::binary([0xffu8; 5]), 3), None);
    }

    #[test]
    fn the_tables_metrics_modes_decide_what_is_recorded() {
        let modes = Modes::of(&metadata(
            &[
                ("write.metadata.metrics.default", "counts"),
                ("write.metadata.metrics.column.ua", "full"),
                ("write.metadata.metrics.column.id", "truncate(oops)"),
            ],
            Transform::Identity,
        ));
        assert_eq!(modes.mode(1), Mode::Counts, "a malformed mode is ignored");
        assert_eq!(
            modes.mode(2),
            Mode::DEFAULT,
            "a sort column keeps its bounds"
        );
        assert_eq!(modes.mode(3), Mode::Full);

        let bound = HashMap::from([
            (1, Datum::long(7)),
            (2, Datum::string("0123456789abcdefXYZ")),
            (3, Datum::string("0123456789abcdefXYZ")),
        ]);
        let kept = modes.bounds(&bound, upper);
        assert_eq!(kept.get(&1), None);
        assert_eq!(kept[&2], Datum::string("0123456789abcdeg"));
        assert_eq!(kept[&3], bound[&3]);
    }

    #[test]
    fn a_file_claims_the_tables_sort_order_only_when_it_has_all_of_it() {
        let by_url = [SortColumn::ascending("url")];
        let identity = metadata(&[], Transform::Identity);
        assert_eq!(declared_order(&identity, &by_url), Some(1));
        assert_eq!(
            declared_order(&identity, &[SortColumn::ascending("id")]),
            None
        );
        // The policy layer cuts the order at a transform it cannot sort by.
        let bucketed = metadata(&[], Transform::Bucket(8));
        assert_eq!(declared_order(&bucketed, &by_url), None);
    }
}
