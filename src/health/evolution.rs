//! Whether a table's schema history lets a rewrite read its files correctly.
//!
//! A rewrite reads every file under the table's **current** schema and writes it
//! back under the same one. Upstream's reader resolves top-level columns by
//! field id, which is what makes an added, dropped, renamed or reordered column
//! safe. `iceberg` 0.11.0 resolves four shapes some other way, and each returns
//! wrong values rather than an error:
//!
//! - **A nested field renamed, moved or replaced.** Struct children are matched
//!   by position or by name, never by id.
//! - **A rename together with a reorder.** Columns whose types line up are
//!   relabelled in place.
//! - **A promotion it does not know**, `date` to `timestamp` among them. The
//!   column is treated as absent and reads as null.
//! - **No column in common.** The file's old columns are taken for the new ones
//!   when their names and types match.
//!
//! The file's own schema is not in its manifest entry, so the question is asked
//! of every schema the table's metadata still carries.

use iceberg::spec::{NestedFieldRef, PrimitiveType, Schema, TableMetadata, Type};

/// Why this table's files cannot be rewritten under its current schema, if they
/// cannot.
pub fn schema_hazard(metadata: &TableMetadata) -> Option<String> {
    let current = metadata.current_schema();
    metadata
        .schemas_iter()
        .filter(|old| old.schema_id() != current.schema_id())
        .find_map(|old| {
            hazard_between(old, current).map(|what| {
                format!(
                    "between schema {} and the current schema {}, {what}; a file written \
                     under the old one could be read back with wrong values",
                    old.schema_id(),
                    current.schema_id()
                )
            })
        })
}

fn hazard_between(old: &Schema, new: &Schema) -> Option<String> {
    let old_fields = old.as_struct().fields();
    let new_fields = new.as_struct().fields();

    let shared: Vec<(&NestedFieldRef, &NestedFieldRef)> = new_fields
        .iter()
        .filter_map(|n| old_fields.iter().find(|o| o.id == n.id).map(|o| (o, n)))
        .collect();

    if shared.is_empty() && !old_fields.is_empty() {
        return Some("every column was replaced".into());
    }

    for (o, n) in &shared {
        match (o.field_type.as_ref(), n.field_type.as_ref()) {
            (Type::Primitive(from), Type::Primitive(to)) => {
                if !promotes(from, to) {
                    return Some(format!("column {:?} changed from {from} to {to}", n.name));
                }
            }
            (from, to) if !same_shape(from, to) => {
                return Some(format!("nested column {:?} changed shape", n.name));
            }
            _ => {}
        }
    }

    let renamed = shared.iter().find(|(o, n)| o.name != n.name);
    let in_old_order: Vec<i32> = old_fields
        .iter()
        .map(|o| o.id)
        .filter(|id| shared.iter().any(|(o, _)| o.id == *id))
        .collect();
    let reordered = !shared.iter().map(|(_, n)| n.id).eq(in_old_order);
    match renamed {
        Some((o, n)) if reordered => Some(format!(
            "columns were reordered and {:?} was renamed to {:?}",
            o.name, n.name
        )),
        _ => None,
    }
}

/// Whether a nested column written as `old` reads back correctly as `new`, or
/// not at all.
///
/// Dropped children are projected away by id, and an added child fails the read,
/// which costs that file its rewrite and nothing else. A child that was renamed,
/// moved or replaced outright is the one that comes back wrong.
fn same_shape(old: &Type, new: &Type) -> bool {
    let same_field = |o: &NestedFieldRef, n: &NestedFieldRef| {
        o.id == n.id && same_shape(&o.field_type, &n.field_type)
    };
    match (old, new) {
        (Type::Struct(old), Type::Struct(new)) => {
            let kept: Vec<_> = old
                .fields()
                .iter()
                .filter(|o| new.fields().iter().any(|n| n.id == o.id))
                .collect();
            let wanted: Vec<_> = new
                .fields()
                .iter()
                .filter(|n| old.fields().iter().any(|o| n.id == o.id))
                .collect();
            !kept.is_empty()
                && kept
                    .iter()
                    .zip(&wanted)
                    .all(|(o, n)| o.name == n.name && same_field(o, n))
        }
        (Type::List(old), Type::List(new)) => same_field(&old.element_field, &new.element_field),
        (Type::Map(old), Type::Map(new)) => {
            same_field(&old.key_field, &new.key_field)
                && same_field(&old.value_field, &new.value_field)
        }
        (Type::Primitive(old), Type::Primitive(new)) => promotes(old, new),
        (old, new) => old == new,
    }
}

/// The promotions upstream's reader applies.
fn promotes(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    use PrimitiveType::{Decimal, Double, Float, Int, Long};
    match (from, to) {
        (Int, Long) | (Float, Double) => true,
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

#[cfg(test)]
mod tests {
    use iceberg::spec::{NestedField, StructType};

    use super::*;

    fn schema(fields: Vec<NestedField>) -> Schema {
        Schema::builder()
            .with_fields(fields.into_iter().map(Into::into))
            .build()
            .unwrap()
    }

    fn col(id: i32, name: &str, t: PrimitiveType) -> NestedField {
        NestedField::optional(id, name, Type::Primitive(t))
    }

    fn nested(id: i32, name: &str, children: Vec<NestedField>) -> NestedField {
        NestedField::optional(
            id,
            name,
            Type::Struct(StructType::new(
                children.into_iter().map(Into::into).collect(),
            )),
        )
    }

    use PrimitiveType::{Date, Int, Long, String as Str, Timestamp};

    #[test]
    fn changes_the_reader_resolves_by_id_are_no_hazard() {
        let old = schema(vec![col(1, "id", Int), col(2, "b", Str), col(3, "c", Str)]);
        for (what, new) in [
            ("drop", vec![col(1, "id", Int), col(3, "c", Str)]),
            (
                "reorder",
                vec![col(3, "c", Str), col(1, "id", Int), col(2, "b", Str)],
            ),
            (
                "rename",
                vec![col(1, "id", Int), col(2, "bb", Str), col(3, "c", Str)],
            ),
            ("promote", vec![col(1, "id", Long), col(2, "b", Str)]),
            ("drop and add", vec![col(1, "id", Int), col(4, "b", Str)]),
        ] {
            assert_eq!(hazard_between(&old, &schema(new)), None, "{what}");
        }
    }

    #[test]
    fn changes_the_reader_gets_wrong_are_named() {
        let old = schema(vec![col(1, "id", Date), col(2, "b", Str), col(3, "c", Str)]);
        for (needle, new) in [
            (
                "renamed",
                vec![col(1, "id", Date), col(3, "x", Str), col(2, "b", Str)],
            ),
            ("changed from date", vec![col(1, "id", Timestamp)]),
            ("replaced", vec![col(9, "b", Str)]),
        ] {
            let hazard = hazard_between(&old, &schema(new)).expect(needle);
            assert!(hazard.contains(needle), "{hazard}");
        }
    }

    #[test]
    fn a_nested_child_may_come_or_go_and_may_not_move_or_change_its_name() {
        let children = || vec![col(3, "x", Str), col(4, "y", Str)];
        let old = schema(vec![col(1, "id", Int), nested(2, "s", children())]);

        let same = schema(vec![
            nested(2, "s", vec![col(3, "x", Str), col(6, "z", Str)]),
            col(1, "id", Int),
            col(5, "n", Str),
        ]);
        assert_eq!(hazard_between(&old, &same), None);

        for children in [
            vec![col(4, "y", Str), col(3, "x", Str)],
            vec![col(3, "renamed", Str), col(4, "y", Str)],
            vec![col(7, "x", Str)],
        ] {
            let new = schema(vec![col(1, "id", Int), nested(2, "s", children)]);
            assert!(
                hazard_between(&old, &new)
                    .unwrap()
                    .contains("changed shape")
            );
        }
    }
}
