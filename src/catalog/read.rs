//! The one way this crate reads a table's manifest lists and manifests.
//!
//! Every walk — health analysis, reachability, snapshot production — goes
//! through upstream's own readers on [`Table`], never through a parse of bytes
//! fetched by hand. Those readers are what decrypt an encrypted list or
//! manifest, and what apply manifest inheritance, including the v3 row-lineage
//! rule that gives each live data entry its `first_row_id`. A second read path
//! would be a second implementation of both, and the two would disagree on
//! exactly the tables where getting it wrong is silent.
//!
//! The error split is preserved: a failure to *fetch* is
//! [`Error::Storage`] and retryable, while bytes that do not parse are
//! [`Error::Metadata`] and are not — a corrupt manifest does not become readable
//! on the next attempt. The split reads upstream's [`iceberg::ErrorKind`],
//! never the message text.

use std::collections::HashMap;

use iceberg::ErrorKind;
use iceberg::spec::{
    FormatVersion, Manifest, ManifestFile, ManifestList, SnapshotRef, SnapshotReference,
};
use iceberg::table::Table;

use crate::error::{Error, Result};

/// Load one snapshot's manifest list.
pub(crate) async fn manifest_list(table: &Table, snapshot: &SnapshotRef) -> Result<ManifestList> {
    table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .map_err(|e| {
            classify(
                &table.identifier().to_string(),
                "unreadable manifest list",
                e,
            )
        })
}

/// Load one manifest, with every inherited field applied.
pub(crate) async fn manifest(table: &Table, manifest_file: &ManifestFile) -> Result<Manifest> {
    table
        .manifest_reader()
        .read(manifest_file)
        .await
        .map_err(|e| classify(&table.identifier().to_string(), "unreadable manifest", e))
}

/// Every branch and tag of the table, with the retention each one carries.
///
/// `TableMetadata` has no accessor for them, and its JSON form is the specified
/// document, so they are taken from there. Format v1 is the exception: `iceberg`
/// 0.11.0 drops a v1 table's references when it loads one, although the spec
/// allows them, so for v1 the document itself is read.
///
/// A reference that cannot be read is an error and never an absence. Without it
/// a commit would erase the retention configured on `main`, and an expiration
/// would take a tagged snapshot.
pub(crate) async fn refs(table: &Table) -> Result<HashMap<String, SnapshotReference>> {
    #[derive(serde::Deserialize)]
    struct Document {
        #[serde(default)]
        refs: Option<HashMap<String, SnapshotReference>>,
    }

    let unreadable = |why: String| {
        Error::metadata(
            table.identifier().to_string(),
            format!("the table's branches and tags could not be read: {why}"),
        )
    };
    let document: Document = if table.metadata().format_version() == FormatVersion::V1 {
        let location = table
            .metadata_location()
            .ok_or_else(|| unreadable("the catalog gave no metadata location".into()))?;
        let bytes = table
            .file_io()
            .new_input(location)
            .map_err(|e| Error::Storage(Box::new(e)))?
            .read()
            .await
            .map_err(|e| Error::Storage(Box::new(e)))?;
        if bytes.starts_with(&[0x1f, 0x8b]) {
            serde_json::from_reader(flate2::read::MultiGzDecoder::new(bytes.as_ref()))
        } else {
            serde_json::from_slice(&bytes)
        }
    } else {
        serde_json::to_value(table.metadata()).and_then(serde_json::from_value)
    }
    .map_err(|e| unreadable(e.to_string()))?;
    Ok(document.refs.unwrap_or_default())
}

fn classify(table: &str, what: &str, e: iceberg::Error) -> Error {
    match e.kind() {
        ErrorKind::DataInvalid => Error::metadata(table, format!("{what}: {e}")),
        _ => Error::Storage(Box::new(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_that_do_not_parse_are_metadata_and_a_failed_fetch_is_storage() {
        // The retry decision rides on this split: a storage error is retried
        // on the next cycle, a metadata error is reported and left alone.
        let parse = classify(
            "db.t",
            "unreadable manifest",
            iceberg::Error::new(ErrorKind::DataInvalid, "bad avro"),
        );
        assert!(matches!(parse, Error::Metadata { .. }), "{parse:?}");

        let fetch = classify(
            "db.t",
            "unreadable manifest",
            iceberg::Error::new(ErrorKind::Unexpected, "connection reset"),
        );
        assert!(matches!(fetch, Error::Storage(_)), "{fetch:?}");
    }
}
