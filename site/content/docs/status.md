+++
title = "Status"
description = "What Bergman supports: Iceberg format v1, v2 and v3, REST catalogs, the four maintenance operations, and every kind of table it refuses, with the reason."
weight = 2

[extra]
seo_title = "Supported Iceberg formats, catalogs and limits"
+++
Bergman is pre-1.0, built on `iceberg-rust` 0.11.0, and needs Rust 1.95 to build.

| Operation | Built on |
|---|---|
| Table health analysis | Manifest metadata only; no data file is opened |
| Snapshot expiration | Upstream `ExpireSnapshotsAction` |
| Expiration file cleanup | Bergman — upstream leaves physical cleanup to a higher layer |
| Orphan-file removal | Bergman's object-store layer — `FileIO` has no `list` |
| Manifest rewrite | Bergman's commit layer |
| Compaction | Upstream's scan and writers, DataFusion, Bergman's commit layer |

Format v3 is maintained like any other format: compaction, manifest rewriting
and dangling-delete removal all run, row lineage is written physically, and
deletion vectors are applied — see [Compaction](@/docs/compaction.md#format-v3).

## What it refuses {#limits}

Each refusal is named per table and per operation in `bergman plan` and in the
run report, so a table whose maintenance can never apply does not read as
healthy.

| Refused | Why |
|---|---|
| **Encrypted tables** (`encryption.key-id`) | Manifests and manifest lists are encrypted, and Bergman holds no key-management client. Snapshot expiration still runs; it needs no manifest |
| **Anything but Parquet** | Checked per table *and* per file, since a table can hold files in a format other than the one it writes |
| **Rewriting across a partition-spec change** | Output is written under the current spec; replacing files partitioned differently would mis-file every row |
| **A data file whose columns `iceberg` 0.11.0 would misread** | A type it cannot convert reads as null, a renamed nested field takes another's values. That file is left as it is and the rest of the table is compacted; [which files](@/docs/compaction.md#schema-changes) |
| **Expiring or deleting where the table sets `gc.enabled = false`** | Another table may use the same files. Snapshot expiration and orphan removal are refused; compaction and manifest rewriting run |
| **Retention that cannot be parsed** | A malformed `history.expire.*` property, or a Polaris policy Bergman cannot apply. The operation is off, never run with a default |
| **A v3 table with a partition name Avro cannot carry** | `iceberg` 0.11.0 fails on or misreads its manifests. Snapshot expiration still runs |
| **Equality deletes under an all-`void` partition spec**, once the table has another spec | They apply to the whole table and `iceberg` 0.11.0 applies them to part of it, so a rewrite would bring deleted rows back |
| **Any branch but `main`** | A commit moving `main` to a snapshot descending from something else is not maintenance |
| **A v3 data file without lineage columns** | The snapshot producer refuses an added v3 file lacking `_row_id` and `_last_updated_sequence_number`, naming the file |

A refusal is never a partial result. Every manifest walk is all-or-nothing, so
nothing is deleted on the strength of a table only partly read.

Bergman does not support catalogs other than REST, Z-order or Hilbert
clustering, rewriting into a different partition spec, OpenTelemetry export
(the library emits `tracing`), a NATS or Kafka client (notifications arrive over
HTTP — see [Operating](@/docs/operating.md#reacting-to-commits)), or any query
API.

Compaction throughput is not measured.

Scale out by running replicas with disjoint `[[rules]]` or disjoint catalog
`namespaces`; optimistic commits make overlap safe.

## Checked against another engine {#cross-engine}

`just cross-engine` is the check whose reader shares no code with Bergman's
writer. It needs `uv` and is opt-in, outside `just ci`:

- PyIceberg 0.12.0 writes v2 tables — unpartitioned, identity- and
  bucket-partitioned, each with a copy-on-write delete. Bergman compacts them
  and rewrites their manifests; PyIceberg reads back exactly the rows it wrote.
- PyIceberg reads a v3 table Bergman compacted, with deletion vectors applied
  and lineage written physically.

PyIceberg 0.12.0 cannot write v3 or read `_row_id`, so row lineage is verified
with `iceberg-rust`'s reader in the regular suite.

## Where the seam falls

Bergman's [commit layer](@/docs/architecture.md#commit-layer) carries the commits
Bergman *authors*: compaction,
dangling-delete removal, manifest rewriting. **Snapshot expiration is upstream's
action** and commits through `iceberg::Catalog`, so:

- Expiration's commits carry no `X-Request-Id` and sit outside the
  [audit join](@/docs/rustberg.md#joined-audit-trails). The catalog still
  authorizes and audits them under the same principal.
- The catalog client authenticates through Bergman's token source — the same
  one the commit client uses. See [Credentials](@/docs/operating.md#credentials).
