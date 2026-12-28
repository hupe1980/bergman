# Changelog

Notable changes to Bergman. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Bergman is pre-1.0: **breaking changes land in minor versions**, each with a migration note.

## [0.8.0] — 2026-12-28

**Upgrade if anything else writes to the tables you compact.** A snapshot written by 0.7.0 or earlier
did not record which files it removed. A Java writer (Spark, Flink) checks exactly that record before it
commits merge-on-read deletes against files it read earlier. Without it, a `DELETE`, `UPDATE` or `MERGE`
running while Bergman compacted could commit against a file the table no longer had, and the rows it
deleted stayed in the table. Rewriting does not remove them; repeat the statement if you suspect one was lost.

### Breaking

- **S3 buckets are addressed as virtual hosts** when orphan removal lists them, as every other operation
  already did. Set `"s3.path-style-access" = "true"` for MinIO and other S3-compatible stores, if it is
  not set yet.
- **The daemon evaluates the interval tables as soon as it starts**, not one interval later. An interval
  of zero is refused.
- **`/events` answers `400` for a catalog that is not configured** and `503` when 10,000 tables are
  waiting or the daemon is stopping. Both were `202` before. An empty token is refused.
- **`bergman policy lint` makes every check `run` makes at startup.** A schedule that never occurs
  (`0 0 30 2 *`), a `max_input_files` below 2 and an empty `token_env` value are errors, and a rule that
  names no configured catalog is a warning.
- **Expiring a format v1 table that has tags, other branches or a branch retention is refused**, because
  `iceberg` 0.11.0 drops them when it loads the table. Upgrade the table to v2.
- Orphan removal is refused when another table has the same location.
- JSON: a cycle in `/status` carries `summary` and `outside_window` instead of `error`; a report gains
  `outside_window`; `policy lint` gains `warnings`; `daemon --format json` prints one line per cycle.
- Compaction writes no deletion record to the audit log any more. It deletes nothing: the files it
  replaced stay until their snapshots expire.
- Library: `plan`, `plan_due`, `plan_tables` and `run` return their value instead of a `Result`;
  `Cycle.report` replaces `Cycle.outcome`; `ops::expire::run` takes only the environment and the settings;
  `SnapshotProducer::new` takes the table and the I/O concurrency; `OpEnv` gains `deadline`;
  `SnapshotHealth` gains `refs`; `obs::serve` takes a bound listener (`obs::listen`) and an
  `EventEndpoint`; `EventToken::new` returns a `Result`. `ReachableSet`'s fields are private.
  `BranchRetention`, `EffectiveCompaction::is_eligible`, `PartitionHealth::large_file_count` and
  `equality_delete_record_count` are gone.

A 0.7.0 `bergman.toml` parses unchanged unless it holds one of the settings refused above.

### Added

- **Every commit carries the run id**, snapshot expiration included, so a catalog's audit log joins
  Bergman's completely.
- `bergman_unexamined` and `bergman_last_cycle_timestamp_seconds`, for alerting on a daemon that sees too
  little or has stopped. Duration buckets reach two hours.
- A run or cycle that finds the maintenance window shut says so, and names the tables left waiting.
- A problem that stopped an orphan scan is repeated as a note until the next scan, and a policy warning is
  a note on the plan rather than a log line.
- Orphan removal reads every storage property the other operations read: assumed roles, anonymous access,
  and all Google Cloud Storage and Azure settings, sovereign clouds included.
- `bergman status --daemon` takes `host:port`. Commands that take a table accept `\.` for a dot in a name.
- `Bergman::catalogs`.

### Fixed

- **Each operation of a run works on the table as the one before left it**
  ([#13](https://github.com/hupe1980/bergman/issues/13)). Expiring after compacting could leave files
  behind and report too few snapshots, and orphan removal after expiring failed.
- **Equality deletes are applied in one pass over the data**, however many delete files a group has. What
  is held in memory is the delete keys, each once; before, it could be the data. A group whose keys do not
  fit into `max_sort_memory` fails and says so. A delete on a nested or dropped column is refused by name.
- A table whose partition fields are all `void` is compacted. A position delete for a file that is gone
  is retired.
- A partition that still receives deletes has not settled.
- `operation_timeout` no longer hides what a compaction had committed: the groups that finished are
  reported.
- A commit that ends in a conflict or a `503` after a retry is looked up in the table before it is
  reported as lost.
- A manifest rewrite no longer repeats itself on a table it cannot improve, and its snapshot carries the
  table's totals.
- Row groups default to 128 MiB, as in Iceberg.
- Events are kept while the maintenance window is shut, and a burst of events for one table waits once. A
  window that lies wholly inside the hour a clock change skips is passed over.
- Tables that were dropped or renamed no longer count as living in another table's location.
- `bergman why` and `policy explain` refuse a table outside the configured `namespaces`.
- A mistyped `--log` filter is an error, and a closed pipe (`bergman plan | head`) ends quietly.
- `header.*` properties are not sent to an OAuth2 server on another host.
- Counts of one read as such: `1 table, 1 operation succeeded`.

## [0.7.0] — 2026-12-27

**Upgrade if you compact tables holding imported files, or remove orphans from tables that share
files.** Two kinds of silent damage were possible in 0.6.0 and earlier:

- **Imported files, compacted** ([#9](https://github.com/hupe1980/bergman/issues/9)). A file added
  with `add_files`, or written before a type was changed, could lose whole columns: a struct or list
  in a file without field ids, and a type `iceberg` 0.11.0 does not convert (`binary` where the table
  says `string`, `date` where it says `timestamp`), were rewritten as **null**, and the run reported
  success. Renamed columns could exchange values. To check a table, compare the null counts of such
  columns in the current snapshot with those of the snapshot before the compaction. Rewriting does not
  bring values back: roll the table back while that snapshot is retained, then compact again.
- **`gc.enabled = false`** ([#10](https://github.com/hupe1980/bergman/issues/10)). Orphan removal
  deleted files of tables that forbid it, usually because a clone or a migrated table reads the same
  files. It is refused now, and `plan` says so for expiration too.

**Also check your schedules.** Weekday numbers now mean what `crontab` says: `0 3 * * 1` runs on
Monday. It ran on Sunday before.

### Breaking

- **A rule's `schedule` replaces `--interval`** for the tables it governs, and `[defaults].schedule`
  does so for every table whose rule states none. Before, those tables ran on both. A schedule that
  restricts both the day of the month and the weekday is refused.
- **A retention setting Bergman cannot use turns the operation off** instead of falling back to a
  default: a malformed `history.expire.*` table property, and a Polaris policy that does not parse, is
  out of range, or occurs twice.
- **The byte budget is spent partition by partition**, so a table larger than the budget is compacted
  over several cycles rather than never.
- **A table or namespace that cannot be examined no longer ends the run.** It is listed under
  `unexamined`, everything else is maintained, and `run` and `status` exit `2`.
- JSON: `inspect` prints `{tables, unexamined}`; `policy explain` prints `{table, decision, unread}`;
  plans, reports and `/status` gain `unexamined`; an operation lists its partitions under `targets`,
  each with its files and bytes.
- Library: `Bergman::inspect` returns `Inspection` and does not fail; `inspect_matching` returns
  `Result<Inspection>`; `explain` returns `PolicyExplanation`; `MaintenanceObserver::deleting_files`
  returns `Result<()>`, and an error stops the deletion; `Policy::cadence` and `Policy::cadences`
  replace `Policy::schedules`; `sched::Trigger` is `Timer` or `Event`, and `Timetable` replaces
  `TriggerSet`; `Error` gains `CommitUnknown`; `UneventfulReason::Failed` and
  `TableHealth::schema_hazard` are gone; `RestCommitter::connect` takes the catalog's properties.

To migrate a `bergman.toml`: check weekday numbers, and give a rule no `schedule` if its tables should
follow `--interval`. Nothing else changes in the file.

### Added

- **Streaming sinks keep their place.** Flink and Kafka Connect find their last commit by walking the
  snapshots back from the head. Bergman repeats that entry on the snapshots it adds, so maintaining a
  table while its sink is idle, and expiring what is behind, no longer makes a restored job commit twice.
- Orphan removal skips hidden paths (`_temporary`, `.hive-staging`) as Iceberg's own does, and stops
  when the metadata names a listed file under another bucket or scheme. There are ten checks now.
- `header.*` catalog properties reach every request, commits and policy reads included; `audience` and
  `resource` are sent with an OAuth2 credential.
- Orphan removal and cleanup use the credentials the catalog vends for the table.

### Fixed

- **Each input file is checked against the table's schema before it is read**, from its own footer. One
  that would be read back wrongly is left as it is, by name, and the rest of the partition is compacted.
  A whole table is no longer refused for a schema in its history.
- Compaction, manifest rewriting and orphan removal are refused on two kinds of table whose metadata
  `iceberg` 0.11.0 misreads: a v3 table whose partition names Avro cannot carry, and one with equality
  deletes under an all-`void` partition spec beside another spec.
- **A commit whose answer is lost is looked up in the table** and reported as what it was. It was
  reported as failed even when it had been applied.
- **Nothing is deleted when the audit record cannot be written.**
- A nested table is found at any depth below the location, whatever its metadata directory is called.
- `/events` compares the whole token; before, a token whose length differed by a multiple of 256 and
  agreed on the shared part was accepted. Binary CloudEvents with percent-encoded names are understood.
- A maintenance window that starts in the hour a clock change skips still opens.
- A token whose lifetime the server does not state is renewed after five minutes rather than never.
- `header.*` and `connection-string` properties are redacted in `Debug`.

## [0.6.0] — 2026-12-24

**Upgrade if you compact.** Two defects in 0.5.0 and earlier could make compaction lose or hide data
without an error. Check the tables you have compacted:

- **Schema changed, then compacted.** If columns were dropped or reordered and the table was compacted
  before anything else wrote to it, values of two columns of the same type may have been exchanged.
  Rewriting does not undo that. Roll the table back to the snapshot before that compaction while it is
  retained, and compact again.
- **Strings or binary values longer than 64 bytes.** A filter on such a column may miss rows. The data
  is intact: `bergman run --table <table> --only compact --rewrite-all` writes the files again with
  correct bounds.

**Breaking:** `OperationResult::Succeeded` gains `changes`. A compaction in which no group could be
rewritten is `Conflicted`, `Refused` or `Failed` instead of `NoOp`, so `bergman run` can exit `2` where
it exited `0`; an orphan removal that could delete nothing it tried to is `Failed`. `PlanContext` and
`Operation` gain `rewrite_all`, `TableHealth` gains `schema_hazard`, `UneventfulReason` gains
`Settling`. `ops::delete` takes `Doomed` (path and size) instead of a path, and the `ReachableSet` maps
carry sizes. `obs::DeletionLabels` is now `WorkLabels`. A 0.5.0 `bergman.toml` parses unchanged.

### Added

- **`bergman why <table>`** (`Bergman::why`) shows, for every operation, each measurement beside the
  threshold it was held against and the layer that set it. `bergman plan` names tables whose
  compaction keeps waiting because they are still being written.
- **`--rewrite-all`** on `plan` and `run` (`Bergman::plan_rewriting_all`) rewrites every settled file
  of the tables `--table` names, to apply a new sort order or codec, or to replace wrong metadata.
- **What maintenance did, as numbers**: files and bytes read, written and deleted, delete files
  retired, manifests merged and snapshots expired, in the run report, the audit log and `/metrics`.
- **A Grafana dashboard**, `packaging/grafana/bergman.json`.
- `write.metadata.metrics.default` and `write.metadata.metrics.column.*` are honoured.
- A file sorted by the table's declared order records its `sort_order_id`.

### Fixed

- **Compaction after a schema change could write values into the wrong column**
  ([#5](https://github.com/hupe1980/bergman/issues/5)). Files are read under the current schema and
  field ids are compared before anything is written. Changes `iceberg` 0.11.0 reads back wrongly are
  refused by name.
- **Column bounds could exclude values the file holds**
  ([#6](https://github.com/hupe1980/bergman/issues/6)), which hid rows from filtered reads.
- Compaction after a column was added or widened failed on every group and reported a no-op.
- Orphan removal reported the size of everything it found as deleted, including what it had kept.
- A namespace's first failure is an increase in `bergman_operations_total` rather than a new series,
  which `increase()` cannot see.
- The PromQL examples in the operating guide named metrics without their `_total` suffix.

### Security

- `serde_json` 1.0.157 (RUSTSEC-2026-0649, -0650, -0659), `url` 2.5.9 (RUSTSEC-2026-0592) and
  `parquet` 58.4.2 (RUSTSEC-2026-0595).

## [0.5.0] — 2026-11-20

**Breaking:** `obs::router`, `obs::router_with_events` and `obs::serve` take a `sched::StatusBoard`
— pass `daemon.status()`. `metrics` is a default feature; a library that wants neither `axum` nor
`prometheus-client` sets `default-features = false`.

### Added

- **`bergman status`** asks a running daemon what it is doing and what needs attention, from the
  new **`/status`** endpoint. No config or credentials needed; failures and refusals print first;
  exits `2` when something needs attention. `Daemon::status()` exposes the same board to embedders.

### Changed

- `cargo install bergman` includes the daemon's HTTP surface and `bergman status`, like every
  published binary.

### Security

- `chrono`, `chrono-tz` and `humantime` (RUSTSEC-2026-0543, -0555, -0542) are flagged unmaintained,
  with no fix and no vulnerability. They reach Bergman through arrow, datafusion, iceberg and
  object_store, and are ignored in `deny.toml` with that reason.

## [0.4.0] — 2026-11-08

**Breaking:** MSRV **1.95**. `Bergman::refresh_credentials()` is removed — tokens renew on their
own; delete the call. `CatalogConfig::connect()` returns both clients and `committer()` is gone.
`RestCommitter::connect` takes an `Arc<TokenSource>`; `reachability::compute` drops its `TableRef`;
`health::file_index`, `FileIndex` and `commit::authoring_refusal` are removed;
`TableHealth::object_storage_layout` is gone and `TableFacts` gains `catalog`. A 0.3.0
`bergman.toml` parses unchanged.

### Added

- **Format v3 tables are maintained** — compaction, manifest rewriting and dangling-delete removal.
  Every row keeps its `_row_id` and `_last_updated_sequence_number`; deletion vectors are applied
  and retired per vector.
- **Polaris policy as a resolution layer** (`policy_source = "polaris"`), below `bergman.toml`.
- **Lakekeeper CloudEvents** on `/events?catalog=<name>`, structured and binary mode.
- **Homebrew**: `brew install hupe1980/tap/bergman` (macOS on Apple Silicon, Linux). Releases include
  a macOS arm64 binary.
- **`just cross-engine`**: PyIceberg 0.12.0 writes tables, Bergman maintains them, PyIceberg reads
  them back.

### Changed

- **`iceberg` 0.11.0** and `opendal` 0.58.
- **One token source for both catalog clients**, renewed on demand.
- **`write.object-storage.enabled` is honoured.**

### Fixed

- **A dangling deletion vector could have been retired.** Vectors are now excluded explicitly.
- **The snapshot producer did not refuse encrypted tables by name** when driven directly.

### Security

- rustls 0.23.46, rustls-webpki 0.103.16, webpki-root-certs 1.0.11 (RUSTSEC-2026-0346, -0347,
  -0348, -0349, -0382, -0383); tokio 1.54.1 (RUSTSEC-2026-0386); zstd 0.13.4, zstd-safe 7.4.0,
  zstd-sys 2.1.2 (RUSTSEC-2026-0391, -0398, -0403, -0410); ctutils 0.4.8 (RUSTSEC-2026-0385);
  parquet 58.4.1 with thrift 0.23.0 (RUSTSEC-2026-0435).

## [0.3.0] — 2026-09-18

**Breaking:** `[limits]` gained two optional keys, `TableHealth` gained a field, and
`health::analyze`, `health::file_index`, `reachability::compute` and `ops::delete` take a
concurrency argument. A `bergman.toml` written for 0.2.0 parses unchanged.

### Added

- **Encrypted tables are refused by name, per operation.** Iceberg native encryption
  (`encryption.key-id`) encrypts a table's manifests and manifest lists, which Bergman cannot
  read, so compaction, manifest rewriting and orphan removal are refused with that reason in
  `bergman plan`. Snapshot expiration still runs — it needs no manifest — with its file-cleanup
  half skipped and reported.
- **`limits.compaction_parallelism`** — CPU threads for one file group's rewrite. Absent means
  the machine's available parallelism.
- **`limits.io_concurrency`** (default 32) — object-store requests in flight per operation,
  covering manifest reads and deletions.

### Changed

- **Compaction uses every core.** The executor ran on a single DataFusion partition, so one
  table's rewrite used one core whatever the host had. Memory is unaffected: the spill pool is
  per session, not per partition.
- **The Parquet reader is tuned for object storage** — a 64 KiB footer size hint removes a round
  trip per file, and data-file concurrency follows `io_concurrency` rather than the core count.
- **Manifests shared between snapshots are read once.** The reachability walk re-read the whole
  history once per snapshot.
- **The v3 refusal names both of its reasons**, row lineage and deletion vectors, rather than
  only the first.

### Fixed

- **`write.metadata.path` was ignored**, so manifests and manifest lists were written to
  `<location>/metadata` whatever the table said — and failed with no useful error where that
  prefix is not writable.
- **Bloom filters and dictionary settings were dropped on rewrite.**
  `write.parquet.bloom-filter-enabled.column.*`, `-fpp.column.*`, `dict-size-bytes` and
  `page-row-limit` are honoured now, as the other `write.parquet.*` settings already were.
- **`write.object-storage.enabled` is reported rather than silently ignored.** Bergman cannot
  produce the hashed layout, so repeated compaction concentrates a table's objects in one
  prefix; `bergman plan` now says so once per table.
- **The format v3 writer paths returned invalid snapshots if reached.** They are explicit errors
  now, so lifting the v3 refusal cannot accidentally enable a writer that renumbers rows.
- **Two panics became errors:** a poisoned ledger mutex in the daemon, and a format v1 table
  carrying delete files.

### Security

- **rustls 0.23.43 → 0.23.45** ([RUSTSEC-2026-0285](https://rustsec.org/advisories/RUSTSEC-2026-0285)):
  TLS 1.3 handshake messages accepted across encryption-level boundaries. On the path of every
  catalog commit and object-store request.

## [0.2.0] — 2026-09-13

A correctness release. Four defects were found by auditing the implementation
against its own design documents, and a fifth by writing the tests that prove the
orphan checks are load-bearing. Three of the five were silent.

### Fixed

- **Delete files were identified by path, which is unsafe for Iceberg v3.** A
  deletion vector is a blob at an offset inside a Puffin file, and one Puffin file
  may hold the vectors of many data files. Retiring one dangling vector would have
  dropped every live entry sharing its container, resurrecting the rows those
  vectors were hiding. Identity is now `FileRef { path, offset }`. Unreachable in
  0.1.0 because v3 rewrites are refused, but reachable by any v3 work built on it.
- **The row-count contract could not detect row loss when any delete file
  applied.** It compared the output against a ceiling only, so a rewrite that
  dropped every row passed — putting the weakest check on the delete-heavy tables
  compaction matters most for. The contract is now a closed interval with a floor:
  the rows of inputs that no delete file applies to may not disappear.
- **File groups were ranked by file count, so cost never entered the decision.**
  Ties on count are rare, so a group merging a hundred 100 MB files outranked one
  merging ninety-nine 1 KB files that bought nearly the same reduction for a
  hundred-thousandth of the I/O. Under a byte budget or a maintenance window that
  is most of a cycle spent on the wrong work. Ranking is now benefit per byte.
- **`plan` under-promised what `run` would do.** The planner gated "offer every
  file in this partition" on the delete-ratio *trigger* where it needed "this
  partition holds any delete file". Partitions with a few deletes below the ratio
  had at-target delete-carrying files rewritten by the executor and counted by
  neither the plan nor the byte budget.

### Added

- **Orphan-removal check 8: the listing and the table's metadata must share at
  least one file.** A full reachable set and a full listing that do not intersect
  means one of the two is describing a different world — a `location` changed
  after the data was written, a bucket alias or URI scheme normalization did not
  fold together, a credential scoped to a subdirectory. Every live file then looks
  exactly like garbage and checks 1–7 all pass it. The scan now refuses and names
  both counts.
- **Orphan safety is tested as load-bearing.** Each check is pinned by a pair
  against one fixture: a control that removes the hazard and asserts the file *is*
  deleted, and a guarded case that restores it and asserts the file survives. The
  control is what stops a guarded test passing vacuously. Writing these pairs is
  how check 8 was found.

### Changed

- **The release pipeline is ordered by increasing irreversibility** and runs
  strictly serially: verify → binaries → image → crates.io → GitHub release. A
  crates.io version is permanent even after a yank, while a GHCR tag and a
  GitHub release can be deleted, so the step that cannot be undone runs after
  everything that can still fail has not. Previously the GitHub release ran
  beside the image and the publish, so it could announce a version whose image
  push had failed and whose crate never published.
- **The release workflow now verifies the tagged commit.** `ci.yml` runs on
  branches and pull requests, not tags, so nothing checked what a tag actually
  pointed at before publishing it. Releases now run the suite, the lints and
  `cargo package` first.
- **`workflow_dispatch` is a true rehearsal.** It skipped the container push but
  still ran `cargo publish` when dispatched against a tag — skipping the
  reversible artefact and performing the irreversible one. It now publishes
  nothing.
- **The container `latest` tag works.** It was gated on `is_default_branch`,
  which is never true in a tag-triggered workflow, so `latest` was never
  applied. It now follows the tag, and is withheld from pre-releases.
- **Breaking:** `RewriteFiles::removed` is `Vec<FileRef>` rather than
  `Vec<String>`, and `SnapshotProducer::dangling_delete_files` returns
  `Vec<FileRef>`. *Migration:* wrap paths with `FileRef::path(p)`. A `FileRef`
  built from a path does not match a deletion-vector entry, which carries an
  offset — so such a removal fails the commit's liveness check loudly rather than
  matching by path and taking live siblings with it.
- The `MaintenanceObserver::deleting_files` hook is announced whole files only.
  A blob reference names a vector inside a container other vectors may share, and
  the hook's contract is "these paths are about to stop existing".

## [0.1.0] — 2026-08-24

Initial release. Table health analysis, snapshot expiration with file cleanup,
orphan-file removal, manifest rewriting, and compaction with delete-file
application — as one crate, one binary, and a library, on `iceberg-rust`.

[0.6.0]: https://github.com/hupe1980/bergman/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/hupe1980/bergman/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/hupe1980/bergman/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/hupe1980/bergman/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/hupe1980/bergman/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/hupe1980/bergman/releases/tag/v0.1.0
