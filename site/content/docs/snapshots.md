+++
title = "Snapshots"
description = "How to expire Apache Iceberg snapshots without Spark: retention settings, tags and branches, and reclaiming the files expiration leaves behind."
weight = 6

[extra]
seo_title = "Expire Apache Iceberg snapshots without Spark"
+++
Every Iceberg commit adds a snapshot, and nothing removes them until something
expires them. A table written every minute gains 1,440 a day, each with a
manifest list planning may touch and each pinning data files.

## Configure it

```toml
[defaults.snapshots]
max_age      = "7d"      # -> history.expire.max-snapshot-age-ms -> 5 days
min_to_keep  = 3         # -> history.expire.min-snapshots-to-keep -> 1
delete_files = false     # reclaim storage during expiration
```

Metadata-only expiration is **on by default**; it writes no data files.
Deleting the files it orphans is opt-in.

Three things turn it off for a table, each with a note in `bergman plan`:

- **`gc.enabled = false`** on the table: another table may read the same files.
- **A retention property that cannot be parsed**, such as
  `history.expire.max-snapshot-age-ms = 90d`. Falling back to five days would
  expire what the owner meant to keep. A rule that states the setting itself
  decides instead.
- **A format v1 table with a tag, a second branch or a branch retention.**
  `iceberg` 0.11.0 drops references when it loads a v1 table, so expiration would
  not honour them. Upgrading the table to format v2 lifts the refusal.

## Bergman does not choose the snapshots

Selection is upstream's `ExpireSnapshotsAction`, which follows Java's
`RemoveSnapshots`: per-branch ancestry, per-ref retention, ref aging, and never
expiring a snapshot reachable from a retained ref. Bergman does not reimplement
it.

The plan therefore says "up to":

```text
  -> expire-snapshots
     why: oldest snapshot is 34d old (> 7d), 61 snapshots retained (keeping at least 3)
     removes up to 58 snapshots
```

If a tag pins an old snapshot or a branch shares an ancestor, fewer go:

```text
  [--] expire-snapshots: no snapshot was expirable under per-branch retention
```

That is a normal outcome. Bergman does not report which ref pins a snapshot; use
`SHOW REFS` from a query engine. A tag or branch past its own maximum age is dropped,
and the report names it.

## Reclaiming the files

Upstream's action rewrites metadata only. With `delete_files = true` Bergman:

1. commits the expiration, and keeps the table state that commit was based on
2. reads what the **expired** snapshots needed, from that state
3. computes the reachable set of the table **as it now is**
4. deletes what is in the first and not in the second

The snapshots are the ones the commit removed, never the ones the plan expected. In
one run the table is loaded again before every operation, so expiration also sees
what the compaction before it committed.

```text
  [ok] expire-snapshots: 58 snapshots expired, 12043 files deleted
```

Every file is re-checked for containment inside the table location; the report
counts those left alone for being outside it. A file that will not delete is reported as a leak, not a failure — the metadata commit
already succeeded.

### One deleter, one safety model

Expiration and [orphan removal](@/docs/orphans.md) share one deletion path:

1. apply `limits.max_deletes_per_run`, the blast-radius ceiling
2. write the audit record naming exactly what will go
3. delete, with bounded concurrency

Files the ceiling withholds are left for the orphan scanner:

```text
  [ok] expire-snapshots: 58 snapshots expired, 100000 files deleted
       (12043 left for the orphan scanner by the per-run ceiling of 100000)
```

## Or leave it to the scanner

With `delete_files = false` (the default), the
[orphan scanner](@/docs/orphans.md) reclaims the files after its grace period —
the same deleter and containment rules, a few days' storage lag.

## Commits and conflicts

Expiration commits with compare-and-swap. Losing to a foreground writer is
reported as a conflict, not a failure:

```text
  [<>] expire-snapshots: table moved during 3 commit attempts; will replan next cycle
```

Each retry **reloads the table** rather than re-submitting — see
[Architecture](@/docs/architecture.md#commits).

## Streaming writers keep their place {#sinks}

Flink's sink and the Kafka Connect sink record how far they got in the summary of
their last snapshot, and after a restart they look for it by walking back from the
head. A snapshot that has expired ends that walk, and a sink that finds nothing
commits the same data again (Iceberg `main`, read 2026-12-27).

Every snapshot Bergman adds repeats the nearest such entry
(`flink.max-committed-checkpoint-id` with its job, `kafka.connect.offsets.*`), so
compacting and expiring a table while its sink is idle does not lose it. Two cases
remain: several Flink jobs writing one branch, where only the last to commit is
carried, and other engines' commits, which carry nothing. For those, keep
`max_age` longer than a sink can be stopped.

## Metadata files

Old `metadata.json` files are governed by Iceberg's
`write.metadata.delete-after-commit.enabled`, applied at commit time. Every
`metadata.json` the metadata log names is reachable. Expiration's cleanup never deletes one, even one that leaves the log
mid-operation, since that would race the catalog; the orphan scanner reclaims
them behind its grace period.

## Format v3

Expiration runs on v3 exactly as on any other format. A Puffin file of deletion
vectors is reclaimed by [orphan removal](@/docs/orphans.md) only once nothing
references any vector in it. See [Compaction](@/docs/compaction.md#format-v3).
