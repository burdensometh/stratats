# StrataTS

StrataTS is a local Rust time-series database. A metric and its canonical labels identify a series. Each sample has an i64 value and an event time in Unix milliseconds. The engine stores raw samples and exact 10-second rollups in immutable blocks. It exposes the same storage engine through a Rust API and command-line tools.

## Run on Linux

Rust 1.90 or newer. The crate has no external dependencies.

```sh
cargo build --locked --offline
cargo test --locked --offline
target/debug/stratats demo var/demo
cargo bench --locked --offline --bench hotspots
```

Run the demo with a new path. The built-in scenario freezes a read view, inserts a late correction during a retention plan, rejects that plan, recomputes exact rollups, protects the old reader's blocks until release, and checks the reopened result.

```sh
target/debug/stratats init var/data config/example.conf
target/debug/stratats append var/data demo/initial.tsv
target/debug/stratats flush var/data
target/debug/stratats append var/data demo/late.tsv
target/debug/stratats query var/data raw -20000 20000 metric=reading site=north
target/debug/stratats plan var/data 60000
target/debug/stratats tick var/data 60000
target/debug/stratats query var/data window -20000 20000 metric=reading site=north
target/debug/stratats query var/data explain -20000 20000 metric=reading site=north
target/debug/stratats inspect var/data
target/debug/stratats audit var/data
target/debug/stratats collect var/data
```

A series that already holds mis-sampled data can be withdrawn by time range with `retract STORE START END` plus the same metric and label selectors as a query. The request is accepted only when its whole span still lies in raw coverage; a span starting below the raw frontier is rejected as a whole and changes no point. An accepted retraction hides every matching point in the overlapping raw blocks and in the write head, a later write may reuse the same millisecond and reappear, and the record survives reopening and later downsampling. Read views pinned before the retraction keep their original values. In Rust the same operation is `Engine::retract(&series, span)` / `Engine::retract(span, &options)` (also aliased as `withdraw`).

Batch TSV columns are time, value, metric, and optional `name=value` labels. Input may be read from standard input using `-`. A query can combine metric, `name=value`, `name!=value`, `exists:name` and `missing:name` filters. A missing label satisfies only the missing predicate. An empty label value remains a present value. Queries return stable series IDs and time order.

The configuration defines the earliest managed time (a 60-second boundary) and the two TTLs. Set `history_start` to a boundary near the first managed sample when following wall-clock time. `tick STORE` uses the system clock and `tick STORE NOW` accepts a fixed time for replay. Maintenance advances at most `max_tiles` per invocation and records where it stopped. Configuration is persisted on creation.

## Storage and visibility

- Each accepted batch synchronizes one WAL frame, then publishes its series additions and samples together. The newest `(batch_seq, ordinal)` wins for the same series and millisecond. The entire batch is validated before append. Repeated calls create new batch sequences.
- `Engine::freeze_prefix` captures a series catalog, head and generation. `publish_flush` installs that prefix after checking its generation. Concurrent writes stay in the WAL suffix and can supersede its rows. The original suffix frame bytes are preserved when trimming.
- A fixed `Snapshot` holds a shared reference to the manifest generation, its head and catalog, and the database lease. Snapshot users who start reading physical blocks after a publication still see their old generation. Collection removes unreachable retired or orphaned block files.
- Raw expiry advances on complete 60-second boundaries. A retained portion of the expiring range gets a rollup coverage record even when every bucket is empty. Retention verifies raw inputs before publication and rejects a plan when newer writes touch retiring tiles. Its coarse retention frontier and raw frontier are monotonic.
- The raw scan reports intervals outside raw coverage. The window operation reports exact count, i128 sum and extrema for each 10-second bucket and series. Recent partial buckets use raw rows. A partial archived bucket is explicitly uncovered. Empty covered buckets have zero count and no extrema. `explain` returns metadata-only evidence including per-bucket tier, candidate blocks and uncovered reason.
- A retraction names one or more existing series and a time span that starts at or above the raw frontier. It hides the matching versions written through the current batch sequence in every overlapping raw block and in the write head; a later batch may reuse the same millisecond and is visible. Records live in the manifest and their canonical order survives reopening, so later rollups built from raw inputs also exclude withdrawn points. Pinned snapshots predate the record and keep reading their original values. A request that crosses the raw frontier is refused before any manifest change.
- After append durability or CURRENT installation has an uncertain outcome, an injected failure can require reopening. Recovery uses only CURRENT, referenced active blocks and the WAL suffix. The latest successful maintenance receipt stays in the manifest and can be audited after reopening. The audit checks the current pointer and physical contents, then emits retained coverage and its source evidence. An incomplete final WAL frame is repaired after active storage is validated, while a complete invalid frame is located and reported. The parent of an interrupted command should inspect or reopen to establish the observed state.

## Native v1 formats

All binary numbers are little-endian. Strings are UTF-8 with u32 lengths. Current pointers, manifests and blocks use a trailing 64-bit FNV-1a checksum. WAL records use a u32 payload length plus payload and checksum. File identifiers and headers bind to a store ID.

| File | v1 contents |
| --- | --- |
| `CURRENT` | `STSCUR01`, store identity, generation, checksum |
| `MANIFEST.<gen>.v1` | `STSMANI1`, limits and TTL policy, two frontiers, WAL prefix, stable series catalog, active and retired block identities, optional maintenance receipt, optional retraction table, checksum |
| `wal.v1` | `STSWAL01`, store identity, then framed batches including declarations and per-sample ordinals |
| `raw-<id>.blk.v1` | `STSBLOCK` v1, extent, source sequence, checksummed pages of canonical winners |
| `rollup-<id>.blk.v1` | `STSBLOCK` v1, coverage extent, source sequence, checksummed pages of nonempty statistics |

Finite test stores under `fixtures/v1` are produced with the normal native entry points. `tail` has unflushed writes, `overlap` contains intersecting older and late blocks, and `hybrid` includes both tiers and a proved empty bucket. Regenerate equivalent stores with `bash demo/build-fixtures.sh target/debug/stratats var/fixtures`. Fresh database identities differ across generations of fixtures.

The native tests compare against a plain map, exercise fixed generations across concurrent lifecycle operations, and interrupt a child process around WAL fsync, block sync, CURRENT publication and WAL trimming. The benchmarks measure label selectivity, overlapping block merge and cold rollup reads, with correctness checks and candidate/page counters.
