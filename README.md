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

Batch TSV columns are time, value, metric, and optional `name=value` labels. Input may be read from standard input using `-`. A query can combine metric, `name=value`, `name!=value`, `exists:name` and `missing:name` filters. A missing label satisfies only the missing predicate. An empty label value remains a present value. Queries return stable series IDs and time order.

The configuration defines the earliest managed time (a 60-second boundary) and the two TTLs. Set `history_start` to a boundary near the first managed sample when following wall-clock time. `tick STORE` uses the system clock and `tick STORE NOW` accepts a fixed time for replay. Maintenance advances at most `max_tiles` per invocation and records where it stopped. Configuration is persisted on creation.

## Per-metric retention classes

Fast and slow metrics can follow independent retention policies inside one store. A named class pairs its own raw and rollup TTL, and an assignment binds a metric name to a class; metrics without an assignment use the default class (the two top-level TTLs).

```conf
raw_ttl_ms = 60000
rollup_ttl_ms = 240000
fast.raw_ttl_ms = 60000
fast.rollup_ttl_ms = 120000
slow.raw_ttl_ms = 600000
slow.rollup_ttl_ms = 3600000
assign.temp = fast
assign.cpu = slow
```

- Each class keeps its own monotonic raw and rollup frontiers, published together with the rollup coverage that backs them. A single range query presents each selected series through its own class's tier, so a fast metric already on rollups and a slow metric still reading raw points appear side by side.
- Physical blocks are shared across classes. A block descriptor lists every class whose rows it carries, and a block is only retired once **all** of those classes have advanced past its visible extent. Until then it stays active and collectible space is not reclaimed, even when some classes have already rolled it up.
- A series is bound to its class at declaration time; class topology and metric assignments are immutable for the life of a store. `Engine::update_policies` changes only TTL durations. Durable frontiers remain the sole authority, so lengthening a TTL never moves a frontier backward: a retired interval stays non-writable (appends below the per-class raw floor are rejected) and never appears as raw coverage again.
- New databases write the v2 manifest and receipt formats. Existing v1 stores open unchanged, keep their original `STSMANI1`/`STSTICK1` byte formats and the default-class policy, and continue publishing v1 so their on-disk layout is preserved.


## Storage and visibility

- Each accepted batch synchronizes one WAL frame, then publishes its series additions and samples together. The newest `(batch_seq, ordinal)` wins for the same series and millisecond. The entire batch is validated before append. Repeated calls create new batch sequences.
- `Engine::freeze_prefix` captures a series catalog, head and generation. `publish_flush` installs that prefix after checking its generation. Concurrent writes stay in the WAL suffix and can supersede its rows. The original suffix frame bytes are preserved when trimming.
- A fixed `Snapshot` holds a shared reference to the manifest generation, its head and catalog, and the database lease. Snapshot users who start reading physical blocks after a publication still see their old generation. Collection removes unreachable retired or orphaned block files.
- Raw expiry advances on complete 60-second boundaries. A retained portion of the expiring range gets a rollup coverage record even when every bucket is empty. Retention verifies raw inputs before publication and rejects a plan when newer writes touch retiring tiles. Its coarse retention frontier and raw frontier are monotonic.
- The raw scan reports intervals outside raw coverage. The window operation reports exact count, i128 sum and extrema for each 10-second bucket and series. Recent partial buckets use raw rows. A partial archived bucket is explicitly uncovered. Empty covered buckets have zero count and no extrema. `explain` returns metadata-only evidence including per-bucket tier, candidate blocks and uncovered reason.
- After append durability or CURRENT installation has an uncertain outcome, an injected failure can require reopening. Recovery uses only CURRENT, referenced active blocks and the WAL suffix. The latest successful maintenance receipt stays in the manifest and can be audited after reopening. The audit checks the current pointer and physical contents, then emits retained coverage and its source evidence. An incomplete final WAL frame is repaired after active storage is validated, while a complete invalid frame is located and reported. The parent of an interrupted command should inspect or reopen to establish the observed state.

## Native v1 formats

All binary numbers are little-endian. Strings are UTF-8 with u32 lengths. Current pointers, manifests and blocks use a trailing 64-bit FNV-1a checksum. WAL records use a u32 payload length plus payload and checksum. File identifiers and headers bind to a store ID.

| File | v1 contents |
| --- | --- |
| `CURRENT` | `STSCUR01`, store identity, generation, checksum |
| `MANIFEST.<gen>.v1` | `STSMANI1` (legacy) or `STSMANI2` (current), limits and TTL policy table, per-class frontiers, WAL prefix, stable series catalog, active and retired block identities (v2 adds each block's class list), optional maintenance receipt, checksum |
| `wal.v1` | `STSWAL01`, store identity, then framed batches including declarations and per-sample ordinals |
| `raw-<id>.blk.v1` | `STSBLOCK` v1, extent, source sequence, checksummed pages of canonical winners |
| `rollup-<id>.blk.v1` | `STSBLOCK` v1, coverage extent, source sequence, checksummed pages of nonempty statistics |

Block files keep the same `STSBLOCK` v1 layout in both manifest generations; the retention class list lives in the manifest descriptor rather than in each block. Maintenance receipts use `STSTICK1` on legacy stores and `STSTICK2` (with per-class decisions) on current stores.

Finite test stores under `fixtures/v1` are produced with the normal native entry points. `tail` has unflushed writes, `overlap` contains intersecting older and late blocks, and `hybrid` includes both tiers and a proved empty bucket. Regenerate equivalent stores with `bash demo/build-fixtures.sh target/debug/stratats var/fixtures`. Fresh database identities differ across generations of fixtures.

The native tests compare against a plain map, exercise fixed generations across concurrent lifecycle operations, and interrupt a child process around WAL fsync, block sync, CURRENT publication and WAL trimming. The benchmarks measure label selectivity, overlapping block merge and cold rollup reads, with correctness checks and candidate/page counters.
