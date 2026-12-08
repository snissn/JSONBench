# TreeDB JSONBench Harness

This directory adds a TreeDB collections direct-Go harness for JSONBench. It
loads JSONBench Bluesky NDJSON into TreeDB collections, runs the five JSONBench
queries as compiled Go scans, and writes a report that can also include the
explicitly supplied DuckDB and ClickHouse result JSON files.

This directory is the canonical home for TreeDB JSONBench reproduction and
cross-database comparison. The `snissn/gomap` repository owns TreeDB storage
engine implementation, the column-store RFC, and command-WAL readiness; this
repository owns the benchmark runners, result schema, and reports used as
evidence for that work.

Relevant `snissn/gomap` trackers:

- column-store umbrella: `https://github.com/snissn/gomap/issues/1436`
- JSONBench storage comparison: `https://github.com/snissn/gomap/issues/1462`
- column-store RFC PR: `https://github.com/snissn/gomap/pull/1527`
- command-WAL contract PR: `https://github.com/snissn/gomap/pull/1530`

This harness requires Go 1.26.0 or newer, matching the TreeDB module version
used by the current `github.com/snissn/gomap` dependency. Download Go toolchains
from https://go.dev/dl.

The default TreeDB matrix is the strict minimal JSON suite:

- scale: `subset`, `1m`, `10m` (`100m`/`1000m` are accepted but intentionally
  not the default)
- collection format: `json`
- projection/query cells: `q1` through `q5`, plus `qexpr`

`full` preserves the input JSON document. Query-specific projections store only
the fields needed by that query plus the TreeDB primary key. For example, `q1`
stores only `event = commit.collection`.

Full-document and `template-v1` row-layout cells are available with environment
overrides. Column-store storage layouts are also available for query-shaped
`json` projection cells. They store declared projection fields in TreeDB
physical column row assets with `retained_payload=none` and use physical column
reducers for q1 through q5 plus a typed int64 expression aggregate for `qexpr`.
The harness opens TreeDB with the cached leaf-log
backend so collection data roots can store oversized documents through
persistent value-log pointers.

## Test Data

The committed `treedb/testdata/bluesky` directory is only a 6-row smoke fixture.
Use it to verify the harness, not to produce benchmark numbers.

For real JSONBench data, run the upstream downloader from the JSONBench
repository root:

```sh
cd /Users/michaelseiler/dev/snissn/JSONBench
./download_data.sh
```

Choose:

- `1` for `1m`: downloads `~/data/bluesky/file_0001.json.gz`
- `2` for `10m`: downloads `~/data/bluesky/file_0001.json.gz` through
  `file_0010.json.gz`

The TreeDB harness reads `.json.gz` and `.json` files from `DATA_DIR`, sorted by
filename. The default benchmark data directory is `~/data/bluesky`, matching
`download_data.sh`.

On macOS, install `wget` first if needed:

```sh
brew install wget
```

For a 100k-row working subset, download the `1m` dataset, then run:

```sh
cd /Users/michaelseiler/dev/snissn/JSONBench/treedb
DATA_DIR="$HOME/data/bluesky" SUBSET_ROWS=100000 TRIES=1 ./run_matrix.sh
```

`run_matrix.sh` defaults to the production-shaped query lane:
`QUERY_MODE=one_shot_end_to_end` and
`METADATA_MODE=auto_aggregate_metadata`. That means each submitted query
includes request construction, physical-query preparation when applicable,
execution, result shaping, and result hashing. To measure the older repeated
runner ceiling explicitly, pass `QUERY_MODE=hot_prepared_run`. To force typed
column scans even when aggregate metadata is available, pass
`METADATA_MODE=no_aggregate_metadata`.

The run fails if fewer rows are available than requested.

TreeDB loads default to `-ordinary-insert-batch=true` with `-batch-size 256000`
(ordinary `Collection.InsertBatch`) and `-load-pipeline-depth 1` to keep one raw
input batch ahead. To opt into the `PreparedInsertBatch` path for eligible
no-index full-retained JSON collections, pass `-ordinary-insert-batch=false`
(which defaults `-batch-size` to `16000` unless overridden): `-engine-prepare-depth 1`
prepares retained blocks and declared rows for batch N+1 while the single committer
publishes N. The same-refactor engine control is `-ordinary-insert-batch=false -load-pipeline-depth 1 -engine-prepare-depth 0`; the historical
serial-input control is `-ordinary-insert-batch=false -load-pipeline-depth 0 -engine-prepare-depth 0`.
`-engine-prepare-max-bytes` defaults to 4.5 GiB for the shared producer and
committer reservation ledger: room for two observed near-2 GiB engine-token
reservations, plus source and idle scratch and a successor source slot. A larger
token can use more of the limit, with less or no preparation overlap. The
loader permanently reserves 32 MiB for the engine's four-slot,
8 MiB-per-slot idle raw-block pool,
reserves source scratch, and acquires batch credits before cloning a source row;
after preparation it retains the engine's full `ReservedBytes()` credit,
including ordered-commit publication scratch, until Commit or Abandon. The
credit is a bound on in-flight request-owned backing, not a process RSS limit.
For the full-prepared semantic-stream target, both engine depths accept
at most 16,384 rows per batch, cap a source line at 1 MiB, and bound
source-side batch bytes to the lesser of 10 MiB and the larger of 1 MiB or
one-sixteenth of the engine byte limit. A separate source slot stays free
while the consumer prepares the depth-zero control, so source reading can
overlap that preparation and commit. With `-validate-reconstruction`, source
canonicalization runs in a separate pass after all load tokens have retired;
its dynamic JSON-map scratch is outside the concurrent load reservation ledger.
A source or engine resource-limit rejection fails the load without falling back
to an ordinary insert; the loader rejects documents over 128 KiB before
preparation, while the 1 MiB line cap protects the source scanner. Unsupported
collection configurations use ordinary `InsertBatch` and record the fallback
reason. Non-target layouts retain their ordinary input
policy. The result JSON and
report export selected path, fallback reason and count, prepared/committed/abandoned counts, engine work
and measured prepare/commit overlap, peak live prepared bytes/batches, peak
reserved credits (including the fixed source and idle-pool reserves), input
producer work/channel wait/credit wait, input-only overlap (with concurrent
engine preparation subtracted), credit-wait stage breakdown and prepared-token
reservation/retry counters, and conservative logical in-flight input bytes, total load
allocations, bytes/row, and allocations/row. Peak prepared bytes cover the
owned prepared objects, not total DB/cache RSS; collect process RSS separately.
Batch order, row numbering, malformed-row accounting, source hashes, query
hashes, and separate reopen reconstruction remain comparable. The matrix scripts
expose `LOAD_PIPELINE_DEPTH`, `ENGINE_PREPARE_DEPTH`, and
`ENGINE_PREPARE_MAX_BYTES`.

To make the reported TreeDB storage column represent a post-load fully
compacted database, enable post-load maintenance:

```sh
cd /Users/michaelseiler/dev/snissn/JSONBench/treedb
DATA_DIR="$HOME/data/bluesky" SUBSET_ROWS=100000 TRIES=1 \
  DATA_ROOT=compressed COMPACT_AFTER_LOAD=1 \
  ./run_matrix.sh
```

This calls the collection-aware TreeDB `CompactStorage` path after loading and
before query timing. The compaction report records value-log rewrite/GC,
leaf-generation pack/GC, index vacuum, final settle GC, and remaining debt so
the storage column represents the audited post-compaction footprint.
`DATA_ROOT=fast` keeps the requested collection policy as fast/default, while
current cached TreeDB promotes collection data roots with large values to
value-log leaf storage at runtime.

For a quick 1MM proof run on one minimal row-layout cell:

```sh
cd /Users/michaelseiler/dev/snissn/JSONBench/treedb
DATA_DIR="$HOME/data/bluesky" SUBSET_ROWS=1000000 TRIES=1 QUERY_CELLS=q1 ./run_matrix.sh
```

For the default TreeDB column-store JSONBench rerun/table, use:

```sh
cd treedb
./run_columnstore_benchmark.sh
```

By default this runs 1MM rows and one submitted query attempt for q1..q5 plus
qexpr direct and prepared-scan column-store layouts, plus prepared-metadata
q4/q5 where aggregate metadata is applicable. Runs use
`QUERY_MODE=one_shot_end_to_end` by default; hot prepared timings must be
requested with `QUERY_MODE=hot_prepared_run` and reported as a secondary
repeated-query/dashboard lane. It writes the full matrix report plus the compact
table used in
TreeDB benchmark updates:

- `report.md`
- `report.json`
- `columnstore_summary.md`

Useful overrides:

```sh
# smoke run over the checked-in fixture
DATA_DIR=./testdata/bluesky ROWS=6 TRIES=1 ./run_columnstore_benchmark.sh

# test against a local gomap checkout without permanently editing go.mod
GOMAP_REPLACE=/path/to/gomap ./run_columnstore_benchmark.sh

# 10MM column-store rerun; ROWS automatically selects the 10m scale/input files
ROWS=10000000 GOMAP_REPLACE=/path/to/gomap ./run_columnstore_benchmark.sh
```

For the preferred 10MM TreeDB-vs-ClickHouse experiment, use the single-entry
comparison script:

```sh
cd treedb
ROWS=10000000 TRIES=1 GOMAP_REPLACE=/path/to/gomap \
  ./run_preferred_columnstore_clickhouse_compare.sh
```

This runs a full-data TreeDB storage headline with `column-store-full-prepared`
(`typed_column_part` hot-path columns plus retained non-column JSON), then runs
server-shaped query attribution rows through the selected query mode. The default
`one_shot_end_to_end` mode uses direct physical query APIs over the prepared
storage assets; `hot_prepared_run` is the repeated exact-runner ceiling. q4/q5
can use aggregate-metadata Top-K when metadata mode allows it, and qexpr remains
a typed expression scan. It loads ClickHouse through `clickhouse local`
and writes `preferred_summary.md` alongside the TreeDB and ClickHouse result
JSON. The preferred summary includes a standard detail table with query mode,
metadata mode, prepare/setup time, run time, render/hash time, total query time,
rows/cells visited, bytes read/decoded, row/document materializations,
aggregate-metadata use, TopK/sort-pruning use, JSON reconstruction, ClickHouse
comparison mode, and TreeDB WAL-excluded durable storage. It also includes
metadata-cost accounting for automatic aggregate-metadata wins: available
metadata storage, sidecar/embedded bytes, ref count, and the current full-load
insert-time upper-bound label until a metadata-only write-cost benchmark is
added. The metadata-cost table names the source row it charged; if the full-data
row did not use aggregate metadata but a query-shaped attribution row did, the
table charges and labels that attribution row instead of hiding the cost. Set
`RUN_CLICKHOUSE=0` or `RUN_TREEDB=0` to reuse an existing half of a run.

Useful preferred-run overrides:

```sh
# compact full-data TreeDB storage before the storage headline is measured
TREEDB_COMPACT_AFTER_LOAD=1 ./run_preferred_columnstore_clickhouse_compare.sh

# run a smoke TreeDB preferred report without ClickHouse
DATA_DIR=./testdata/bluesky ROWS=6 TRIES=1 RUN_CLICKHOUSE=0 \
  TREEDB_VALIDATE_RECONSTRUCTION=1 \
  CLICKHOUSE_RESULT=/path/to/existing/clickhouse/result.json \
  ./run_preferred_columnstore_clickhouse_compare.sh
```

The lower-level matrix runner is still available for custom cells. Column-store
minimal cells are query-shaped, so the runner loads one projection/query per
cell:

```sh
cd treedb
DATA_DIR="$HOME/data/bluesky" SUBSET_ROWS=1000000 TRIES=1 \
  STORAGE_LAYOUTS="column-store column-store-prepared column-store-prepared-metadata" \
  QUERY_CELLS="q1 q2 q3 q4 q5 qexpr" \
  ./run_matrix.sh
```

Full-data TreeDB column-store rows use the explicit full layouts:

```sh
cd treedb
DATA_DIR="$HOME/data/bluesky" SUBSET_ROWS=100000 TRIES=1 \
  STORAGE_LAYOUTS="column-store-full column-store-full-prepared" \
  SUITE=full \
  VALIDATE_RECONSTRUCTION=1 \
  ./run_matrix.sh
```

Column-store execution modes are explicit:

- `column-store`: direct one-shot physical query API.
- `column-store-prepared`: prepared storage assets with no aggregate metadata;
  `one_shot_end_to_end` and `first_touch_after_open` use direct physical query
  APIs, while `hot_prepared_run` prepares exact physical runners outside timed
  attempts. q4/q5/qexpr scan base column rows.
- `column-store-prepared-metadata`: prepared storage assets; only q4/q5 declare
  `min_time_us` aggregate metadata with Top-K and answer with `rows_scanned=0`
  when metadata mode allows it. Exact prepared runners are used only by
  `hot_prepared_run`.
- `column-store-full`: full retained JSON cell with declared hot paths owned by
  `typed_column_part`; direct physical query API.
- `column-store-full-prepared`: full retained JSON cell with declared hot paths
  owned by `typed_column_part` plus maintained aggregate metadata. It builds a
  query-independent persisted query-ready generation outside timed attempts,
  reopens that generation from disk, and routes q1-q5/qexpr through encoded
  base-plus-delta execution. `one_shot_end_to_end` opens each exact runner
  inside the attempt; `hot_prepared_run` opens it outside the attempt.
  `first_touch_after_open` is rejected for this layout because generation
  preparation necessarily touches the reopened state before execution; use
  `one_shot_end_to_end` for the canonical cold-open lane.

q1/q2/q3/qexpr prepared-layout rows are scan-mode rows, not metadata rows. q3 uses TreeDB's
physical grouped-hour reducer over dictionary and int64 column sidecars. qexpr
uses a typed int64 expression aggregate over `time_us`. q4/q5
direct and prepared-scan cells use physical dictionary predicates; q4/q5
prepared aggregate-metadata cells still use query-specific sentinel masking
during load so the aggregate metadata represents the filtered JSONBench post
rows. q2 remains on the existing sentinel-masked count/distinct path. The
matrix runner includes q3 for column-store layouts by default, and the compact
`column-summary` table includes an execution-mode column.

## Smoke Run

```sh
cd treedb
DATA_DIR=./testdata/bluesky SUBSET_ROWS=6 TRIES=1 ./run_matrix.sh
```

The checked-in fixture has only 6 rows.

For #4819's matched engine-preparation load decision, build one binary from
the reviewed, landed engine and loader, then use `issue4819_final_matrix.sh`
with its sibling `issue4819_analyze_matrix.py`. The runner requires `BIN`,
`BIN_SHA256`, `BUILD_MANIFEST`, `DATA_DIR`, `FIXTURE_SHA256`, `ENGINE_SHA`,
`LOADER_SHA`, `ANALYZER`, `ENGINE_PREPARE_MAX_BYTES`,
`ENGINE_IDLE_SCRATCH_RESERVE_BYTES`, `BASELINE_QUERY_HASHES_1M`,
`BASELINE_QUERY_HASHES_10M`, `BASELINE_RESULT_1M`, `BASELINE_RESULT_10M`,
`BASELINE_BUILD_INFO`, `BASELINE_RUN_BENCHMARKS`, `BASELINE_RUN_SCALING`,
and a fresh `OUT` directory. Use the sibling
`issue4819_baseline_query_hashes_{1m,10m}.json` files for the pinned Bluesky
fixture (`cf0c282fd2eb885966f8cf9abee365257709eff23370ab91b13b93c4a6afb796`).
Those q1–q5/qexpr controls come from the pre-change `.185` baseline results
`/home/mikers/column-alloc-20260922-fonMf5/timing/{1m,10m}-baseline-1/result.json`;
their respective result SHA-256 values are
`20b45e7225a184b4db20bbfe525a077f21cce0b3d3a8dc96820f164bd2cccd68` and
`2bb1f23e1aca21be538067b3620cfc5f8cc54d87cb9f0ff3a5e48f111182be44`.
Their source binary SHA-256 is `648df56f48bdbfb90d8f82aa2e7e4dafbed6e620912b0f7a7b689ef1e969356f`,
built from gomap `1271d2ed425a67d18474ea076e53cf0e9d3f18a2` and
JSONBench `cc24e19cd4f9c3c764107fd01d0e971e46d2d921` with a local gomap
replacement. `issue4819_baseline_sources.json` pins these identities plus the
source scripts and build-info hashes. Copies of all five source files are
retained on `.111` under `/home/mikers/issue-4819/baseline/`; the runner copies
the raw results, build information, and scripts into `OUT`, verifies their
hashes, and derives the six query hashes before checking each cell. Set the two
memory values from the reviewed engine bound and loader scratch reserve. The
manifest contains
`engine=<sha>`, `loader=<sha>`, `binary_sha256=<sha>`,
`build_command=GOWORK=off go build -buildvcs=true -o "$BIN" ./cmd/jsonbench_treedb`,
`engine_main_contains=true`, and `loader_main_contains=true` from the final
build. Verify main containment before writing those last two lines, and retain
the build command and module information with the manifest. The fixture hash is
the SHA-256 of the sorted per-file `sha256sum` list, computed by the runner
before and after the matrix. Build from a clean loader checkout with Go build
VCS information enabled. The runner checks its embedded loader revision and
pinned engine version, and rejects a local module replacement. On a host
without `go` on `PATH`, set `GO_INSPECT` to a Go inspector binary and `GOROOT`
if that binary requires it; the runner records the inspector hash. The script runs
five fresh 1M and 10M pairs in
predeclared A-B-B-A-A-B-B-A-A-B order, plus separate historical input controls.
The timing rule requires at least four of five adjacent pairs faster and a
positive median gain greater than the largest control deviation from its own
median at both scales. The analyzer verifies cell result/time hashes and
validation fields; archive the completed output with a published bundle digest.
The result is not a
canonical ClickHouse comparison. Run `-validate-reconstruction` separately
on the same frozen product and fixture, and retain source/stored hashes and
q1–q5/qexpr hashes. The reserved-byte counter reports admission credit;
the full request-owned memory bound also requires the engine's source-derived
publisher and WAL accounting and measured RSS.

## 1MM and 10MM Run

Download JSONBench data first from the repository root:

```sh
./download_data.sh
```

Then run the TreeDB matrix:

```sh
cd treedb
SCALES="1m 10m" DATA_DIR="$HOME/data/bluesky" ./run_matrix.sh
```

The output directory defaults to `treedb/results/run_<timestamp>`. Primary
artifacts:

- `*/result.json`: one TreeDB cell result
- `report.md`: Markdown matrix report
- `report.json`: machine-readable matrix report

By default the report includes only metrics created in the current TreeDB run.
It does not import checked-in JSONBench baseline files, because those are stale
for local apples-to-apples comparisons. The matrix runner exposes
`DUCKDB_RESULTS_DIR`, `DUCKDB_SCALES`, `CLICKHOUSE_RESULTS_DIR`, and
`CLICKHOUSE_SCALES`, so local DuckDB and ClickHouse results can be used without
hand-running the report command:

```sh
cd /Users/michaelseiler/dev/snissn/JSONBench/duckdb
ROWS=1000000 TRIES=1 ./run_local.sh

cd ../clickhouse
ROWS=1000000 TRIES=1 ./run_local.sh

cd ../treedb
SCALES=1m DATA_DIR="$HOME/data/bluesky" TRIES=1 \
  DUCKDB_RESULTS_DIR="../duckdb/local_results/<duckdb-run-dir>" \
  DUCKDB_SCALES=all \
  CLICKHOUSE_RESULTS_DIR="../clickhouse/local_results/<clickhouse-run-dir>" \
  CLICKHOUSE_SCALES=all \
  ./run_matrix.sh
```

`DUCKDB_RESULTS_DIR=../duckdb/local_results` imports all local DuckDB run
directories below that parent; `CLICKHOUSE_RESULTS_DIR` behaves the same for
ClickHouse.

To intentionally compare against the checked-in upstream DuckDB files, pass
`DUCKDB_RESULTS_DIR=../duckdb/results`. That should not be used for a fresh
local benchmark report.

To explicitly run the known-risk full-document cells:

```sh
cd treedb
SUITE=full DATA_DIR="$HOME/data/bluesky" SUBSET_ROWS=100000 TRIES=1 ./run_matrix.sh
```

## Single Cell

```sh
cd treedb
go run ./cmd/jsonbench_treedb run \
  -data-dir "$HOME/data/bluesky" \
  -db-dir /tmp/jsonbench_treedb_q1 \
  -query-profile-dir /tmp/jsonbench_treedb_q1_profiles \
  -reset \
  -scale 1m \
  -format template-v1 \
  -load-pipeline-depth 1 \
  -projection q1 \
  -queries q1 \
  -out /tmp/jsonbench_treedb_q1.json
```

`-query-profile-dir` is optional. When set, `jsonbench_treedb run` writes one
CPU profile and one allocation profile for each timed query attempt:

- `cpu_<query>_attempt<N>.pprof`
- `allocs_<query>_attempt<N>.pprof`

The run JSON records the profile directory at `query_profile_dir`, each query's
artifacts at `queries[].attempt_profiles`, and per-query execution counters at
`queries[].diagnostics`. The diagnostics include physical storage source,
fallback reason, rows scanned/matched/reduced, result groups, Top-K candidates,
sort-key mark pruning counters, grouped-distinct readiness/use, dense reducer
selection, decoded bytes, materialization counts, result-render time, and the
timed attempt wall clock. Current runs also record `query_mode`,
`metadata_mode`, `prepare_setup_nanos`, `run_nanos`, `hash_nanos`,
`render_hash_nanos`, `total_query_nanos`, typed-column one-shot setup subphase
nanos when exposed by TreeDB (including plan/ref/pair/decode/post/summary,
prepared-state read image, state build, dictionary, pruning, sort-key, stats,
range-read bytes/time, adapter, and dense decode phases), whether aggregate
metadata was used, and whether JSON reconstruction occurred.

## Notes

This harness uses the public TreeDB collections API. The default `row` storage
layout remains the row-store/template-v1 baseline. The `column-store` layout is
a separate TreeDB physical-column direct cell, `column-store-prepared` declares
prepared storage assets without aggregate metadata, and
`column-store-prepared-metadata` adds q4/q5 Top-K aggregate metadata. Exact
prepared physical runners are measured only when `QUERY_MODE=hot_prepared_run`.
`column-store-full` and `column-store-full-prepared` are the full-data storage
comparison cells; they retain non-column JSON and declare hot paths in
`typed_column_part` assets. Query-shaped column-store layouts are intentionally
documented with their q2 and q4/q5 metadata filter-masking behavior and should
not be used as ClickHouse storage headlines.
