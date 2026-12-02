#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="${DATA_DIR:-$HOME/data/bluesky}"
OUT_DIR="${OUT_DIR:-results/run_$(date -u +%Y%m%d_%H%M%S)_$$}"
SCALES="${SCALES:-subset}"
FORMATS="${FORMATS:-json}"
STORAGE_LAYOUTS="${STORAGE_LAYOUTS:-row}"
QUERY_MODE="${QUERY_MODE:-one_shot_end_to_end}"
METADATA_MODE="${METADATA_MODE:-auto_aggregate_metadata}"
SUITE="${SUITE:-minimal}"
QUERY_CELLS="${QUERY_CELLS:-q1 q2 q3 q4 q5 qexpr}"
LOAD_PROFILE_DIR="${LOAD_PROFILE_DIR:-}"
PREPARE_PROFILE_DIR="${PREPARE_PROFILE_DIR:-}"
QUERY_PROFILE_DIR="${QUERY_PROFILE_DIR:-}"
JSONBENCH_BIN="${JSONBENCH_BIN:-}"
BATCH_SIZE="${BATCH_SIZE:-16000}"
LOAD_PIPELINE_DEPTH="${LOAD_PIPELINE_DEPTH:-1}"
ENGINE_PREPARE_DEPTH="${ENGINE_PREPARE_DEPTH:-1}"
ENGINE_PREPARE_MAX_BYTES="${ENGINE_PREPARE_MAX_BYTES:-4831838208}"
if [[ -z "${TRIES+x}" ]]; then
  case "$QUERY_MODE" in
    one_shot_end_to_end|one-shot|one_shot|oneshot|one-shot-end-to-end|cold_per_query|cold-per-query|cold_open|cold-open|cold|first_touch_after_open|first-touch|first_touch|first-touch-after-open)
      TRIES=1
      ;;
    *)
      TRIES=3
      ;;
  esac
fi
PROFILE="${PROFILE:-fast}"
DATA_ROOT="${DATA_ROOT:-fast}"
SUBSET_ROWS="${SUBSET_ROWS:-10000}"
DUCKDB_RESULTS_DIR="${DUCKDB_RESULTS_DIR:-}"
DUCKDB_SCALES="${DUCKDB_SCALES:-1m,10m}"
CLICKHOUSE_RESULTS_DIR="${CLICKHOUSE_RESULTS_DIR:-}"
CLICKHOUSE_SCALES="${CLICKHOUSE_SCALES:-1m,10m}"
COMPACT_AFTER_LOAD="${COMPACT_AFTER_LOAD:-0}"
VALIDATE_RECONSTRUCTION="${VALIDATE_RECONSTRUCTION:-0}"
ALLOW_ERRORS="${ALLOW_ERRORS:-0}"

usage() {
  cat <<'EOF'
Usage: ./run_matrix.sh [flags]

Environment:
  DATA_DIR            Input directory with JSONBench .json.gz or .json files.
  OUT_DIR             Output directory. Defaults to results/run_<timestamp>_<pid>.
  SCALES              Space-separated scales. Defaults to "subset".
  FORMATS             Space-separated formats. Defaults to "json".
  STORAGE_LAYOUTS     Space-separated TreeDB storage layouts: row, column-store,
                      column-store-prepared, column-store-prepared-metadata,
                      column-store-full, or column-store-full-prepared.
                      Defaults to "row".
  QUERY_MODE          Query timing mode: one_shot_end_to_end,
                      first_touch_after_open, or hot_prepared_run.
                      Defaults to one_shot_end_to_end.
                      first_touch_after_open is unsupported for
                      column-store-full-prepared because query-ready generation
                      preparation touches reopened state before execution.
  METADATA_MODE       Column-store metadata mode: auto_aggregate_metadata or
                      no_aggregate_metadata. Defaults to auto_aggregate_metadata.
  SUITE               minimal, full, or all. Defaults to "minimal".
  QUERY_CELLS         Query-specific minimal cells for SUITE=minimal/all.
                      Defaults to "q1 q2 q3 q4 q4a q4b q5 qexpr".
  SUBSET_ROWS         Rows for subset scale. Defaults to 10000.
  LOAD_PIPELINE_DEPTH Prepared batches queued ahead of InsertBatch. Defaults to
                      1; set to 0 for the serial load control.
  ENGINE_PREPARE_DEPTH Engine preparation ahead of ordered commit: 1 (default)
                      or 0 for the same-input-pipeline engine control.
  ENGINE_PREPARE_MAX_BYTES Shared source and engine reservation limit. Defaults to 4831838208 (4.5 GiB).
  TRIES               Query attempts per cell. Defaults to 1 for
                      one_shot_end_to_end and first_touch_after_open; defaults
                      to 3 otherwise.
  DUCKDB_RESULTS_DIR  DuckDB result JSON directory for report import.
                      Defaults to empty so reports only include this run.
  DUCKDB_SCALES       DuckDB scales to import, comma-separated or all.
                      Defaults to 1m,10m.
  CLICKHOUSE_RESULTS_DIR
                      ClickHouse result JSON directory for report import.
                      Defaults to empty.
  CLICKHOUSE_SCALES   ClickHouse scales to import, comma-separated or all.
                      Defaults to 1m,10m.
  COMPACT_AFTER_LOAD  Set to 1/true/yes/on to run full TreeDB compaction after
                      loading and before queries. Defaults to 0.
  VALIDATE_RECONSTRUCTION
                      Set to 1/true/yes/on to validate full-data column-store
                      reconstruction for column-store-full layouts. Defaults to 0.
  ALLOW_ERRORS        Set to 1/true/yes/on to skip malformed JSON input rows
                      before TreeDB insertion. Defaults to 0.
Flags:
  -h, --help          Show this help.

The matrix runner never accepts partial input. If DATA_DIR has fewer input rows
than requested, the run fails. With ALLOW_ERRORS=1, malformed JSON rows may be
skipped and reflected in the loaded-row count. Use SUBSET_ROWS=6 only for the
checked-in smoke fixture, or DATA_DIR="$HOME/data/bluesky" for downloaded
JSONBench data.

The default suite is intentionally strict minimal JSON: q1..q5 plus qexpr each
load only the fields needed for that query. Full-document cells are available with
SUITE=full or SUITE=all. The collection harness opens TreeDB with the cached
leaf-log backend so full-document data roots can store oversized documents
through persistent value-log pointers.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -allow-short-data|--allow-short-data)
      echo "-allow-short-data has been removed; this benchmark must load exactly the requested rows." >&2
      echo "Use SUBSET_ROWS=6 for ./testdata/bluesky, or DATA_DIR=\"$HOME/data/bluesky\" for real data." >&2
      exit 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

mkdir -p "$OUT_DIR"
if [[ -z "$JSONBENCH_BIN" ]]; then
  mkdir -p "$OUT_DIR/bin"
  JSONBENCH_BIN="$OUT_DIR/bin/jsonbench_treedb"
  go build -o "$JSONBENCH_BIN" ./cmd/jsonbench_treedb
fi

case "$SUITE" in
  minimal|full|all)
    ;;
  *)
    echo "unknown SUITE: $SUITE (expected minimal, full, or all)" >&2
    exit 2
    ;;
esac

run_cell() {
  local scale="$1"
  local format="$2"
  local storage_layout="$3"
  local projection="$4"
  local queries="$5"
  local rows_arg=()
  local cell_scale="$scale"
  local row_label="$scale"
  if [[ "$scale" == "subset" ]]; then
    cell_scale="rows${SUBSET_ROWS}"
    row_label="${SUBSET_ROWS} rows requested"
    rows_arg=(-rows "$SUBSET_ROWS")
  fi

  local cell="${cell_scale}_${storage_layout}_${QUERY_MODE}_${METADATA_MODE}_${format}_${projection}_${queries//,/_}"
  local compact_arg=()
  local compact_suffix=""
  local validate_arg=()
  local allow_errors_arg=()
  case "$COMPACT_AFTER_LOAD" in
    1|true|TRUE|yes|YES|on|ON)
      compact_arg=(-compact-after-load)
      compact_suffix="_compacted"
      ;;
    0|false|FALSE|no|NO|off|OFF|"")
      ;;
    *)
      echo "invalid COMPACT_AFTER_LOAD=$COMPACT_AFTER_LOAD (expected 0/1)" >&2
      exit 2
      ;;
  esac
  case "$VALIDATE_RECONSTRUCTION" in
    1|true|TRUE|yes|YES|on|ON)
      case "$storage_layout" in
        column-store-full|column-store-full-prepared|column-shredded|row-with-column-sidecars|hybrid-row-column-prepared)
          validate_arg=(-validate-reconstruction)
          ;;
      esac
      ;;
    0|false|FALSE|no|NO|off|OFF|"")
      ;;
    *)
      echo "invalid VALIDATE_RECONSTRUCTION=$VALIDATE_RECONSTRUCTION (expected 0/1)" >&2
      exit 2
      ;;
  esac
  case "$ALLOW_ERRORS" in
    1|true|TRUE|yes|YES|on|ON)
      allow_errors_arg=(-allow-errors)
      ;;
    0|false|FALSE|no|NO|off|OFF|"")
      ;;
    *)
      echo "invalid ALLOW_ERRORS=$ALLOW_ERRORS (expected 0/1)" >&2
      exit 2
      ;;
  esac
  cell="${cell}${compact_suffix}"
  cell="${cell//\//_}"
  local cell_dir="$OUT_DIR/$cell"
  mkdir -p "$cell_dir"
  echo "==> $cell ($row_label)"
  local cmd=(
    "$JSONBENCH_BIN" run
    -data-dir "$DATA_DIR" \
    -db-dir "$cell_dir/db" \
    -reset \
    -scale "$scale"
  )
  if [[ ${#rows_arg[@]} -gt 0 ]]; then
    cmd+=("${rows_arg[@]}")
  fi
  cmd+=(
    -format "$format" \
    -storage-layout "$storage_layout" \
    -query-mode "$QUERY_MODE" \
    -metadata-mode "$METADATA_MODE" \
    -projection "$projection" \
    -queries "$queries" \
    -batch-size "$BATCH_SIZE" \
    -load-pipeline-depth "$LOAD_PIPELINE_DEPTH" \
    -engine-prepare-depth "$ENGINE_PREPARE_DEPTH" \
    -engine-prepare-max-bytes "$ENGINE_PREPARE_MAX_BYTES" \
    -tries "$TRIES" \
    -profile "$PROFILE" \
    -data-root "$DATA_ROOT"
  )
  if [[ ${#compact_arg[@]} -gt 0 ]]; then
    cmd+=("${compact_arg[@]}")
  fi
  if [[ ${#validate_arg[@]} -gt 0 ]]; then
    cmd+=("${validate_arg[@]}")
  fi
  if [[ ${#allow_errors_arg[@]} -gt 0 ]]; then
    cmd+=("${allow_errors_arg[@]}")
  fi
  local cell_id
  cell_id="$(basename "$cell_dir")"
  if [[ -n "$LOAD_PROFILE_DIR" ]]; then
    cmd+=(-load-profile-dir "$LOAD_PROFILE_DIR/$cell_id")
  fi
  if [[ -n "$PREPARE_PROFILE_DIR" ]]; then
    cmd+=(-prepare-profile-dir "$PREPARE_PROFILE_DIR/$cell_id")
  fi
  if [[ -n "$QUERY_PROFILE_DIR" ]]; then
    cmd+=(-query-profile-dir "$QUERY_PROFILE_DIR/$cell_id")
  fi
  cmd+=(
    -out "$cell_dir/result.json"
  )
  "${cmd[@]}"
}

for scale in $SCALES; do
  for format in $FORMATS; do
    for storage_layout in $STORAGE_LAYOUTS; do
      case "$storage_layout" in
        row|row-with-column-sidecars|hybrid-row-column-prepared)
          if [[ "$format" != "json" && "$format" != "template-v1" ]]; then
            echo "skip format=$format for storage_layout=$storage_layout (supports json or template-v1)" >&2
            continue
          fi
          ;;
        *)
          if [[ "$format" != "json" ]]; then
            echo "skip format=$format for storage_layout=$storage_layout (column-store supports json only)" >&2
            continue
          fi
          ;;
      esac
      if [[ "$SUITE" == "full" || "$SUITE" == "all" ]]; then
        case "$storage_layout" in
          row|row-with-column-sidecars|hybrid-row-column-prepared|column-shredded|column-store-full|column-store-full-prepared)
            run_cell "$scale" "$format" "$storage_layout" "full" "all"
            ;;
          *)
            echo "skip full suite for storage_layout=$storage_layout (use row, row-with-column-sidecars, column-shredded, column-store-full, or column-store-full-prepared for full-data cells)" >&2
            ;;
        esac
      fi
      if [[ "$SUITE" == "minimal" || "$SUITE" == "all" ]]; then
        case "$storage_layout" in
          row-with-column-sidecars|hybrid-row-column-prepared|column-shredded|column-store-full|column-store-full-prepared)
            echo "skip minimal suite for storage_layout=$storage_layout (requires -projection full)" >&2
            ;;
          *)
            for query in $QUERY_CELLS; do
              run_cell "$scale" "$format" "$storage_layout" "$query" "$query"
            done
            ;;
        esac
      fi
    done
  done
done

"$JSONBENCH_BIN" report \
  -results-dir "$OUT_DIR" \
  -duckdb-results-dir "$DUCKDB_RESULTS_DIR" \
  -duckdb-scales "$DUCKDB_SCALES" \
  -clickhouse-results-dir "$CLICKHOUSE_RESULTS_DIR" \
  -clickhouse-scales "$CLICKHOUSE_SCALES" \
  -out "$OUT_DIR/report.md" \
  -json-out "$OUT_DIR/report.json"

echo "$OUT_DIR/report.md"
