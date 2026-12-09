package main

import (
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	storageLayoutRow                         = "row"
	storageLayoutRowWithColumnSidecars       = "row-with-column-sidecars"
	storageLayoutColumnShredded              = "column-shredded"
	storageLayoutColumnStore                 = "column-store"
	storageLayoutColumnStorePrepared         = "column-store-prepared"
	storageLayoutColumnStorePreparedMetadata = "column-store-prepared-metadata"
	storageLayoutColumnStoreFull             = "column-store-full"
	storageLayoutColumnStoreFullPrepared     = "column-store-full-prepared"
	storageLayoutHybridRowColumnPrepared     = "hybrid-row-column-prepared"

	queryModeOneShotEndToEnd     = "one_shot_end_to_end"
	queryModeColdPerQuery        = "cold_per_query"
	queryModeSessionRounds       = "session_rounds"
	queryModeFirstTouchAfterOpen = "first_touch_after_open"
	queryModeHotPreparedRun      = "hot_prepared_run"

	metadataModeAutoAggregateMetadata = "auto_aggregate_metadata"
	metadataModeNoAggregateMetadata   = "no_aggregate_metadata"

	columnStoreQ1AggregateMetadataName   = "event_count"
	columnStoreQ3AggregateMetadataName   = "feed_event_hour_count"
	columnStoreTopKAggregateMetadataName = "min_time_us"
)

func normalizeStorageLayout(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", storageLayoutRow, "row-only", "row_only", "rows", "row-store", "rowstore":
		return storageLayoutRow, nil
	case storageLayoutRowWithColumnSidecars, "row_with_column_sidecars", "column-full", "column_full":
		return storageLayoutRowWithColumnSidecars, nil
	case storageLayoutColumnShredded, "column_shredded":
		return storageLayoutColumnShredded, nil
	case storageLayoutColumnStore, "column", "columns", "column_store", "columnstore":
		return storageLayoutColumnStore, nil
	case storageLayoutColumnStorePrepared, "column_store_prepared", "column-store-prepared-scan", "column_store_prepared_scan":
		return storageLayoutColumnStorePrepared, nil
	// Keep the dashed constants above as canonical output names; underscore and
	// shorter aggmeta aliases are accepted only for interactive shell convenience.
	case storageLayoutColumnStorePreparedMetadata, "column_store_prepared_metadata", "column-store-prepared-aggmeta", "column_store_prepared_aggmeta", "column-store-aggmeta", "column_store_aggmeta":
		return storageLayoutColumnStorePreparedMetadata, nil
	case storageLayoutColumnStoreFull, "column_store_full", "column-store-retained", "column_store_retained", "column-store-full-direct", "column_store_full_direct":
		return storageLayoutColumnStoreFull, nil
	case storageLayoutColumnStoreFullPrepared, "column_store_full_prepared", "column-store-retained-prepared", "column_store_retained_prepared", "column-store-full-prepared-scan", "column_store_full_prepared_scan":
		return storageLayoutColumnStoreFullPrepared, nil
	case storageLayoutHybridRowColumnPrepared, "hybrid_row_column_prepared", "hybrid", "hybrid-row-column", "hybrid_row_column", "htap":
		return storageLayoutHybridRowColumnPrepared, nil
	default:
		return "", fmt.Errorf("unsupported -storage-layout %q", raw)
	}
}

func normalizeRowCompression(raw string) (collections.RowStoreCompressionMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(collections.RowStoreCompressionDefaultLZ4):
		return collections.RowStoreCompressionDefaultLZ4, nil
	case string(collections.RowStoreCompressionOuterLeafZSTD), "outer_zstd":
		return collections.RowStoreCompressionOuterLeafZSTD, nil
	case string(collections.RowStoreCompressionOuterLeafDictZSTD), "outer_dict_zstd":
		return collections.RowStoreCompressionOuterLeafDictZSTD, nil
	case string(collections.RowStoreCompressionMicroblockZSTD), "microblock_zstd":
		return collections.RowStoreCompressionMicroblockZSTD, nil
	case string(collections.RowStoreCompressionMicroblockDictZSTD), "microblock_dict_zstd":
		return collections.RowStoreCompressionMicroblockDictZSTD, nil
	default:
		return "", fmt.Errorf("unsupported -row-compression %q", raw)
	}
}

func effectiveRowCompression(cfg runConfig) (collections.RowStoreCompressionMode, error) {
	mode, err := normalizeRowCompression(cfg.RowCompression)
	if err != nil {
		return "", err
	}
	if mode == collections.RowStoreCompressionDefaultLZ4 && cfg.RowMicroblocks {
		return collections.RowStoreCompressionMicroblockZSTD, nil
	}
	return mode, nil
}

func normalizeQueryMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", queryModeOneShotEndToEnd, "one-shot", "one_shot", "oneshot", "one-shot-end-to-end":
		return queryModeOneShotEndToEnd, nil
	case queryModeColdPerQuery, "cold-per-query", "cold_open", "cold-open", "cold":
		return queryModeColdPerQuery, nil
	case queryModeSessionRounds, "session-rounds", "rounds":
		return queryModeSessionRounds, nil
	case queryModeFirstTouchAfterOpen, "first-touch", "first_touch", "first-touch-after-open":
		return queryModeFirstTouchAfterOpen, nil
	case queryModeHotPreparedRun, "hot-prepared", "hot_prepared", "prepared", "prepared_run":
		return queryModeHotPreparedRun, nil
	default:
		return "", fmt.Errorf("unsupported -query-mode %q", raw)
	}
}

func normalizeMetadataMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", metadataModeAutoAggregateMetadata, "auto", "aggregate_metadata", "aggmeta":
		return metadataModeAutoAggregateMetadata, nil
	case metadataModeNoAggregateMetadata, "no-aggregate-metadata", "no_aggmeta", "no-aggmeta", "scan":
		return metadataModeNoAggregateMetadata, nil
	default:
		return "", fmt.Errorf("unsupported -metadata-mode %q", raw)
	}
}

func validateStorageLayoutConfig(cfg runConfig) error {
	if !isColumnStoreLayout(cfg.StorageLayout) {
		return nil
	}
	if isRowWithColumnSidecarsLayout(cfg.StorageLayout) {
		if cfg.Format != "json" && cfg.Format != "template-v1" {
			return fmt.Errorf("-storage-layout %s supports -format json or template-v1 only", cfg.StorageLayout)
		}
	} else if cfg.Format != "json" {
		return fmt.Errorf("-storage-layout %s currently supports -format json only", cfg.StorageLayout)
	}
	if isFullDataColumnStoreLayout(cfg.StorageLayout) {
		if cfg.Projection != "full" {
			return fmt.Errorf("-storage-layout %s requires -projection full, got %q", cfg.StorageLayout, cfg.Projection)
		}
		return nil
	}
	if cfg.Projection == "full" {
		return fmt.Errorf("-storage-layout %s requires a query projection (q1..q5 plus q4a/q4b/qexpr), not full", cfg.StorageLayout)
	}
	if len(cfg.Queries) != 1 {
		return fmt.Errorf("-storage-layout %s uses query-shaped column fixtures; pass exactly one -queries value", cfg.StorageLayout)
	}
	if cfg.Projection != cfg.Queries[0] {
		return fmt.Errorf("-storage-layout %s requires -projection to match -queries (got projection %q, query %q)", cfg.StorageLayout, cfg.Projection, cfg.Queries[0])
	}
	return nil
}

func isRowWithColumnSidecarsLayout(layout string) bool {
	return layout == storageLayoutRowWithColumnSidecars || layout == storageLayoutHybridRowColumnPrepared
}

func isShreddedPreparedColumnLayout(layout string) bool {
	return layout == storageLayoutColumnShredded || layout == storageLayoutColumnStoreFullPrepared
}

func isColumnStoreLayout(layout string) bool {
	switch layout {
	case storageLayoutRowWithColumnSidecars, storageLayoutColumnShredded, storageLayoutColumnStore, storageLayoutColumnStorePrepared, storageLayoutColumnStorePreparedMetadata, storageLayoutColumnStoreFull, storageLayoutColumnStoreFullPrepared, storageLayoutHybridRowColumnPrepared:
		return true
	default:
		return false
	}
}

func isFullDataColumnStoreLayout(layout string) bool {
	return layout == storageLayoutColumnStoreFull || isShreddedPreparedColumnLayout(layout) || isRowWithColumnSidecarsLayout(layout)
}

func isPreparedColumnStoreLayout(layout string) bool {
	return layout == storageLayoutColumnStorePrepared || layout == storageLayoutColumnStorePreparedMetadata || isShreddedPreparedColumnLayout(layout) || isRowWithColumnSidecarsLayout(layout)
}

func isFullPreparedColumnStoreLayout(layout string) bool {
	return isShreddedPreparedColumnLayout(layout) || isRowWithColumnSidecarsLayout(layout)
}

func columnStoreUsesAggregateMetadata(layout, query string) bool {
	_, ok := columnStoreAggregateMetadataNameForQuery(layout, query)
	return ok
}

func columnStoreRequestUsesAggregateMetadata(cfg runConfig, query string) bool {
	if cfg.MetadataMode == metadataModeNoAggregateMetadata {
		return false
	}
	return columnStoreUsesAggregateMetadata(cfg.StorageLayout, query)
}

func columnStoreAggregateMetadataNameForQuery(layout, query string) (string, bool) {
	switch layout {
	case storageLayoutColumnStorePreparedMetadata:
		switch query {
		case "q4", "q4a", "q4b", "q5":
			return columnStoreTopKAggregateMetadataName, true
		default:
			return "", false
		}
	case storageLayoutColumnShredded, storageLayoutColumnStoreFullPrepared, storageLayoutRowWithColumnSidecars, storageLayoutHybridRowColumnPrepared:
		switch query {
		case "q1":
			return columnStoreQ1AggregateMetadataName, true
		case "q3":
			return columnStoreQ3AggregateMetadataName, true
		default:
			return "", false
		}
	default:
		return "", false
	}
}

func columnStoreRequestsBoundedTopK(layout, query string) bool {
	switch query {
	case "q4", "q4a", "q4b", "q5":
		return layout == storageLayoutColumnStorePreparedMetadata || isFullPreparedColumnStoreLayout(layout)
	default:
		return false
	}
}

func treeDBEngineName(cfg runConfig) string {
	switch cfg.StorageLayout {
	case storageLayoutColumnStore:
		return "treedb-collections-column-store-direct-go"
	case storageLayoutColumnStorePrepared:
		return "treedb-collections-column-store-prepared-scan-go"
	case storageLayoutColumnStorePreparedMetadata:
		return "treedb-collections-column-store-prepared-metadata-direct-go"
	case storageLayoutColumnStoreFull:
		return "treedb-collections-column-store-full-direct-go"
	case storageLayoutColumnShredded:
		return "treedb-collections-column-shredded-go"
	case storageLayoutColumnStoreFullPrepared:
		return "treedb-collections-column-store-full-prepared-metadata-go"
	case storageLayoutRowWithColumnSidecars:
		return "treedb-collections-row-with-column-sidecars-go"
	case storageLayoutHybridRowColumnPrepared:
		return "treedb-collections-hybrid-row-column-prepared-go"
	default:
		return "treedb-collections-direct-go"
	}
}

func runNotes(cfg runConfig) []string {
	rowMode, err := effectiveRowCompression(cfg)
	if err != nil {
		rowMode = collections.RowStoreCompressionDefaultLZ4
	}
	if !isColumnStoreLayout(cfg.StorageLayout) {
		var notes []string
		if rowMode != collections.RowStoreCompressionDefaultLZ4 {
			notes = append(notes, fmt.Sprintf("storage_layout=%s stores full primary _id documents in format=%s with row_compression=%s.", cfg.StorageLayout, cfg.Format, rowMode))
		}
		if cfg.AllowErrors {
			notes = append(notes, "allow-errors skips malformed JSON input rows before TreeDB insertion to match ClickHouse JSONAsObject allow-errors comparison runs.")
		}
		return notes
	}
	var inputNotes []string
	if cfg.AllowErrors {
		inputNotes = append(inputNotes, "allow-errors skips malformed JSON input rows before TreeDB insertion to match ClickHouse JSONAsObject allow-errors comparison runs.")
	}
	if isFullDataColumnStoreLayout(cfg.StorageLayout) {
		var notes []string
		if isRowWithColumnSidecarsLayout(cfg.StorageLayout) {
			notes = []string{
				fmt.Sprintf("storage_layout=%s stores full primary _id documents in format=%s (row_compression=%s) alongside projected typed column sidecars for JSONBench hot-path columns.", cfg.StorageLayout, cfg.Format, rowMode),
				fmt.Sprintf("storage_layout=%s serves _id point reads directly from the primary row store and analytical queries from projected column sidecars.", cfg.StorageLayout),
				fmt.Sprintf("storage_layout=%s forces TreeDB durable command-WAL mode because current column-store publication requires it.", cfg.StorageLayout),
				"full-data column-store cells do not use load-time sentinel masking; q2/q3/q4/q4a/q4b/q5 predicates are evaluated as real physical predicates or predicate-qualified aggregate metadata; qexpr scans/evaluates typed time_us cells.",
			}
		} else {
			notes = []string{
				fmt.Sprintf("storage_layout=%s stores full source JSON by retaining non-declared fields and declaring JSONBench hot-path columns in TreeDB typed column parts.", cfg.StorageLayout),
				fmt.Sprintf("storage_layout=%s reconstructs documents from retained JSON plus typed columns; query timing uses physical column queries, not document reconstruction.", cfg.StorageLayout),
				fmt.Sprintf("storage_layout=%s forces TreeDB durable command-WAL mode because current column-store publication requires it.", cfg.StorageLayout),
				"full-data column-store cells do not use load-time sentinel masking; q2/q3/q4/q4a/q4b/q5 predicates are evaluated as real physical predicates or predicate-qualified aggregate metadata; qexpr scans/evaluates typed time_us cells.",
			}
		}
		notes = append(notes, inputNotes...)
		if isFullPreparedColumnStoreLayout(cfg.StorageLayout) {
			if cfg.MetadataMode == metadataModeNoAggregateMetadata {
				notes = append(notes, fmt.Sprintf("%s with no_aggregate_metadata declares no aggregate metadata, reopens the database, builds one query-ready base generation from recovery-authoritative typed-column parts outside timed query attempts, and routes q1-q5 plus qexpr through encoded base-plus-delta execution. hot_prepared_run also opens each exact physical runner outside timed attempts; generation preparation time, memory bounds, allocation/copy accounting, and output bytes are reported separately.", cfg.StorageLayout))
			} else {
				notes = append(notes, fmt.Sprintf("%s with auto_aggregate_metadata declares compact low-cardinality aggregate metadata for q1 (event_count) and q3 (feed_event_hour_count), builds one query-ready base generation from recovery-authoritative typed-column parts outside timed query attempts, and routes q2, q4, q5, and qexpr through encoded base-plus-delta execution. hot_prepared_run also opens each exact physical runner outside timed attempts; generation preparation time, memory bounds, allocation/copy accounting, and output bytes are reported separately.", cfg.StorageLayout))
			}
		}
		return notes
	}
	notes := []string{
		fmt.Sprintf("storage_layout=%s stores declared projection fields in TreeDB physical column row assets with retained_payload=none.", cfg.StorageLayout),
		fmt.Sprintf("storage_layout=%s forces TreeDB durable command-WAL mode because current column-store publication requires it.", cfg.StorageLayout),
		"q3/q4/q4a/q4b/q5 column-store cells use physical dictionary predicates when supported; q4/q4a/q4b/q5 aggregate-metadata cells still use load-time sentinel masking for metadata semantics; qexpr scans/evaluates typed time_us cells; q2 remains sentinel-masked.",
	}
	notes = append(notes, inputNotes...)
	if cfg.StorageLayout == storageLayoutColumnStorePrepared {
		notes = append(notes, "column-store-prepared declares prepared storage assets and scans base column rows; one_shot_end_to_end and first_touch_after_open use direct physical query APIs, while hot_prepared_run prepares exact physical runners outside timed attempts. It does not declare aggregate metadata.")
	}
	if cfg.StorageLayout == storageLayoutColumnStorePreparedMetadata {
		notes = append(notes, "column-store-prepared-metadata declares prepared storage assets; one_shot_end_to_end and first_touch_after_open use direct physical query APIs, while hot_prepared_run prepares exact physical runners outside timed attempts. Only q4/q4a/q4b/q5 declare and use aggregate metadata named min_time_us.")
	}
	for _, q := range cfg.Queries {
		if q == "q3" {
			notes = append(notes, "q3 uses TreeDB's physical grouped-hour reducer over dictionary and int64 column sidecars.")
			break
		}
	}
	return notes
}

func columnSidecarConfigForRun(cfg runConfig) (*collections.ProjectedColumnSidecarsConfig, error) {
	fields := []string{"event", "did", "kind", "operation", "time_us"}
	columns := make([]collections.ColumnStoreColumn, 0, len(fields))
	var sortKey []collections.ColumnSortKey
	for _, field := range fields {
		col, err := columnStoreColumnForField(field, true)
		if err != nil {
			return nil, err
		}
		columns = append(columns, col)
		if field == "time_us" {
			sortKey = []collections.ColumnSortKey{{Column: "time_us"}}
		}
	}
	var aggMeta []collections.ColumnAggregateMetadata
	if cfg.MetadataMode != metadataModeNoAggregateMetadata {
		aggMeta = columnStoreFullPreparedAggregateMetadata()
	}
	return &collections.ProjectedColumnSidecarsConfig{
		Columns:           columns,
		SortKey:           sortKey,
		AggregateMetadata: aggMeta,
		ProfileSupport:    collections.ColumnStoreProfileBenchmarkRelaxed,
	}, nil
}

func columnStoreConfigForRun(cfg runConfig) (*collections.ColumnStoreConfig, error) {
	if isRowWithColumnSidecarsLayout(cfg.StorageLayout) {
		sidecars, err := columnSidecarConfigForRun(cfg)
		if err != nil {
			return nil, err
		}
		docFormat, err := collectionFormat(cfg.Format)
		if err != nil {
			return nil, err
		}
		colCfg := collections.NewProjectedColumnSidecarConfigForFormat(
			docFormat,
			sidecars.Columns,
			sidecars.SortKey,
			sidecars.AggregateMetadata,
		)
		colCfg.ProfileSupport = sidecars.ProfileSupport
		return colCfg, nil
	}
	colCfg, err := columnStoreConfigForProjection(cfg.Projection, cfg.StorageLayout, cfg.RetainedPayloadEncoding)
	if err != nil || colCfg == nil {
		return colCfg, err
	}
	if cfg.MetadataMode == metadataModeNoAggregateMetadata && isFullPreparedColumnStoreLayout(cfg.StorageLayout) {
		colCfg.AggregateMetadata = nil
	}
	if cfg.OmitPrimaryKeyIndex {
		colCfg.OmitPrimaryKeyIndex = true
	}
	return colCfg, nil
}

func columnStoreConfigForProjection(projection, storageLayout, retainedPayloadEncoding string) (*collections.ColumnStoreConfig, error) {
	fields, err := projectionFields(projection)
	if err != nil {
		return nil, err
	}
	retainedEncoding, hasRetainedEncoding, err := columnStoreRetainedPayloadEncodingOverride(retainedPayloadEncoding)
	if err != nil {
		return nil, err
	}
	fullData := isFullDataColumnStoreLayout(storageLayout)
	if fullData {
		fields = []string{"event", "did", "kind", "operation", "time_us"}
	}
	if len(fields) == 0 {
		return nil, fmt.Errorf("column-store layout requires a query projection, not %q", projection)
	}
	columns := make([]collections.ColumnStoreColumn, 0, len(fields))
	var sortKey []collections.ColumnSortKey
	for _, field := range fields {
		col, err := columnStoreColumnForField(field, fullData)
		if err != nil {
			return nil, err
		}
		if projection == "qexpr" && field == "time_us" {
			col.Owner = collections.TypedStorageOwnerColumnPart
		}
		columns = append(columns, col)
		if field == "time_us" {
			sortKey = []collections.ColumnSortKey{{Column: "time_us"}}
		}
	}
	if isRowWithColumnSidecarsLayout(storageLayout) {
		cfg := collections.NewProjectedColumnSidecarConfig(columns, sortKey, columnStoreFullPreparedAggregateMetadata())
		cfg.ProfileSupport = collections.ColumnStoreProfileBenchmarkRelaxed
		return cfg, nil
	}
	cfg := &collections.ColumnStoreConfig{
		Enabled:         true,
		RetainedPayload: collections.ColumnRetainedPayloadNone,
		Reconstruction:  collections.ColumnReconstructionRetainedPayloadAndColumns,
		ProfileSupport:  collections.ColumnStoreProfileBenchmarkRelaxed,
		Columns:         columns,
		SortKey:         sortKey,
	}
	if fullData {
		cfg.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
		if hasRetainedEncoding {
			cfg.RetainedPayloadEncoding = retainedEncoding
		}
	}
	if fullData && isShreddedPreparedColumnLayout(storageLayout) {
		cfg.AggregateMetadata = columnStoreFullPreparedAggregateMetadata()
	} else if name, ok := columnStoreAggregateMetadataNameForQuery(storageLayout, projection); ok {
		cfg.AggregateMetadata = []collections.ColumnAggregateMetadata{{
			Name:        name,
			Column:      "time_us",
			GroupColumn: "did",
			Kind:        collections.ColumnAggregateMin,
		}}
	}
	return cfg, nil
}

func columnStoreFullPreparedAggregateMetadata() []collections.ColumnAggregateMetadata {
	return []collections.ColumnAggregateMetadata{
		{
			Name:        columnStoreQ1AggregateMetadataName,
			GroupColumn: "event",
			Kind:        collections.ColumnAggregateCount,
		},
		{
			Name:        columnStoreQ3AggregateMetadataName,
			Column:      "time_us",
			GroupColumn: "event",
			Kind:        collections.ColumnAggregateGroupHourCount,
			Predicates:  columnStoreQ3Predicates(),
		},
	}
}

func columnStoreRetainedPayloadEncodingOverride(raw string) (collections.ColumnRetainedPayloadEncoding, bool, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	switch normalized {
	case "", "default":
		return "", false, nil
	case "json":
		return collections.ColumnRetainedPayloadEncodingJSON, true, nil
	case "template-v1", "template_v1", "templatev1":
		return collections.ColumnRetainedPayloadEncodingTemplateV1, true, nil
	case "semantic-stream-v1", "semantic_stream_v1", "semanticstreamv1":
		return collections.ColumnRetainedPayloadEncodingSemanticStreamV1, true, nil
	default:
		return "", false, fmt.Errorf("unsupported retained payload encoding %q", raw)
	}
}

func columnStoreColumnForField(field string, fullData bool) (collections.ColumnStoreColumn, error) {
	col := collections.ColumnStoreColumn{
		Name:  field,
		Path:  field,
		Owner: collections.TypedStorageOwnerRowAsset,
	}
	if fullData {
		col.Owner = collections.TypedStorageOwnerColumnPart
		switch field {
		case "event":
			col.Path = "commit.collection"
		case "operation":
			col.Path = "commit.operation"
		}
	}
	switch field {
	case "event", "did", "kind", "operation":
		col.ValueType = collections.ColumnStoreValueString
		col.Dictionary = true
		col.Nullable = fullData
		return col, nil
	case "time_us":
		col.ValueType = collections.ColumnStoreValueInt64
		return col, nil
	default:
		return collections.ColumnStoreColumn{}, fmt.Errorf("unsupported column-store projection field %q", field)
	}
}

func applyColumnStoreQueryMask(fields *extractedFields, projection, storageLayout string) {
	if fields == nil {
		return
	}
	switch projection {
	case "q2":
		if fields.Kind != "commit" || fields.Operation != "create" {
			fields.Event = ""
			fields.DID = ""
		}
	case "q4", "q4a", "q4b", "q5":
		if columnStoreUsesAggregateMetadata(storageLayout, projection) && (fields.Kind != "commit" || fields.Operation != "create" || fields.Event != "app.bsky.feed.post") {
			fields.DID = ""
		}
	}
}
