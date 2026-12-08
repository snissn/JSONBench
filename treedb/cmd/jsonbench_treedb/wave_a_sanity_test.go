package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestWaveACanonicalAndLegacyStorageLayoutAndCompressionParsing(t *testing.T) {
	layoutCases := []struct {
		raw  string
		want string
	}{
		{"", storageLayoutRow},
		{"row", storageLayoutRow},
		{"row-only", storageLayoutRow},
		{"row_only", storageLayoutRow},
		{"rows", storageLayoutRow},
		{"row-store", storageLayoutRow},
		{"rowstore", storageLayoutRow},
		{"row-with-column-sidecars", storageLayoutRowWithColumnSidecars},
		{"row_with_column_sidecars", storageLayoutRowWithColumnSidecars},
		{"column-full", storageLayoutRowWithColumnSidecars},
		{"column_full", storageLayoutRowWithColumnSidecars},
		{"ROW-WITH-COLUMN-SIDECARS", storageLayoutRowWithColumnSidecars},
		{"hybrid-row-column-prepared", storageLayoutHybridRowColumnPrepared},
		{"htap", storageLayoutHybridRowColumnPrepared},
		{"column-shredded", storageLayoutColumnShredded},
		{"column_shredded", storageLayoutColumnShredded},
		{"column-store-full-prepared", storageLayoutColumnStoreFullPrepared},
	}
	for _, tc := range layoutCases {
		got, err := normalizeStorageLayout(tc.raw)
		if err != nil {
			t.Fatalf("normalizeStorageLayout(%q) err=%v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("normalizeStorageLayout(%q)=%q want %q", tc.raw, got, tc.want)
		}
	}

	compressionCases := []struct {
		raw  string
		want collections.RowStoreCompressionMode
	}{
		{"", collections.RowStoreCompressionDefaultLZ4},
		{"default", collections.RowStoreCompressionDefaultLZ4},
		{"  DEFAULT  ", collections.RowStoreCompressionDefaultLZ4},
		{"outer-zstd", collections.RowStoreCompressionOuterLeafZSTD},
		{"OUTER-ZSTD", collections.RowStoreCompressionOuterLeafZSTD},
		{"outer-dict-zstd", collections.RowStoreCompressionOuterLeafDictZSTD},
		{"microblock-zstd", collections.RowStoreCompressionMicroblockZSTD},
		{"microblock-dict-zstd", collections.RowStoreCompressionMicroblockDictZSTD},
	}
	for _, tc := range compressionCases {
		got, err := normalizeRowCompression(tc.raw)
		if err != nil {
			t.Fatalf("normalizeRowCompression(%q) err=%v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("normalizeRowCompression(%q)=%q want %q", tc.raw, got, tc.want)
		}
	}
	if _, err := normalizeRowCompression("bogus-codec"); err == nil {
		t.Fatalf("expected error for unknown -row-compression value")
	}

	// Legacy -row-microblocks maps to microblock-zstd when -row-compression is empty/default.
	cfg, err := parseRunFlags([]string{
		"-storage-layout", "row",
		"-row-microblocks",
	})
	if err != nil {
		t.Fatalf("parseRunFlags -row-microblocks: %v", err)
	}
	if cfg.RowCompression != string(collections.RowStoreCompressionMicroblockZSTD) {
		t.Fatalf("RowCompression=%q want %q", cfg.RowCompression, collections.RowStoreCompressionMicroblockZSTD)
	}
	if cfg.RowDictID != 0 {
		t.Fatalf("RowDictID=%d want 0", cfg.RowDictID)
	}
	if _, err := parseRunFlags([]string{
		"-storage-layout", "row",
		"-row-dict-id", "42",
	}); err == nil || !strings.Contains(err.Error(), "-row-dict-id > 0 is not yet supported") {
		t.Fatalf("expected nonzero -row-dict-id error, got %v", err)
	}

	// row-with-column-sidecars allows both json and template-v1.
	for _, format := range []string{"json", "template-v1"} {
		parsed, err := parseRunFlags([]string{
			"-storage-layout", "row-with-column-sidecars",
			"-format", format,
			"-row-compression", "outer-zstd",
		})
		if err != nil {
			t.Fatalf("parseRunFlags row-with-column-sidecars format=%s: %v", format, err)
		}
		if parsed.StorageLayout != storageLayoutRowWithColumnSidecars {
			t.Fatalf("StorageLayout=%q want %q", parsed.StorageLayout, storageLayoutRowWithColumnSidecars)
		}
		if parsed.RowCompression != string(collections.RowStoreCompressionOuterLeafZSTD) {
			t.Fatalf("RowCompression=%q want %q", parsed.RowCompression, collections.RowStoreCompressionOuterLeafZSTD)
		}
	}
}

func waveASampleBlueskyFixture(t *testing.T) (string, int) {
	t.Helper()
	fixtureDir := t.TempDir()
	lines := []string{
		`{"did":"did:plc:alice","time_us":1700000000000000,"kind":"commit","commit":{"rev":"r1","operation":"create","collection":"app.bsky.feed.post","record":{"text":"hello wave a"}}}`,
		`{"did":"did:plc:bob","time_us":1700003600000000,"kind":"commit","commit":{"rev":"r2","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"post-1"}}}`,
		`{"did":"did:plc:alice","time_us":1700007200000000,"kind":"commit","commit":{"rev":"r3","operation":"create","collection":"app.bsky.feed.post","record":{"text":"second post"}}}`,
		`{"did":"did:plc:carol","time_us":1700010800000000,"kind":"commit","commit":{"rev":"r4","operation":"delete","collection":"app.bsky.feed.post"}}`,
		`{"did":"did:plc:dora","time_us":1700014400000000,"kind":"identity","commit":{"rev":"r5","operation":"create","collection":"app.bsky.graph.follow"}}`,
		`{"did":"did:plc:bob","time_us":1700018000000000,"kind":"commit","commit":{"rev":"r6","operation":"create","collection":"app.bsky.feed.repost"}}`,
		`{"did":"did:plc:erin","time_us":1700021600000000,"kind":"commit","commit":{"rev":"r7","operation":"create","collection":"app.bsky.feed.post","record":{"text":"third post"}}}`,
		`{"did":"did:plc:frank","time_us":1700025200000000,"kind":"commit","commit":{"rev":"r8","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"post-2"}}}`,
		`{"did":"did:plc:alice","time_us":1700028800000000,"kind":"commit","commit":{"rev":"r9","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"post-3"}}}`,
		`{"did":"did:plc:bob","time_us":1700032400000000,"kind":"commit","commit":{"rev":"r10","operation":"create","collection":"app.bsky.feed.post","record":{"text":"bob post"}}}`,
	}
	if err := os.WriteFile(filepath.Join(fixtureDir, "file_0001.json"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	return fixtureDir, len(lines)
}

func assertQueryHashParity(t *testing.T, label string, baseline, got runResult) {
	t.Helper()
	if len(got.Queries) != len(baseline.Queries) {
		t.Fatalf("%s: query count=%d want %d", label, len(got.Queries), len(baseline.Queries))
	}
	for i := range baseline.Queries {
		if got.Queries[i].Name != baseline.Queries[i].Name || got.Queries[i].ResultHash != baseline.Queries[i].ResultHash {
			t.Fatalf("%s: query %s hash=%s want %s", label, got.Queries[i].Name, got.Queries[i].ResultHash, baseline.Queries[i].ResultHash)
		}
	}
}

func TestWaveARowWithColumnSidecarsFormatsCompactAndPointReads(t *testing.T) {
	fixtureDir, rows := waveASampleBlueskyFixture(t)

	rowCfg, err := parseRunFlags([]string{
		"-data-dir", fixtureDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(rows),
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "all",
		"-batch-size", "16",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags baseline row: %v", err)
	}
	baseline, err := runTreeDBBenchmark(rowCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark baseline row: %v", err)
	}

	for _, tc := range []struct {
		format       string
		wantShape    string
		wantEncoding string
	}{
		{
			format:       "json",
			wantShape:    "full-retained-json",
			wantEncoding: string(collections.ColumnRetainedPayloadEncodingJSON),
		},
		{
			format:       "template-v1",
			wantShape:    "full-retained-template-v1",
			wantEncoding: string(collections.ColumnRetainedPayloadEncodingTemplateV1),
		},
	} {
		t.Run(tc.format, func(t *testing.T) {
			cfg, err := parseRunFlags([]string{
				"-data-dir", fixtureDir,
				"-db-dir", t.TempDir(),
				"-reset",
				"-scale", "subset",
				"-rows", itoa(rows),
				"-max-files", "1",
				"-format", tc.format,
				"-storage-layout", "row-with-column-sidecars",
				"-row-compression", "outer-zstd",
				"-compact-after-load",
				"-projection", "full",
				"-queries", "all",
				"-batch-size", "16",
				"-ordinary-insert-batch=false",
				"-engine-prepare-depth", "1",
				"-point-read-samples", "10",
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags %s: %v", tc.format, err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark %s: %v", tc.format, err)
			}
			if res.StorageLayout != storageLayoutRowWithColumnSidecars {
				t.Fatalf("storage_layout=%q want %q", res.StorageLayout, storageLayoutRowWithColumnSidecars)
			}
			if res.RowCompression != string(collections.RowStoreCompressionOuterLeafZSTD) {
				t.Fatalf("row_compression=%q want %q", res.RowCompression, collections.RowStoreCompressionOuterLeafZSTD)
			}
			if res.DataShape != tc.wantShape {
				t.Fatalf("data_shape=%q want %q", res.DataShape, tc.wantShape)
			}
			if res.RetainedPayloadEncoding != tc.wantEncoding {
				t.Fatalf("retained_payload_encoding=%q want %q", res.RetainedPayloadEncoding, tc.wantEncoding)
			}
			if res.Load.EnginePreparePath != "prepared" || res.Load.EnginePreparedBatches == 0 || res.Load.EngineCommittedBatches == 0 {
				t.Fatalf("expected prepared load path for %s, got %+v", tc.format, res.Load)
			}
			if res.Compaction == nil || !res.Compaction.Enabled {
				t.Fatalf("expected compaction result for %s", tc.format)
			}
			if res.PointReadSamples != 10 || res.PointReadMeanUS <= 0 || res.PointReadP50US <= 0 || res.PointReadP99US < res.PointReadP50US || res.PointReadOpsPerSec <= 0 {
				t.Fatalf("unexpected point read metrics for %s: samples=%d mean=%.2f p50=%.2f p99=%.2f ops=%.2f",
					tc.format, res.PointReadSamples, res.PointReadMeanUS, res.PointReadP50US, res.PointReadP99US, res.PointReadOpsPerSec)
			}
			assertQueryHashParity(t, "row-with-column-sidecars/"+tc.format, baseline, res)
		})
	}
}

func TestWaveARowCompressionPresetsAndColumnShreddedParity(t *testing.T) {
	fixtureDir, rows := waveASampleBlueskyFixture(t)

	rowCfg, err := parseRunFlags([]string{
		"-data-dir", fixtureDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(rows),
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "all",
		"-batch-size", "16",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags baseline row: %v", err)
	}
	baseline, err := runTreeDBBenchmark(rowCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark baseline row: %v", err)
	}

	for _, preset := range []string{"outer-zstd", "microblock-zstd"} {
		t.Run("row/"+preset, func(t *testing.T) {
			cfg, err := parseRunFlags([]string{
				"-data-dir", fixtureDir,
				"-db-dir", t.TempDir(),
				"-reset",
				"-scale", "subset",
				"-rows", itoa(rows),
				"-max-files", "1",
				"-format", "json",
				"-storage-layout", "row",
				"-row-compression", preset,
				"-compact-after-load",
				"-projection", "full",
				"-queries", "all",
				"-batch-size", "16",
				"-point-read-samples", "10",
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags row %s: %v", preset, err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark row %s: %v", preset, err)
			}
			if res.RowCompression != preset {
				t.Fatalf("row_compression=%q want %q", res.RowCompression, preset)
			}
			if res.PointReadSamples != 10 || res.PointReadOpsPerSec <= 0 {
				t.Fatalf("unexpected point read metrics for row/%s: samples=%d ops=%.2f", preset, res.PointReadSamples, res.PointReadOpsPerSec)
			}
			assertQueryHashParity(t, "row/"+preset, baseline, res)
		})
	}

	t.Run("column-shredded", func(t *testing.T) {
		cfg, err := parseRunFlags([]string{
			"-data-dir", fixtureDir,
			"-db-dir", t.TempDir(),
			"-reset",
			"-scale", "subset",
			"-rows", itoa(rows),
			"-max-files", "1",
			"-format", "json",
			"-storage-layout", "column-shredded",
			"-projection", "full",
			"-queries", "all",
			"-batch-size", "16",
			"-engine-prepare-depth", "1",
			"-tries", "1",
		})
		if err != nil {
			t.Fatalf("parseRunFlags column-shredded: %v", err)
		}
		res, err := runTreeDBBenchmark(cfg)
		if err != nil {
			t.Fatalf("runTreeDBBenchmark column-shredded: %v", err)
		}
		if res.StorageLayout != storageLayoutColumnShredded {
			t.Fatalf("storage_layout=%q want %q", res.StorageLayout, storageLayoutColumnShredded)
		}
		if res.RetainedPayloadEncoding != string(collections.ColumnRetainedPayloadEncodingSemanticStreamV1) {
			t.Fatalf("retained_payload_encoding=%q want %q", res.RetainedPayloadEncoding, collections.ColumnRetainedPayloadEncodingSemanticStreamV1)
		}
		assertQueryHashParity(t, "column-shredded", baseline, res)
	})
}

func TestWaveAMutableHTAPPrimaryLayoutRowSidecarsParity(t *testing.T) {
	ctx := context.Background()
	initialDocs := []struct {
		id  string
		raw string
	}{
		{"doc-001", `{"did":"did:plc:alice","time_us":1700000000000000,"kind":"commit","commit":{"rev":"r1","operation":"create","collection":"app.bsky.feed.post","record":{"text":"p1"}}}`},
		{"doc-002", `{"did":"did:plc:bob","time_us":1700003600000000,"kind":"commit","commit":{"rev":"r2","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"p1"}}}`},
		{"doc-003", `{"did":"did:plc:alice","time_us":1700007200000000,"kind":"commit","commit":{"rev":"r3","operation":"create","collection":"app.bsky.feed.post","record":{"text":"p2"}}}`},
		{"doc-004", `{"did":"did:plc:carol","time_us":1700010800000000,"kind":"commit","commit":{"rev":"r4","operation":"create","collection":"app.bsky.feed.post","record":{"text":"p3"}}}`},
		{"doc-005", `{"did":"did:plc:dora","time_us":1700014400000000,"kind":"commit","commit":{"rev":"r5","operation":"create","collection":"app.bsky.feed.repost","record":{"subject":"p2"}}}`},
	}
	updatedDoc001 := `{"did":"did:plc:alice","time_us":1700021600000000,"kind":"commit","commit":{"rev":"r1-upd","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"p3"}}}`

	for _, formatName := range []string{"json", "template-v1"} {
		t.Run(formatName, func(t *testing.T) {
			cfg := runConfig{
				DBDir:         t.TempDir(),
				Collection:    defaultCollectionName,
				Format:        formatName,
				StorageLayout: storageLayoutRowWithColumnSidecars,
				MetadataMode:  metadataModeAutoAggregateMetadata,
				Projection:    "full",
				Profile:       "fast",
				DataRoot:      "fast",
			}
			backend, cleanup, err := openBackend(cfg)
			if err != nil {
				t.Fatalf("openBackend(%s): %v", formatName, err)
			}
			defer func() {
				if err := cleanup(); err != nil {
					t.Fatalf("cleanup(%s): %v", formatName, err)
				}
			}()

			manager := collections.NewCollectionManager(backend)
			col, err := createCollection(manager, cfg)
			if err != nil {
				t.Fatalf("createCollection(%s): %v", formatName, err)
			}

			docFormat, err := collectionFormat(formatName)
			if err != nil {
				t.Fatalf("collectionFormat(%s): %v", formatName, err)
			}
			encodeDoc := func(raw string) []byte {
				if docFormat == collections.DocumentFormatTemplateV1 {
					enc, err := collections.EncodeTemplateV1DocumentJSON([]byte(raw))
					if err != nil {
						t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
					}
					return enc
				}
				return []byte(raw)
			}

			ids := make([][]byte, len(initialDocs))
			docs := make([][]byte, len(initialDocs))
			for i, d := range initialDocs {
				ids[i] = []byte(d.id)
				docs[i] = encodeDoc(d.raw)
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(%s): %v", formatName, err)
			}

			// Mutate via Update and Delete to exercise HTAP row+sidecar consistency.
			matched, modified, err := col.Update([]byte("doc-001"), func([]byte) ([]byte, bool, error) {
				return encodeDoc(updatedDoc001), true, nil
			})
			if err != nil || !matched || !modified {
				t.Fatalf("Update(%s) matched=%v modified=%v err=%v", formatName, matched, modified, err)
			}
			if err := col.Delete([]byte("doc-002")); err != nil {
				t.Fatalf("Delete(%s): %v", formatName, err)
			}

			// Compare RunColumnAnalyticalQuery (q1 group count) against primary-row scan.
			proj, err := col.NewRowFieldProjector([]string{"commit.collection"}, collections.RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("NewRowFieldProjector(%s): %v", formatName, err)
			}
			defer func() { _ = proj.Close() }()
			expectedCounts := make(map[string]int)
			var scalars [1]collections.ProjectedScalar
			if _, err := col.ScanDocumentsFunc(100, func(rec collections.DocumentRecord) (bool, error) {
				matched, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return false, err
				}
				if matched && scalars[0].Kind == collections.ProjectedScalarString && len(scalars[0].Bytes) > 0 {
					expectedCounts[string(scalars[0].Bytes)]++
				}
				return true, nil
			}); err != nil {
				t.Fatalf("ScanDocumentsFunc(%s): %v", formatName, err)
			}

			q1Res, err := col.RunColumnAnalyticalQuery(ctx, collections.ColumnPhysicalQueryRequest{
				Kind:        collections.ColumnPhysicalQueryGroupCount,
				GroupColumn: "event",
			})
			if err != nil {
				t.Fatalf("RunColumnAnalyticalQuery(%s): %v", formatName, err)
			}
			if len(q1Res.Groups) != len(expectedCounts) {
				t.Fatalf("RunColumnAnalyticalQuery(%s) groups=%d want %d (got=%+v want=%+v)", formatName, len(q1Res.Groups), len(expectedCounts), q1Res.Groups, expectedCounts)
			}
			for _, g := range q1Res.Groups {
				if expectedCounts[g.Key] != g.Count {
					t.Fatalf("RunColumnAnalyticalQuery(%s) key=%q count=%d want %d", formatName, g.Key, g.Count, expectedCounts[g.Key])
				}
			}
		})
	}
}

func TestWaveAReportPreservesAndDistinguishesRowCompressionPresets(t *testing.T) {
	resultsDir := t.TempDir()
	writeRun := func(name, rowComp string) {
		t.Helper()
		res := runResult{
			SchemaVersion:  schemaVersion,
			System:         "TreeDB",
			Engine:         "treedb-collections-direct-go",
			Scale:          "subset",
			RequestedRows:  10,
			DatasetSize:    10,
			Format:         "json",
			StorageLayout:  storageLayoutRow,
			QueryMode:      queryModeColdPerQuery,
			MetadataMode:   metadataModeAutoAggregateMetadata,
			Projection:     "full",
			Profile:        "durable",
			DataRoot:       "fast",
			RowCompression: rowComp,
			Queries: []queryRun{{
				Name:        "q1",
				FirstSec:    0.01,
				BestSec:     0.01,
				MedianSec:   0.01,
				AttemptsSec: []float64{0.01},
				ResultHash:  "abc123",
			}},
		}
		raw, err := json.Marshal(res)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(resultsDir, name+".json"), raw, 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	writeRun("outer", string(collections.RowStoreCompressionOuterLeafZSTD))
	writeRun("microblock", string(collections.RowStoreCompressionMicroblockZSTD))
	writeRun("default", string(collections.RowStoreCompressionDefaultLZ4))

	rows, err := collectTreeDBRows(resultsDir)
	if err != nil {
		t.Fatalf("collectTreeDBRows: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows=%d want 3", len(rows))
	}

	byComp := make(map[string]reportRow, len(rows))
	for _, r := range rows {
		byComp[r.RowCompression] = r
	}
	outerRow, ok := byComp["outer-zstd"]
	if !ok {
		t.Fatalf("missing outer-zstd row: %+v", rows)
	}
	microRow, ok := byComp["microblock-zstd"]
	if !ok {
		t.Fatalf("missing microblock-zstd row: %+v", rows)
	}
	defRow, ok := byComp["default"]
	if !ok {
		t.Fatalf("missing default row: %+v", rows)
	}
	if outerRow.CompressionMode != "row=outer-zstd" {
		t.Fatalf("outer CompressionMode=%q want %q", outerRow.CompressionMode, "row=outer-zstd")
	}
	if microRow.CompressionMode != "row=microblock-zstd" {
		t.Fatalf("microblock CompressionMode=%q want %q", microRow.CompressionMode, "row=microblock-zstd")
	}
	if defRow.CompressionMode != "not_applicable" {
		t.Fatalf("default CompressionMode=%q want %q", defRow.CompressionMode, "not_applicable")
	}
	if reportRowLayout(outerRow) == reportRowLayout(microRow) {
		t.Fatalf("expected distinct reportRowLayout labels, both=%q", reportRowLayout(outerRow))
	}
	if reportRowLayout(defRow) != "json/full" {
		t.Fatalf("default reportRowLayout=%q want %q", reportRowLayout(defRow), "json/full")
	}

	md := string(renderMarkdownReport(reportDocument{Rows: rows}))
	if !strings.Contains(md, "json/full+row=outer-zstd") || !strings.Contains(md, "json/full+row=microblock-zstd") {
		t.Fatalf("markdown report missing distinct row-compression layout labels:\n%s", md)
	}
	if !strings.Contains(md, "| row=outer-zstd |") || !strings.Contains(md, "| row=microblock-zstd |") {
		t.Fatalf("markdown report missing distinct row-compression attribution modes:\n%s", md)
	}
}
