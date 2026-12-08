package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/tidwall/gjson"
)

func TestJ1NormalizeStorageLayoutHybridAliases(t *testing.T) {
	aliases := []string{
		"hybrid-row-column-prepared",
		"hybrid_row_column_prepared",
		"hybrid",
		"hybrid-row-column",
		"hybrid_row_column",
		"htap",
	}
	for _, raw := range aliases {
		got, err := normalizeStorageLayout(raw)
		if err != nil {
			t.Fatalf("normalizeStorageLayout(%q) err=%v", raw, err)
		}
		if got != storageLayoutHybridRowColumnPrepared {
			t.Fatalf("normalizeStorageLayout(%q)=%q want %q", raw, got, storageLayoutHybridRowColumnPrepared)
		}
	}
}

func TestJ1HybridRowColumnPreparedParityAndPointReadAndRowScan(t *testing.T) {
	fixtureDir := t.TempDir()
	fixtureLines := []string{
		`{"did":"did:plc:alice","time_us":1700000000000000,"kind":"commit","commit":{"rev":"r1","operation":"create","collection":"app.bsky.feed.post","record":{"text":"hello hybrid"}}}`,
		`{"did":"did:plc:bob","time_us":1700003600000000,"kind":"commit","commit":{"rev":"r2","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"post-1"}}}`,
		`{"did":"did:plc:alice","time_us":1700007200000000,"kind":"commit","commit":{"rev":"r3","operation":"create","collection":"app.bsky.feed.post","record":{"text":"second post"}}}`,
		`{"did":"did:plc:carol","time_us":1700010800000000,"kind":"commit","commit":{"rev":"r4","operation":"delete","collection":"app.bsky.feed.post"}}`,
		`{"did":"did:plc:dora","time_us":1700014400000000,"kind":"identity","commit":{"rev":"r5","operation":"create","collection":"app.bsky.graph.follow"}}`,
		`{"did":"did:plc:bob","time_us":1700018000000000,"kind":"commit","commit":{"rev":"r6","operation":"create","collection":"app.bsky.feed.repost"}}`,
	}
	if err := os.WriteFile(filepath.Join(fixtureDir, "file_0001.json"), []byte(strings.Join(fixtureLines, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write hybrid fixture: %v", err)
	}
	rows := len(fixtureLines)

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
		t.Fatalf("parseRunFlags row: %v", err)
	}
	rowRes, err := runTreeDBBenchmark(rowCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark row: %v", err)
	}

	for _, metaMode := range []string{metadataModeAutoAggregateMetadata, metadataModeNoAggregateMetadata} {
		t.Run(metaMode, func(t *testing.T) {
			dbDir := t.TempDir()
			cfg, err := parseRunFlags([]string{
				"-data-dir", fixtureDir,
				"-db-dir", dbDir,
				"-reset",
				"-scale", "subset",
				"-rows", itoa(rows),
				"-max-files", "1",
				"-format", "json",
				"-storage-layout", "hybrid-row-column-prepared",
				"-metadata-mode", metaMode,
				"-projection", "full",
				"-queries", "all",
				"-batch-size", "16",
				"-ordinary-insert-batch=false",
				"-engine-prepare-depth", "1",
				"-point-read-samples", "20",
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags hybrid: %v", err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark hybrid: %v", err)
			}
			if res.StorageLayout != storageLayoutHybridRowColumnPrepared {
				t.Fatalf("storage_layout=%q want %q", res.StorageLayout, storageLayoutHybridRowColumnPrepared)
			}
			if res.Load.EnginePreparePath != "prepared" || res.Load.EnginePreparedBatches == 0 || res.Load.EngineCommittedBatches == 0 {
				t.Fatalf("expected prepared load path, got %+v", res.Load)
			}
			if res.PointReadSamples != 20 || res.PointReadMeanUS <= 0 || res.PointReadP50US <= 0 || res.PointReadP99US < res.PointReadP50US || res.PointReadOpsPerSec <= 0 {
				t.Fatalf("unexpected point read metrics: samples=%d mean=%.2f p50=%.2f p99=%.2f ops=%.2f",
					res.PointReadSamples, res.PointReadMeanUS, res.PointReadP50US, res.PointReadP99US, res.PointReadOpsPerSec)
			}
			if len(res.Queries) != len(rowRes.Queries) {
				t.Fatalf("query count=%d want %d", len(res.Queries), len(rowRes.Queries))
			}
			for i := range rowRes.Queries {
				if res.Queries[i].Name != rowRes.Queries[i].Name || res.Queries[i].ResultHash != rowRes.Queries[i].ResultHash {
					t.Fatalf("query %s hash mismatch: hybrid=%s row=%s", rowRes.Queries[i].Name, res.Queries[i].ResultHash, rowRes.Queries[i].ResultHash)
				}
			}

			// Reopen hybrid DB and verify lossless full JSON via Get(id) AND ScanBorrowedDocumentsParallel on non-projected fields.
			backend, cleanup, err := openBackend(cfg)
			if err != nil {
				t.Fatalf("reopen backend: %v", err)
			}
			defer func() { _ = cleanup() }()
			col, err := collections.NewCollectionManager(backend).OpenCollection(cfg.Collection)
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}

			// Verify 1-seek Get(id) returns lossless full JSON.
			gotDoc, err := col.Get(documentID(1))
			if err != nil {
				t.Fatalf("col.Get(1): %v", err)
			}
			if !json.Valid(gotDoc) {
				t.Fatalf("col.Get(1) returned invalid JSON: %q", string(gotDoc))
			}
			wantCanonical, err := canonicalJSON([]byte(fixtureLines[0]))
			if err != nil {
				t.Fatalf("canonicalJSON fixture[0]: %v", err)
			}
			gotCanonical, err := canonicalJSON(gotDoc)
			if err != nil {
				t.Fatalf("canonicalJSON gotDoc: %v", err)
			}
			if string(gotCanonical) != string(wantCanonical) {
				t.Fatalf("col.Get(1) mismatch:\ngot:  %s\nwant: %s", gotCanonical, wantCanonical)
			}

			// Verify ScanBorrowedDocumentsParallel scans non-projected fields (e.g. commit.rev / commit.rkey).
			var scanned atomic.Int64
			var withRev atomic.Int64
			err = col.ScanBorrowedDocumentsParallel(context.Background(), collections.ParallelRowScanOptions{Workers: 2}, func(_ int, next func() (collections.BorrowedDocumentRecord, bool, error)) error {
				for {
					rec, ok, err := next()
					if err != nil || !ok {
						return err
					}
					scanned.Add(1)
					if gjson.GetBytes(rec.Document, "commit.rev").Exists() {
						withRev.Add(1)
					}
				}
			})
			if err != nil {
				t.Fatalf("ScanBorrowedDocumentsParallel: %v", err)
			}
			if int(scanned.Load()) != rows {
				t.Fatalf("parallel scan rows=%d want %d", scanned.Load(), rows)
			}
			if withRev.Load() == 0 {
				t.Fatalf("expected non-projected field commit.rev in parallel scan")
			}
		})
	}
}

func TestJ1RowPreparedMicroblocksParallelLoadAndPointReads(t *testing.T) {
	fixtureDir := filepath.Join("..", "..", "testdata", "bluesky")
	baseLines := readFixtureLines(t, filepath.Join(fixtureDir, "file_0001.json"))
	var allLines []string
	for rep := 0; rep < 10; rep++ {
		allLines = append(allLines, baseLines...)
	}

	// Build a 2-file gzipped fixture to exercise parallel multi-file decompression.
	multiDir := t.TempDir()
	half := len(allLines) / 2
	writeGzipLines(t, filepath.Join(multiDir, "file_0001.json.gz"), allLines[:half])
	writeGzipLines(t, filepath.Join(multiDir, "file_0002.json.gz"), allLines[half:])
	totalRows := len(allLines)

	// Serial reference run.
	refCfg, err := parseRunFlags([]string{
		"-data-dir", multiDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(totalRows),
		"-max-files", "2",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "all",
		"-batch-size", "16",
		"-load-workers", "1",
		"-engine-prepare-depth", "0",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags ref: %v", err)
	}
	refRes, err := runTreeDBBenchmark(refCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark ref: %v", err)
	}

	for _, format := range []string{"json", "template-v1"} {
		t.Run(format, func(t *testing.T) {
			cfg, err := parseRunFlags([]string{
				"-data-dir", multiDir,
				"-db-dir", t.TempDir(),
				"-reset",
				"-scale", "subset",
				"-rows", itoa(totalRows),
				"-max-files", "2",
				"-format", format,
				"-storage-layout", "row",
				"-projection", "full",
				"-queries", "all",
				"-batch-size", "16",
				"-ordinary-insert-batch=false",
				"-engine-prepare-depth", "1",
				"-load-workers", "2",
				"-row-microblocks",
				"-row-microblock-bytes", "32768",
				"-point-read-samples", "50",
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags %s: %v", format, err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark %s: %v", format, err)
			}
			if !res.RowMicroblocks || res.RowMicroblockBytes != 32768 {
				t.Fatalf("row_microblocks=%v bytes=%d want true/32768", res.RowMicroblocks, res.RowMicroblockBytes)
			}
			if res.Load.EnginePreparePath != "prepared" || res.Load.EnginePreparedBatches == 0 || res.Load.EngineCommittedBatches == 0 {
				t.Fatalf("expected prepared load path for %s, got %+v", format, res.Load)
			}
			if res.Load.LoadWorkers != 2 {
				t.Fatalf("load_workers=%d want 2", res.Load.LoadWorkers)
			}
			if res.PointReadSamples != 50 || res.PointReadMeanUS <= 0 || res.PointReadP50US <= 0 || res.PointReadP99US < res.PointReadP50US || res.PointReadOpsPerSec <= 0 {
				t.Fatalf("unexpected point read metrics for %s: samples=%d mean=%.2f p50=%.2f p99=%.2f ops=%.2f",
					format, res.PointReadSamples, res.PointReadMeanUS, res.PointReadP50US, res.PointReadP99US, res.PointReadOpsPerSec)
			}
			for i := range refRes.Queries {
				if res.Queries[i].Name != refRes.Queries[i].Name || res.Queries[i].ResultHash != refRes.Queries[i].ResultHash {
					t.Fatalf("%s query %s hash mismatch: got=%s want=%s", format, refRes.Queries[i].Name, res.Queries[i].ResultHash, refRes.Queries[i].ResultHash)
				}
			}
		})
	}
}

func TestJ1LiteralPrefilterParityEscapedJSON(t *testing.T) {
	docs := []string{
		// Escaped "create" via \u0063 and newline in text.
		`{"did":"did:plc:esc1","time_us":1700000000000000,"kind":"commit","commit":{"operation":"\u0063reate","collection":"app.bsky.feed.post","record":{"text":"line1\nline2"}}}`,
		// Escaped "app.bsky.feed.post" via \u0061.
		`{"did":"did:plc:esc2","time_us":1700003600000000,"kind":"commit","commit":{"operation":"create","collection":"\u0061pp.bsky.feed.post","record":{"text":"hello\nworld"}}}`,
		// Escaped "app.bsky.feed.repost" via \u0066.
		`{"did":"did:plc:esc3","time_us":1700007200000000,"kind":"commit","commit":{"operation":"\u0063reate","collection":"app.bsky.\u0066eed.repost"}}`,
		// Escaped "app.bsky.feed.like" via \u006c.
		`{"did":"did:plc:esc4","time_us":1700010800000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.\u006cike"}}`,
		// Normal unescaped matching docs.
		`{"did":"did:plc:esc1","time_us":1700014400000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"plain"}}}`,
		`{"did":"did:plc:plain2","time_us":1700018000000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.graph.follow"}}`,
		// Non-matching delete & identity docs (fast-rejected by prefilter).
		`{"did":"did:plc:del1","time_us":1700021600000000,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post"}}`,
		`{"did":"did:plc:id1","time_us":1700025200000000,"kind":"identity"}`,
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file_0001.json"), []byte(strings.Join(docs, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write escaped json fixture: %v", err)
	}

	cfg := runConfig{
		DataDir:       dir,
		DBDir:         t.TempDir(),
		Reset:         true,
		Scale:         "subset",
		Rows:          len(docs),
		MaxFiles:      1,
		Format:        "json",
		StorageLayout: storageLayoutRow,
		Projection:    "full",
		Queries:       []string{"q1", "q2", "q3", "q4", "q5", "qexpr"},
		BatchSize:     8,
		Profile:       "fast",
		DataRoot:      "fast",
		Collection:    defaultCollectionName,
		Checkpoint:    true,
		Tries:         1,
	}
	backend, cleanup, err := openBackend(cfg)
	if err != nil {
		t.Fatalf("openBackend: %v", err)
	}
	defer func() { _ = cleanup() }()
	manager := collections.NewCollectionManager(backend)
	col, err := createCollection(manager, cfg)
	if err != nil {
		t.Fatalf("createCollection: %v", err)
	}
	if _, err := loadData(col, backend, cfg, []string{filepath.Join(dir, "file_0001.json")}); err != nil {
		t.Fatalf("loadData: %v", err)
	}
	assertRowQueryParity(t, col, cfg, len(docs))
}

func readFixtureLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

func writeGzipLines(t *testing.T, path string, lines []string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	gw := gzip.NewWriter(f)
	if _, err := gw.Write([]byte(strings.Join(lines, "\n") + "\n")); err != nil {
		t.Fatalf("write gzip %s: %v", path, err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("close gzip %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close file %s: %v", path, err)
	}
}

func itoa(n int) string {
	return json.Number(strings.TrimSpace(string(mustMarshalInt(n)))).String()
}

func mustMarshalInt(n int) []byte {
	b, _ := json.Marshal(n)
	return b
}

func TestJ1ParallelReaderBudgetRespectedUnderTightEnginePrepareMaxBytes(t *testing.T) {
	fixtureDir := filepath.Join("..", "..", "testdata", "bluesky")
	baseLines := readFixtureLines(t, filepath.Join(fixtureDir, "file_0001.json"))
	multiDir := t.TempDir()
	totalRows := 0
	for i := 1; i <= 4; i++ {
		writeGzipLines(t, filepath.Join(multiDir, "file_000"+itoa(i)+".json.gz"), baseLines)
		totalRows += len(baseLines)
	}

	// Case 1: Tight budget (1850 MiB, just above 1-batch publisher commit reserve)
	// charges parallel reader buffers against EnginePrepareMaxBytes and keeps
	// EnginePeakReservedBytes strictly <= EnginePrepareMaxBytes.
	tightBudget := int64(1850 << 20)
	tightCfg, err := parseRunFlags([]string{
		"-data-dir", multiDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(totalRows),
		"-max-files", "4",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "q1",
		"-batch-size", "16",
		"-load-workers", "4",
		"-ordinary-insert-batch=false",
		"-engine-prepare-depth", "1",
		"-engine-prepare-max-bytes", itoa(int(tightBudget)),
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags tight: %v", err)
	}
	tightRes, err := runTreeDBBenchmark(tightCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark tight: %v", err)
	}
	if tightRes.Load.LoadWorkers < 2 || tightRes.Load.LoadWorkers > 4 {
		t.Fatalf("tight budget load_workers=%d want in [2,4]", tightRes.Load.LoadWorkers)
	}
	minExpectedTight := int64(tightRes.Load.LoadWorkers) * parallelReaderBytesPerWorker
	if tightRes.Load.EnginePeakReservedBytes < minExpectedTight {
		t.Fatalf("tight budget EnginePeakReservedBytes=%d missing reader reserve >= %d", tightRes.Load.EnginePeakReservedBytes, minExpectedTight)
	}
	if tightRes.Load.EnginePeakReservedBytes > tightBudget {
		t.Fatalf("tight budget EnginePeakReservedBytes=%d exceeds limit %d", tightRes.Load.EnginePeakReservedBytes, tightBudget)
	}

	// Case 2: Generous default budget admits all 4 parallel readers, charges their
	// buffer reserve into EnginePeakReservedBytes, and matches query hash.
	generousBudget := int64(9 << 29)
	genCfg, err := parseRunFlags([]string{
		"-data-dir", multiDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(totalRows),
		"-max-files", "4",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "q1",
		"-batch-size", "16",
		"-load-workers", "4",
		"-ordinary-insert-batch=false",
		"-engine-prepare-depth", "1",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags generous: %v", err)
	}
	genRes, err := runTreeDBBenchmark(genCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark generous: %v", err)
	}
	if genRes.Load.LoadWorkers != 4 {
		t.Fatalf("generous budget load_workers=%d want 4", genRes.Load.LoadWorkers)
	}
	minExpected := int64(4) * parallelReaderBytesPerWorker
	if genRes.Load.EnginePeakReservedBytes < minExpected {
		t.Fatalf("generous budget EnginePeakReservedBytes=%d missing reader reserve >= %d", genRes.Load.EnginePeakReservedBytes, minExpected)
	}
	if genRes.Load.EnginePeakReservedBytes > generousBudget {
		t.Fatalf("generous budget EnginePeakReservedBytes=%d exceeds limit %d", genRes.Load.EnginePeakReservedBytes, generousBudget)
	}
	if tightRes.Queries[0].ResultHash != genRes.Queries[0].ResultHash {
		t.Fatalf("query hash mismatch between tight and generous budgets")
	}
}

func TestJ1PreparedBatchFlushesAtSourceByteCeiling(t *testing.T) {
	// Generate 6,000 valid ~2.1 KiB JSON documents (~12.6 MiB total > 10 MiB
	// sourceBatchCeiling) with BatchSize=16000 so the accumulator must flush
	// before BatchSize is reached instead of failing with a resource-limit error.
	const numDocs = 6000
	pad := strings.Repeat("a", 2048)
	line := `{"did":"did:plc:alice","time_us":1700000000000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"` + pad + `"}}}`
	var b strings.Builder
	b.Grow(numDocs * (len(line) + 1))
	for i := 0; i < numDocs; i++ {
		b.WriteString(line)
		b.WriteString("\n")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file_0001.json"), []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write large-doc fixture: %v", err)
	}

	cfg, err := parseRunFlags([]string{
		"-data-dir", dir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(numDocs),
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "q1",
		"-batch-size", "16000",
		"-ordinary-insert-batch=false",
		"-engine-prepare-depth", "1",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags: %v", err)
	}
	res, err := runTreeDBBenchmark(cfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark: %v", err)
	}
	if res.DatasetSize != numDocs {
		t.Fatalf("dataset_size=%d want %d", res.DatasetSize, numDocs)
	}
	if res.Load.EnginePreparePath != "prepared" || res.Load.Batches < 2 {
		t.Fatalf("expected >=2 byte-flushed prepared batches, got path=%q batches=%d", res.Load.EnginePreparePath, res.Load.Batches)
	}
}

func TestRowLayoutOutsidePreparedLimitsFallsBackToInsertBatch(t *testing.T) {
	fixtureDir := filepath.Join("..", "..", "testdata", "bluesky")
	baseLines := readFixtureLines(t, filepath.Join(fixtureDir, "file_0001.json"))

	// Reference run using ordinary serial row-store JSON.
	refCfg, err := parseRunFlags([]string{
		"-data-dir", fixtureDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(len(baseLines)),
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "all",
		"-load-pipeline-depth", "0",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags ref: %v", err)
	}
	refRes, err := runTreeDBBenchmark(refCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark ref: %v", err)
	}

	for _, format := range []string{"json", "template-v1"} {
		t.Run(format+"_batch_size_32768", func(t *testing.T) {
			cfg, err := parseRunFlags([]string{
				"-data-dir", fixtureDir,
				"-db-dir", t.TempDir(),
				"-reset",
				"-scale", "subset",
				"-rows", itoa(len(baseLines)),
				"-max-files", "1",
				"-format", format,
				"-storage-layout", "row",
				"-projection", "full",
				"-queries", "all",
				"-batch-size", "32768",
				"-ordinary-insert-batch=false",
				"-engine-prepare-depth", "1",
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags: %v", err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark: %v", err)
			}
			if res.DatasetSize != len(baseLines) {
				t.Fatalf("dataset_size=%d want %d", res.DatasetSize, len(baseLines))
			}
			if res.Load.EnginePreparePath != "ordinary" {
				t.Fatalf("engine_prepare_path=%q want ordinary", res.Load.EnginePreparePath)
			}
			for i := range refRes.Queries {
				if res.Queries[i].ResultHash != refRes.Queries[i].ResultHash {
					t.Fatalf("query %s hash mismatch", refRes.Queries[i].Name)
				}
			}
		})

		t.Run(format+"_load_pipeline_depth_2", func(t *testing.T) {
			cfg, err := parseRunFlags([]string{
				"-data-dir", fixtureDir,
				"-db-dir", t.TempDir(),
				"-reset",
				"-scale", "subset",
				"-rows", itoa(len(baseLines)),
				"-max-files", "1",
				"-format", format,
				"-storage-layout", "row",
				"-projection", "full",
				"-queries", "all",
				"-load-pipeline-depth", "2",
				"-ordinary-insert-batch=false",
				"-engine-prepare-depth", "1",
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags: %v", err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark: %v", err)
			}
			if res.DatasetSize != len(baseLines) {
				t.Fatalf("dataset_size=%d want %d", res.DatasetSize, len(baseLines))
			}
			if res.Load.EnginePreparePath != "ordinary" {
				t.Fatalf("engine_prepare_path=%q want ordinary", res.Load.EnginePreparePath)
			}
			for i := range refRes.Queries {
				if res.Queries[i].ResultHash != refRes.Queries[i].ResultHash {
					t.Fatalf("query %s hash mismatch", refRes.Queries[i].Name)
				}
			}
		})
	}

	// Build a fixture containing a >128 KiB document (160 KiB string field)
	// sandwiched between normal rows.
	largePad := strings.Repeat("z", 160<<10)
	largeDoc := `{"did":"did:plc:bigdoc","time_us":1700021600000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"` + largePad + `"}}}`
	largeLines := make([]string, 0, len(baseLines)+1)
	largeLines = append(largeLines, baseLines[:2]...)
	largeLines = append(largeLines, largeDoc)
	largeLines = append(largeLines, baseLines[2:]...)
	largeDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(largeDir, "file_0001.json"), []byte(strings.Join(largeLines, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write large-doc fixture: %v", err)
	}

	// Serial reference on the >128 KiB fixture.
	largeRefCfg, err := parseRunFlags([]string{
		"-data-dir", largeDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(len(largeLines)),
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "row",
		"-projection", "full",
		"-queries", "all",
		"-load-pipeline-depth", "0",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags large ref: %v", err)
	}
	largeRefRes, err := runTreeDBBenchmark(largeRefCfg)
	if err != nil {
		t.Fatalf("runTreeDBBenchmark large ref: %v", err)
	}

	wantLargeCanonical, err := canonicalJSON([]byte(largeDoc))
	if err != nil {
		t.Fatalf("canonicalJSON largeDoc: %v", err)
	}

	for _, format := range []string{"json", "template-v1"} {
		t.Run(format+"_gt_128kib_doc", func(t *testing.T) {
			dbDir := t.TempDir()
			cfg, err := parseRunFlags([]string{
				"-data-dir", largeDir,
				"-db-dir", dbDir,
				"-reset",
				"-scale", "subset",
				"-rows", itoa(len(largeLines)),
				"-max-files", "1",
				"-format", format,
				"-storage-layout", "row",
				"-projection", "full",
				"-queries", "all",
				"-batch-size", "16",
				"-ordinary-insert-batch=false",
				"-engine-prepare-depth", "1",
				"-point-read-samples", itoa(len(largeLines)),
				"-tries", "1",
			})
			if err != nil {
				t.Fatalf("parseRunFlags: %v", err)
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark: %v", err)
			}
			if res.DatasetSize != len(largeLines) {
				t.Fatalf("dataset_size=%d want %d", res.DatasetSize, len(largeLines))
			}
			if res.Load.EngineFallbackBatches < 1 {
				t.Fatalf("expected >=1 fallback batch for >128 KiB doc, got %+v", res.Load)
			}
			for i := range largeRefRes.Queries {
				if res.Queries[i].ResultHash != largeRefRes.Queries[i].ResultHash {
					t.Fatalf("query %s hash mismatch on >128 KiB fixture", largeRefRes.Queries[i].Name)
				}
			}

			// Reopen and verify _id Get on the 160 KiB document (row 3).
			backend, cleanup, err := openBackend(cfg)
			if err != nil {
				t.Fatalf("reopen backend: %v", err)
			}
			defer func() { _ = cleanup() }()
			col, err := collections.NewCollectionManager(backend).OpenCollection(cfg.Collection)
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}
			gotDoc, err := col.Get(documentID(3))
			if err != nil {
				t.Fatalf("col.Get(3): %v", err)
			}
			if format == "template-v1" && !json.Valid(gotDoc) {
				mat, err := col.NewStoredDocumentJSONMaterializer()
				if err != nil {
					t.Fatalf("materializer: %v", err)
				}
				defer func() { _ = mat.Close() }()
				gotDoc, err = mat.StoredDocumentJSON(gotDoc)
				if err != nil {
					t.Fatalf("StoredDocumentJSON: %v", err)
				}
			}
			gotCanonical, err := canonicalJSON(gotDoc)
			if err != nil {
				t.Fatalf("canonicalJSON gotDoc: %v", err)
			}
			if string(gotCanonical) != string(wantLargeCanonical) {
				t.Fatalf("col.Get(3) mismatch for >128 KiB doc (len got=%d want=%d)", len(gotCanonical), len(wantLargeCanonical))
			}
		})
	}
}
