package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestEffectiveQueryReadyMaxInFlightBytesAndParseRunFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want int64
	}{
		{
			name: "subset_default",
			args: []string{"-scale", "subset"},
			want: 0,
		},
		{
			name: "1m_default",
			args: []string{"-scale", "1m"},
			want: 0,
		},
		{
			name: "10m_default",
			args: []string{"-scale", "10m"},
			want: 0,
		},
		{
			name: "100m_default",
			args: []string{"-scale", "100m"},
			want: 8 << 30,
		},
		{
			name: "100m_skip_load_default",
			args: []string{"-scale", "100m", "-skip-load"},
			want: 8 << 30,
		},
		{
			name: "rows_50m_default",
			args: []string{"-scale", "subset", "-rows", "50000000"},
			want: 8 << 30,
		},
		{
			name: "1000m_default",
			args: []string{"-scale", "1000m"},
			want: 100 << 30,
		},
		{
			name: "100m_explicit_override_respected",
			args: []string{"-scale", "100m", "-query-ready-max-in-flight-bytes", "2147483648"},
			want: 2 << 30,
		},
		{
			name: "1m_explicit_override_respected",
			args: []string{"-scale", "1m", "-query-ready-max-in-flight-bytes", "536870912"},
			want: 512 << 20,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseRunFlags(tc.args)
			if err != nil {
				t.Fatalf("parseRunFlags(%v): %v", tc.args, err)
			}
			if cfg.QueryReadyMaxInFlightBytes != tc.want {
				t.Fatalf("cfg.QueryReadyMaxInFlightBytes=%d want %d", cfg.QueryReadyMaxInFlightBytes, tc.want)
			}
			if got := effectiveQueryReadyMaxInFlightBytes(cfg); got != tc.want {
				t.Fatalf("effectiveQueryReadyMaxInFlightBytes=%d want %d", got, tc.want)
			}
		})
	}
}

func TestFilterExistingColumnAssetRefs(t *testing.T) {
	refs := []collections.ColumnAssetRef{
		{FileID: 1, Offset: 0, Length: 100},
		{FileID: 2, Offset: 0, Length: 200},
		{FileID: 3, Offset: 0, Length: 300},
		{FileID: 4, Offset: 0, Length: 400},
	}
	segments := []collections.ColumnAssetReachabilitySegmentEntry{
		{FileID: 2, Status: collections.ColumnAssetReachabilitySegmentReclaimable},
		{FileID: 3, Status: collections.ColumnAssetReachabilitySegmentMissing},
		{FileID: 4, Status: collections.ColumnAssetReachabilitySegmentProtected},
	}

	got := filterExistingColumnAssetRefs(refs, segments)
	if len(got) != 2 {
		t.Fatalf("filtered refs=%+v want 2 refs (FileID 2 and 4)", got)
	}
	if got[0].FileID != 2 || got[1].FileID != 4 {
		t.Fatalf("filtered file IDs=[%d, %d] want [2, 4]", got[0].FileID, got[1].FileID)
	}

	if none := filterExistingColumnAssetRefs(refs, nil); len(none) != 0 {
		t.Fatalf("filtered with empty segments=%+v want empty", none)
	}
}

func TestCompactLoadedDataHandlesAlreadyReclaimedSupersededRefs(t *testing.T) {
	const numDocs = 64
	var b strings.Builder
	for i := 0; i < numDocs; i++ {
		b.WriteString(`{"did":"did:plc:user`)
		b.WriteString(itoa(i % 8))
		b.WriteString(`","time_us":`)
		b.WriteString(itoa(1730000000000000 + i*1000))
		b.WriteString(`,"kind":"commit","commit":{"collection":"app.bsky.feed.like","operation":"create","record":{"text":"row-`)
		b.WriteString(itoa(i))
		b.WriteString(`"}}}`)
		b.WriteByte('\n')
	}

	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "file_0001.json"), []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	cfg, err := parseRunFlags([]string{
		"-data-dir", dataDir,
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", itoa(numDocs),
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "column-shredded",
		"-projection", "full",
		"-queries", "q1",
		"-batch-size", "8",
		"-load-merge-interval-batches", "2",
		"-compact-after-load",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags: %v", err)
	}

	backend, cleanup, err := openBackend(cfg)
	if err != nil {
		t.Fatalf("openBackend: %v", err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()

	manager := collections.NewCollectionManager(backend)
	collection, err := createCollection(manager, cfg)
	if err != nil {
		t.Fatalf("createCollection: %v", err)
	}
	files, err := inputFiles(cfg.DataDir, cfg.MaxFiles)
	if err != nil {
		t.Fatalf("inputFiles: %v", err)
	}
	load, err := loadData(collection, backend, cfg, files)
	if err != nil {
		t.Fatalf("loadData: %v", err)
	}

	if len(load.supersededRefs) == 0 {
		t.Fatalf("expected non-empty load.supersededRefs from periodic load merges")
	}

	compacted, err := compactLoadedData(context.Background(), collection, backend, cfg, load.Rows, load.supersededRefs)
	if err != nil {
		t.Fatalf("compactLoadedData: %v", err)
	}
	if !compacted.CompactStorageStats.FullyCompacted {
		t.Fatalf("expected FullyCompacted=true, got %+v", compacted.CompactStorageStats)
	}
}

func TestCanDeferColumnAssetRewriteToCompactStorage(t *testing.T) {
	var unknownOnlyPlan collections.ColumnAssetReachabilityPlan
	unknownOnlyPlan.Segments.Unknown = 1
	if !canDeferColumnAssetRewriteToCompactStorage(collections.ErrColumnAssetReachabilityIncomplete, unknownOnlyPlan) {
		t.Fatalf("expected unknown-only incomplete plan to defer to CompactStorage")
	}
	if canDeferColumnAssetRewriteToCompactStorage(errors.New("other error"), unknownOnlyPlan) {
		t.Fatalf("expected non-reachability error not to defer")
	}

	makePlan := func(mutate func(*collections.ColumnAssetReachabilityPlan)) collections.ColumnAssetReachabilityPlan {
		var p collections.ColumnAssetReachabilityPlan
		mutate(&p)
		return p
	}
	hazards := []struct {
		name string
		plan collections.ColumnAssetReachabilityPlan
	}{
		{
			name: "no_unknown_segments",
			plan: collections.ColumnAssetReachabilityPlan{},
		},
		{
			name: "uncertain_refs",
			plan: makePlan(func(p *collections.ColumnAssetReachabilityPlan) {
				p.Refs.Uncertain = 1
				p.Segments.Unknown = 1
			}),
		},
		{
			name: "missing_segments",
			plan: makePlan(func(p *collections.ColumnAssetReachabilityPlan) {
				p.Segments.Unknown = 1
				p.Segments.Missing = 1
			}),
		},
		{
			name: "out_of_bounds_refs",
			plan: makePlan(func(p *collections.ColumnAssetReachabilityPlan) {
				p.Segments.Unknown = 1
				p.Segments.OutOfBoundsRefs = 1
			}),
		},
		{
			name: "quarantine_mismatches",
			plan: makePlan(func(p *collections.ColumnAssetReachabilityPlan) {
				p.Segments.Unknown = 1
				p.Segments.QuarantineSegmentMismatches = 1
			}),
		},
		{
			name: "unconvertible_pins",
			plan: makePlan(func(p *collections.ColumnAssetReachabilityPlan) {
				p.Segments.Unknown = 1
				p.MappedResources.UnconvertiblePins = 1
			}),
		},
	}
	for _, tc := range hazards {
		t.Run(tc.name, func(t *testing.T) {
			if canDeferColumnAssetRewriteToCompactStorage(collections.ErrColumnAssetReachabilityIncomplete, tc.plan) {
				t.Fatalf("expected %s plan not to defer", tc.name)
			}
		})
	}
}

func TestCompactLoadedDataEvacuatesUnknownSegmentViaCompactStorage(t *testing.T) {
	cfg, err := parseRunFlags([]string{
		"-data-dir", t.TempDir(),
		"-db-dir", t.TempDir(),
		"-reset",
		"-scale", "subset",
		"-rows", "72",
		"-max-files", "1",
		"-format", "json",
		"-storage-layout", "column-shredded",
		"-projection", "full",
		"-queries", "q1",
		"-batch-size", "8",
		"-compact-after-load",
		"-tries", "1",
	})
	if err != nil {
		t.Fatalf("parseRunFlags: %v", err)
	}

	backend, cleanup, err := openBackend(cfg)
	if err != nil {
		t.Fatalf("openBackend: %v", err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()

	manager := collections.NewCollectionManager(backend)
	collection, err := createCollection(manager, cfg)
	if err != nil {
		t.Fatalf("createCollection: %v", err)
	}

	insertBatch := func(start, count int) {
		t.Helper()
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			n := start + i
			ids[i] = []byte(fmt.Sprintf("bsky-%08d", n))
			docs[i] = []byte(fmt.Sprintf(
				`{"did":"did:plc:user%d","time_us":%d,"kind":"commit","commit":{"collection":"app.bsky.feed.like","operation":"create","record":{"text":"row-%d"}}}`,
				n%8, 1730000000000000+n*1000, n,
			))
		}
		if _, err := collection.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d..%d): %v", start, start+count, err)
		}
	}

	// Step 1: Insert 64 rows in 8 batches into shared segment-000001.tca.
	for b := 0; b < 8; b++ {
		insertBatch(b*8, 8)
	}
	if err := collection.Flush(); err != nil {
		t.Fatalf("Flush initial: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint initial: %v", err)
	}

	// Step 2: Merge initial parts into new segments, superseding the prefix of
	// segment-000001.tca.
	ctx := context.Background()
	mergeStats, err := collection.ColumnStoreCompact(ctx, collections.ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   32,
		TypedColumnCompression: collections.ColumnStoreTypedColumnCompressionZSTD,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !mergeStats.Compacted || len(mergeStats.SupersededRefs) < 2 {
		t.Fatalf("expected compacted merge with >=2 superseded refs, got compacted=%t refs=%d", mergeStats.Compacted, len(mergeStats.SupersededRefs))
	}

	// Step 3: Append a small live tail batch to segment-000001.tca after the
	// superseded prefix so segment-000001.tca becomes an Unknown segment with
	// live protected bytes when only a subset of superseded refs is passed.
	insertBatch(64, 8)
	if err := collection.Flush(); err != nil {
		t.Fatalf("Flush tail: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint tail: %v", err)
	}

	partialSuperseded := mergeStats.SupersededRefs[:1]
	dryBefore, err := collection.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{
		DryRun:        true,
		CandidateRefs: partialSuperseded,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC(DryRun) before: %v", err)
	}
	if dryBefore.Plan.Complete || dryBefore.Plan.Segments.Unknown == 0 {
		t.Fatalf("expected unknown segment before compactLoadedData, got complete=%t unknown=%d segments=%+v",
			dryBefore.Plan.Complete, dryBefore.Plan.Segments.Unknown, dryBefore.Plan.Segments)
	}

	// Step 4: compactLoadedData should gracefully defer the pre-CompactStorage
	// rewrite error to CompactStorage, which streams unknown-segment evacuation
	// and reclaims the evacuated segment cleanly.
	compacted, err := compactLoadedData(ctx, collection, backend, cfg, 72, partialSuperseded)
	if err != nil {
		t.Fatalf("compactLoadedData: %v", err)
	}
	if !compacted.CompactStorageStats.FullyCompacted {
		t.Fatalf("expected FullyCompacted=true, got %+v", compacted.CompactStorageStats)
	}

	dryAfter, err := collection.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{
		DryRun:         true,
		SegmentDetails: true,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC(DryRun) after: %v", err)
	}
	if !dryAfter.Plan.Complete || dryAfter.Plan.Segments.Unknown != 0 || dryAfter.SegmentsEligible != 0 || dryAfter.Plan.Segments.Reclaimable != 0 {
		t.Fatalf("expected clean column assets after compactLoadedData, got complete=%t unknown=%d eligible=%d reclaimable=%d segments=%+v",
			dryAfter.Plan.Complete, dryAfter.Plan.Segments.Unknown, dryAfter.SegmentsEligible, dryAfter.Plan.Segments.Reclaimable, dryAfter.Plan.Segments)
	}

	countRes, err := collection.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments: %v", err)
	}
	if countRes.Count != 72 {
		t.Fatalf("CountDocuments=%d want 72", countRes.Count)
	}
}
