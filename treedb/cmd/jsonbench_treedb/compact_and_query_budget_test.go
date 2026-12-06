package main

import (
	"context"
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
			want: 64 << 30,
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
