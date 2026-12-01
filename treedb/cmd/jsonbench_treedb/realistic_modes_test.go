package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRealisticQueryModesAndDeltaProfiling(t *testing.T) {
	dataDir := filepath.Join("..", "..", "testdata", "bluesky")
	for _, mode := range []string{queryModeColdPerQuery, queryModeSessionRounds} {
		t.Run(mode, func(t *testing.T) {
			tmp := t.TempDir()
			tries := 1
			if mode == queryModeSessionRounds {
				tries = 2
			}
			cfg := runConfig{
				DataDir:               dataDir,
				DBDir:                 filepath.Join(tmp, "db"),
				Reset:                 true,
				Scale:                 "subset",
				Rows:                  6,
				Format:                "json",
				StorageLayout:         storageLayoutColumnStoreFullPrepared,
				QueryMode:             mode,
				MetadataMode:          metadataModeNoAggregateMetadata,
				Projection:            "full",
				Queries:               []string{"q1", "q2", "q3", "q4", "q5", "qexpr"},
				BatchSize:             16000,
				LoadPipelineDepth:     1,
				EnginePrepareDepth:    1,
				EnginePrepareMaxBytes: 9 << 29,
				Profile:               "durable",
				DataRoot:              "fast",
				Collection:            defaultCollectionName,
				Checkpoint:            true,
				Tries:                 tries,
				LoadProfileDir:        filepath.Join(tmp, "prof_load"),
				PrepareProfileDir:     filepath.Join(tmp, "prof_prep"),
				QueryProfileDir:       filepath.Join(tmp, "prof_query"),
			}
			res, err := runTreeDBBenchmark(cfg)
			if err != nil {
				t.Fatalf("runTreeDBBenchmark(%s): %v", mode, err)
			}
			if len(res.Queries) != 6 {
				t.Fatalf("len(Queries)=%d want 6", len(res.Queries))
			}
			if res.QueryReadyPrepareSec <= 0 {
				t.Fatalf("QueryReadyPrepareSec=%f want >0", res.QueryReadyPrepareSec)
			}
			if res.IngestToQueryReadySec < res.Load.WallSec+res.QueryReadyPrepareSec-1e-6 {
				t.Fatalf("IngestToQueryReadySec=%f < Load(%f)+Prep(%f)", res.IngestToQueryReadySec, res.Load.WallSec, res.QueryReadyPrepareSec)
			}
			if res.LoadProfile == nil || res.LoadProfile.AllocsBeforeProfile == "" || res.LoadProfile.AllocsAfterProfile == "" {
				t.Fatalf("missing load delta profile: %+v", res.LoadProfile)
			}
			if _, err := os.Stat(res.LoadProfile.AllocsBeforeProfile); err != nil {
				t.Fatalf("stat load before allocs: %v", err)
			}
			if res.PrepareProfile == nil || res.PrepareProfile.CPUProfile == "" {
				t.Fatalf("missing prepare profile: %+v", res.PrepareProfile)
			}
			for _, q := range res.Queries {
				if q.FirstSec <= 0 || q.MaxSec < q.FirstSec-1e-9 {
					t.Fatalf("query %s invalid timing: first=%f max=%f", q.Name, q.FirstSec, q.MaxSec)
				}
				if mode == queryModeColdPerQuery && q.ColdReopenSec <= 0 {
					t.Fatalf("query %s missing ColdReopenSec in cold_per_query mode", q.Name)
				}
				if len(q.Profiles) != tries || q.Profiles[0].AllocsBeforeProfile == "" {
					t.Fatalf("query %s missing delta allocs before profile: %+v", q.Name, q.Profiles)
				}
			}
		})
	}
}
