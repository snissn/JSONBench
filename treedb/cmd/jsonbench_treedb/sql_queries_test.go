package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSQLQueryEngineAndPGWireCopyParity(t *testing.T) {
	dataDir := t.TempDir()
	sample := "" +
		`{"did":"did:plc:alice","time_us":1725911162329308,"kind":"commit","commit":{"rev":"1","operation":"create","collection":"app.bsky.feed.post","rkey":"p1","record":{"text":"hello"}}}` + "\n" +
		`{"did":"did:plc:bob","time_us":1725914762329308,"kind":"commit","commit":{"rev":"2","operation":"create","collection":"app.bsky.feed.post","rkey":"p2","record":{"text":"world"}}}` + "\n" +
		`{"did":"did:plc:alice","time_us":1725921962329308,"kind":"commit","commit":{"rev":"3","operation":"create","collection":"app.bsky.feed.post","rkey":"p3","record":{"text":"again"}}}` + "\n" +
		`{"did":"did:plc:carol","time_us":1725918362329308,"kind":"commit","commit":{"rev":"4","operation":"create","collection":"app.bsky.feed.like","rkey":"l1","record":{"subject":"p1"}}}` + "\n" +
		`{"did":"did:plc:bob","time_us":1725925562329308,"kind":"commit","commit":{"rev":"5","operation":"create","collection":"app.bsky.feed.repost","rkey":"r1","record":{"subject":"p1"}}}` + "\n" +
		`{"did":"did:plc:dave","time_us":1725929162329308,"kind":"identity","identity":{"did":"did:plc:dave"}}` + "\n"

	if err := os.WriteFile(filepath.Join(dataDir, "file_0001.json"), []byte(sample), 0o644); err != nil {
		t.Fatalf("write sample: %v", err)
	}

	baseCfg := func(dbDir string) runConfig {
		return runConfig{
			DataDir:       dataDir,
			DBDir:         dbDir,
			Reset:         true,
			Rows:          6,
			MaxFiles:      1,
			Format:        "json",
			StorageLayout: storageLayoutColumnShredded,
			QueryMode:     queryModeHotPreparedRun,
			MetadataMode:  metadataModeNoAggregateMetadata,
			Projection:    "full",
			Queries:       []string{"q1", "q2", "q3", "q4", "q5", "qexpr"},
			BatchSize:     100,
			Compression:   "minlz",
			Collection:    defaultCollectionName,
			Tries:         1,
			Checkpoint:    true,
			Profile:       "fast",
		}
	}

	physDB := filepath.Join(t.TempDir(), "phys")
	physCfg := baseCfg(physDB)
	physCfg.QueryEngine = "physical"
	physRes, err := runTreeDBBenchmark(physCfg)
	if err != nil {
		t.Fatalf("physical runTreeDBBenchmark: %v", err)
	}

	sqlCfg := baseCfg(physDB)
	sqlCfg.Reset = false
	sqlCfg.SkipLoad = true
	sqlCfg.QueryEngine = "sql"
	sqlRes, err := runTreeDBBenchmark(sqlCfg)
	if err != nil {
		t.Fatalf("sql runTreeDBBenchmark: %v", err)
	}

	if len(physRes.Queries) != len(sqlRes.Queries) {
		t.Fatalf("query count mismatch: physical=%d sql=%d", len(physRes.Queries), len(sqlRes.Queries))
	}
	for i := range physRes.Queries {
		pq, sq := physRes.Queries[i], sqlRes.Queries[i]
		if pq.ResultHash != sq.ResultHash {
			t.Errorf("%s hash mismatch (physical vs sql):\n  physical=%s preview=%v\n  sql=%s preview=%v",
				pq.Name, pq.ResultHash, pq.Preview, sq.ResultHash, sq.Preview)
		}
	}

	pgDB := filepath.Join(t.TempDir(), "pgwire")
	pgCfg := baseCfg(pgDB)
	pgCfg.PGWireCopy = true
	pgCfg.QueryEngine = "sql"
	pgRes, err := runTreeDBBenchmark(pgCfg)
	if err != nil {
		t.Fatalf("pgwire-copy + sql runTreeDBBenchmark: %v", err)
	}
	if pgRes.Load.Rows != 6 {
		t.Fatalf("pgwire-copy loaded %d rows, want 6", pgRes.Load.Rows)
	}
	for i := range physRes.Queries {
		pq, gq := physRes.Queries[i], pgRes.Queries[i]
		if pq.ResultHash != gq.ResultHash {
			t.Errorf("%s hash mismatch (physical vs pgwire-copy+sql):\n  physical=%s preview=%v\n  pgwire=%s preview=%v",
				pq.Name, pq.ResultHash, pq.Preview, gq.ResultHash, gq.Preview)
		}
	}
}
