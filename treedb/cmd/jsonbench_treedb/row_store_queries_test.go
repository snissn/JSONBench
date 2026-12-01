package main

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestUTCHourFromUnixMicrosMatchesTimeUnixMicro(t *testing.T) {
	samples := []int64{
		0,
		1,
		999_999,
		1_000_000,
		3_599_999_999,
		3_600_000_000,
		86_399_999_999,
		86_400_000_000,
		-1,
		-999_999,
		-1_000_000,
		-1_000_001,
		-3_599_999_999,
		-3_600_000_000,
		-3_600_000_001,
		-86_399_999_999,
		-86_400_000_000,
		-86_400_000_001,
		1_725_500_000_000_000,
		1_725_543_210_987_654,
		-1_725_543_210_987_654,
	}
	for _, ts := range samples {
		got := utcHourFromUnixMicros(ts)
		want := time.UnixMicro(ts).UTC().Hour()
		if got != want {
			t.Fatalf("utcHourFromUnixMicros(%d) = %d, want %d", ts, got, want)
		}
	}
}

func openRowTestCollection(t *testing.T, format collections.DocumentFormat, docs [][]byte) (*backenddb.DB, *collections.Collection) {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir: dir,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	manager := collections.NewCollectionManager(db)
	if _, err := manager.CreateCollection(&collections.CollectionMeta{
		Name: "bluesky",
		Options: collections.CollectionOptions{
			DocumentFormat: format,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := manager.OpenCollection("bluesky")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	if len(docs) > 0 {
		ids := make([][]byte, len(docs))
		stored := make([][]byte, len(docs))
		for i, raw := range docs {
			ids[i] = documentID(uint64(i + 1))
			if format == collections.DocumentFormatTemplateV1 {
				enc, err := collections.EncodeTemplateV1DocumentJSON(raw)
				if err != nil {
					t.Fatalf("encode template-v1 doc %d: %v", i, err)
				}
				stored[i] = enc
			} else {
				stored[i] = bytes.Clone(raw)
			}
		}
		if _, err := col.InsertBatch(ids, stored); err != nil {
			t.Fatalf("insert batch: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("checkpoint: %v", err)
		}
	}

	return db, col
}

func assertRowQueryParity(t *testing.T, col *collections.Collection, cfg runConfig, rows int) {
	t.Helper()
	type queryPair struct {
		name   string
		runNew func(*collections.Collection, runConfig, int) (queryComputation, error)
		runOld func(*collections.Collection, runConfig, int) (queryComputation, error)
	}
	pairs := []queryPair{
		{name: "q1", runNew: runRowQ1, runOld: runQ1Legacy},
		{name: "q2", runNew: runRowQ2, runOld: runQ2Legacy},
		{name: "q3", runNew: runRowQ3, runOld: runQ3Legacy},
		{name: "q4", runNew: runRowQ4, runOld: runQ4Legacy},
		{name: "q5", runNew: runRowQ5, runOld: runQ5Legacy},
		{name: "qexpr", runNew: runRowQExpr, runOld: runQExprLegacy},
	}
	for _, qp := range pairs {
		got, err := qp.runNew(col, cfg, rows)
		if err != nil {
			t.Fatalf("%s new failed: %v", qp.name, err)
		}
		want, err := qp.runOld(col, cfg, rows)
		if err != nil {
			t.Fatalf("%s legacy failed: %v", qp.name, err)
		}
		if got.RowsScanned != want.RowsScanned {
			t.Fatalf("%s RowsScanned=%d want %d", qp.name, got.RowsScanned, want.RowsScanned)
		}
		if got.Diagnostics.RowsScanned != want.Diagnostics.RowsScanned {
			t.Fatalf("%s Diagnostics.RowsScanned=%d want %d", qp.name, got.Diagnostics.RowsScanned, want.Diagnostics.RowsScanned)
		}
		if got.Diagnostics.RowsMatched != want.Diagnostics.RowsMatched {
			t.Fatalf("%s Diagnostics.RowsMatched=%d want %d", qp.name, got.Diagnostics.RowsMatched, want.Diagnostics.RowsMatched)
		}
		if got.Diagnostics.ResultRows != want.Diagnostics.ResultRows {
			t.Fatalf("%s Diagnostics.ResultRows=%d want %d", qp.name, got.Diagnostics.ResultRows, want.Diagnostics.ResultRows)
		}
		gotHash, err := hashRows(got.Rows)
		if err != nil {
			t.Fatalf("%s hash new: %v", qp.name, err)
		}
		wantHash, err := hashRows(want.Rows)
		if err != nil {
			t.Fatalf("%s hash legacy: %v", qp.name, err)
		}
		if gotHash != wantHash || !reflect.DeepEqual(got.Rows, want.Rows) {
			t.Fatalf("%s mismatch:\ngot  (hash=%s): %#v\nwant (hash=%s): %#v", qp.name, gotHash, got.Rows, wantHash, want.Rows)
		}
	}
}

func syntheticRowDocs(projection string) [][]byte {
	var docs [][]byte
	if projection == "full" {
		docs = [][]byte{
			// Escaped collection name (\u0061 -> "a") so raw substring "app.bsky.feed.post" is absent!
			[]byte(`{"did":"did:plc:escaped\"1","time_us":1725500001000000,"kind":"commit","commit":{"operation":"create","collection":"\u0061pp.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:escaped\"1","time_us":1725500009500000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			// Normal created posts, reposts, likes, and other collections
			[]byte(`{"did":"did:plc:alice","time_us":1725500000000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:alice","time_us":1725503605000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:bob","time_us":1725500000000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:carol","time_us":-1,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:carol","time_us":-3600000001,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.repost"}}`),
			[]byte(`{"did":"did:plc:dave","time_us":-1000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.like"}}`),
			[]byte(`{"did":"did:plc:eve","time_us":86399999999,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.graph.follow"}}`),
			// Non-commit / non-create
			[]byte(`{"did":"did:plc:alice","time_us":1725500000000000,"kind":"identity","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:alice","time_us":1725500000000000,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post"}}`),
			// Missing / null / non-string / string-int fields
			[]byte(`{"did":"did:plc:missing-event","time_us":1000000,"kind":"commit","commit":{"operation":"create"}}`),
			[]byte(`{"did":"did:plc:null-event","time_us":null,"kind":"commit","commit":{"operation":"create","collection":null}}`),
			[]byte(`{"did":"did:plc:no-commit","time_us":"1725500002000000","kind":"account"}`),
			[]byte(`{"did":null,"time_us":"not-a-number","kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:float-ts","time_us":1725500003500000.9,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:bool-event","kind":"commit","commit":{"operation":"create","collection":true}}`),
			[]byte(`{"did":12345,"time_us":0,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":1234567.5,"time_us":1725500004000000,"kind":"commit","commit":{"operation":"create","collection":1234567.5}}`),
			[]byte(`{"did":"1234567.5","time_us":1725500005000000,"kind":"commit","commit":{"operation":"create","collection":"1234567.5"}}`),
			[]byte(`{"did":1234567.5,"time_us":1725500006000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"1234567.5","time_us":1725500009000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":[],"time_us":1725500010000000,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:plc:obj-event","time_us":1725500011000000,"kind":"commit","commit":{"operation":"create","collection":{"nested":1}}}`),
		}
		// Add enough extra rows to exercise parallel multi-range scans.
		for i := 0; i < 240; i++ {
			col := "app.bsky.feed.like"
			switch i % 4 {
			case 0:
				col = "app.bsky.feed.post"
			case 1:
				col = "app.bsky.feed.repost"
			case 2:
				col = "app.bsky.graph.follow"
			}
			ts := int64(1725500000000000) + int64(i)*3_600_000_000/3
			docs = append(docs, []byte(fmt.Sprintf(
				`{"did":"did:plc:user-%02d","time_us":%d,"kind":"commit","commit":{"operation":"create","collection":%q}}`,
				i%17, ts, col,
			)))
		}
		return docs
	}

	// minimal projection
	docs = [][]byte{
		[]byte(`{"did":"did:plc:escaped\"1","time_us":1725500001000000,"kind":"commit","operation":"create","event":"\u0061pp.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:escaped\"1","time_us":1725500009500000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:alice","time_us":1725500000000000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:alice","time_us":1725503605000000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:bob","time_us":1725500000000000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:carol","time_us":-1,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:carol","time_us":-3600000001,"kind":"commit","operation":"create","event":"app.bsky.feed.repost"}`),
		[]byte(`{"did":"did:plc:dave","time_us":-1000000,"kind":"commit","operation":"create","event":"app.bsky.feed.like"}`),
		[]byte(`{"did":"did:plc:eve","time_us":86399999999,"kind":"commit","operation":"create","event":"app.bsky.graph.follow"}`),
		[]byte(`{"did":"did:plc:alice","time_us":1725500000000000,"kind":"identity","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:alice","time_us":1725500000000000,"kind":"commit","operation":"delete","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:missing-event","time_us":1000000,"kind":"commit","operation":"create"}`),
		[]byte(`{"did":"did:plc:null-event","time_us":null,"kind":"commit","operation":"create","event":null}`),
		[]byte(`{"did":"did:plc:no-event","time_us":"1725500002000000","kind":"account"}`),
		[]byte(`{"did":null,"time_us":"not-a-number","kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:float-ts","time_us":1725500003500000.9,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:bool-event","kind":"commit","operation":"create","event":true}`),
		[]byte(`{"did":12345,"time_us":0,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":1234567.5,"time_us":1725500004000000,"kind":"commit","operation":"create","event":1234567.5}`),
		[]byte(`{"did":"1234567.5","time_us":1725500005000000,"kind":"commit","operation":"create","event":"1234567.5"}`),
		[]byte(`{"did":1234567.5,"time_us":1725500006000000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"1234567.5","time_us":1725500009000000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":[],"time_us":1725500010000000,"kind":"commit","operation":"create","event":"app.bsky.feed.post"}`),
		[]byte(`{"did":"did:plc:obj-event","time_us":1725500011000000,"kind":"commit","operation":"create","event":{"nested":1}}`),
	}
	for i := 0; i < 240; i++ {
		col := "app.bsky.feed.like"
		switch i % 4 {
		case 0:
			col = "app.bsky.feed.post"
		case 1:
			col = "app.bsky.feed.repost"
		case 2:
			col = "app.bsky.graph.follow"
		}
		ts := int64(1725500000000000) + int64(i)*3_600_000_000/3
		docs = append(docs, []byte(fmt.Sprintf(
			`{"did":"did:plc:user-%02d","time_us":%d,"kind":"commit","operation":"create","event":%q}`,
			i%17, ts, col,
		)))
	}
	return docs
}

func TestRowStoreQueriesParity_SyntheticEdgeCases(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	projections := []string{"full", "minimal"}

	for _, format := range formats {
		for _, projection := range projections {
			t.Run(fmt.Sprintf("%s_%s", format, projection), func(t *testing.T) {
				docs := syntheticRowDocs(projection)
				_, col := openRowTestCollection(t, format, docs)
				cfg := runConfig{
					StorageLayout: storageLayoutRow,
					Projection:    projection,
				}
				assertRowQueryParity(t, col, cfg, len(docs))
			})
		}
	}
}

func TestRowStoreQueriesParity_EmptyCollection(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	projections := []string{"full", "minimal"}

	for _, format := range formats {
		for _, projection := range projections {
			t.Run(fmt.Sprintf("%s_%s", format, projection), func(t *testing.T) {
				_, col := openRowTestCollection(t, format, nil)
				cfg := runConfig{
					StorageLayout: storageLayoutRow,
					Projection:    projection,
				}
				assertRowQueryParity(t, col, cfg, 0)
			})
		}
	}
}

func loadBlueskyFixtureDocs(t *testing.T, projection string) [][]byte {
	t.Helper()
	fixturePath := filepath.Join("..", "..", "testdata", "bluesky", "file_0001.json")
	f, err := os.Open(fixturePath)
	if err != nil {
		t.Fatalf("open fixture %s: %v", fixturePath, err)
	}
	defer func() { _ = f.Close() }()

	var docs [][]byte
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 1024*1024), 16*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if projection == "full" {
			docs = append(docs, bytes.Clone(line))
			continue
		}
		doc, err := buildDocument(line, collections.DocumentFormatJSON, "minimal", storageLayoutRow, nil)
		if err != nil {
			t.Fatalf("build minimal doc: %v", err)
		}
		docs = append(docs, doc)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan fixture: %v", err)
	}
	if len(docs) == 0 {
		t.Fatalf("fixture %s contained no documents", fixturePath)
	}
	return docs
}

func TestRowStoreQueriesParity_BlueskyFixture(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	projections := []string{"full", "minimal"}

	for _, format := range formats {
		for _, projection := range projections {
			t.Run(fmt.Sprintf("%s_%s", format, projection), func(t *testing.T) {
				docs := loadBlueskyFixtureDocs(t, projection)
				_, col := openRowTestCollection(t, format, docs)
				cfg := runConfig{
					StorageLayout: storageLayoutRow,
					Projection:    projection,
				}
				assertRowQueryParity(t, col, cfg, len(docs))
			})
		}
	}
}
