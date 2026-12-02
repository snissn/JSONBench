package main

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/tidwall/gjson"
)

var (
	rowBytesCommit     = []byte("commit")
	rowBytesCreate     = []byte("create")
	rowBytesFeedPost   = []byte("app.bsky.feed.post")
	rowBytesFeedRepost = []byte("app.bsky.feed.repost")
	rowBytesFeedLike   = []byte("app.bsky.feed.like")
	rowBytesTrue       = []byte("true")
	rowBytesFalse      = []byte("false")
)

var rowQ3EventNames = [3]string{
	"app.bsky.feed.post",
	"app.bsky.feed.repost",
	"app.bsky.feed.like",
}

func rowScanWorkerCount() int {
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		return 1
	}
	return workers
}

func rowProjectionPath(projection, logical string) string {
	if projection == "full" {
		switch logical {
		case "event":
			return "commit.collection"
		case "did":
			return "did"
		case "kind":
			return "kind"
		case "operation":
			return "commit.operation"
		case "time_us":
			return "time_us"
		}
	}
	switch logical {
	case "event":
		return "event"
	case "did":
		return "did"
	case "kind":
		return "kind"
	case "operation":
		return "operation"
	case "time_us":
		return "time_us"
	default:
		return logical
	}
}

type rowFallbackMaterializer struct {
	mu  sync.Mutex
	mat *collections.StoredDocumentJSONMaterializer
}

func newRowFallbackMaterializer(collection *collections.Collection) (*rowFallbackMaterializer, error) {
	mat, err := collection.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return nil, err
	}
	return &rowFallbackMaterializer{mat: mat}, nil
}

func (f *rowFallbackMaterializer) Close() error {
	if f == nil || f.mat == nil {
		return nil
	}
	return f.mat.Close()
}

func (f *rowFallbackMaterializer) extractOtherField(doc []byte, path string) ([]byte, error) {
	if f == nil || f.mat == nil {
		return nil, nil
	}
	if f.mat.DocumentFormat() == collections.DocumentFormatJSON {
		return []byte(gjson.GetBytes(doc, path).String()), nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, err := f.mat.StoredDocumentJSON(doc)
	if err != nil {
		return nil, err
	}
	return []byte(gjson.GetBytes(raw, path).String()), nil
}

func projectedScalarBytes(s collections.ProjectedScalar, scratch []byte, doc []byte, path string, fallback *rowFallbackMaterializer) ([]byte, error) {
	switch s.Kind {
	case collections.ProjectedScalarString:
		return s.Bytes, nil
	case collections.ProjectedScalarMissing, collections.ProjectedScalarNull:
		return nil, nil
	case collections.ProjectedScalarBool:
		if s.Bool {
			return rowBytesTrue, nil
		}
		return rowBytesFalse, nil
	case collections.ProjectedScalarInt64:
		return strconv.AppendInt(scratch[:0], s.Int64, 10), nil
	case collections.ProjectedScalarFloat64:
		// Match gjson.Result.String() which formats non-integer JSON numbers with 'f'.
		return strconv.AppendFloat(scratch[:0], s.Float64, 'f', -1, 64), nil
	case collections.ProjectedScalarOther:
		return fallback.extractOtherField(doc, path)
	default:
		return nil, nil
	}
}

func projectedScalarInt64(s collections.ProjectedScalar) int64 {
	switch s.Kind {
	case collections.ProjectedScalarInt64:
		return s.Int64
	case collections.ProjectedScalarFloat64:
		return int64(s.Float64)
	case collections.ProjectedScalarString:
		n, _ := strconv.ParseInt(string(s.Bytes), 10, 64)
		return n
	default:
		return 0
	}
}

func projectedScalarEqualsString(s collections.ProjectedScalar, want []byte) bool {
	return s.Kind == collections.ProjectedScalarString && bytes.Equal(s.Bytes, want)
}

func utcHourFromUnixMicros(timeUS int64) int {
	sec := floorUnixSecondsFromMicros(timeUS)
	secOfDay := sec % 86_400
	if secOfDay < 0 {
		secOfDay += 86_400
	}
	return int(secOfDay / 3600)
}

func runRowQ1(collection *collections.Collection, cfg runConfig, _ int) (queryComputation, error) {
	eventPath := rowProjectionPath(cfg.Projection, "event")
	paths := []string{eventPath}
	baseProj, err := collection.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
	if err != nil {
		return queryComputation{}, err
	}
	fallback, err := newRowFallbackMaterializer(collection)
	if err != nil {
		_ = baseProj.Close()
		return queryComputation{}, err
	}

	type countCell struct {
		n int64
	}
	type workerState struct {
		counts  map[string]*countCell
		scanned int
		_       [48]byte
	}
	workers := rowScanWorkerCount()
	states := make([]workerState, workers)

	scanErr := collection.ScanBorrowedDocumentsParallel(
		context.Background(),
		collections.ParallelRowScanOptions{Workers: workers},
		func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) (retErr error) {
			proj, err := baseProj.Clone()
			if err != nil {
				return err
			}
			defer func() {
				if closeErr := proj.Close(); closeErr != nil {
					retErr = errors.Join(retErr, closeErr)
				}
			}()
			st := &states[workerID]
			counts := make(map[string]*countCell, 32)
			var scalars [1]collections.ProjectedScalar
			var scratch [64]byte
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				st.scanned++
				matched, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return err
				}
				if !matched {
					continue
				}
				b, err := projectedScalarBytes(scalars[0], scratch[:0], rec.Document, eventPath, fallback)
				if err != nil {
					return err
				}
				if cell, ok := counts[string(b)]; ok {
					cell.n++
				} else {
					counts[string(b)] = &countCell{n: 1}
				}
			}
			st.counts = counts
			return nil
		},
	)
	if closeErr := baseProj.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if closeErr := fallback.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if scanErr != nil {
		return queryComputation{}, scanErr
	}

	merged := make(map[string]int64, 32)
	totalScanned := 0
	for i := range states {
		totalScanned += states[i].scanned
		for event, cell := range states[i].counts {
			merged[event] += cell.n
		}
	}

	renderStart := time.Now()
	out := make([]queryRow, 0, len(merged))
	for event, count := range merged {
		out = append(out, queryRow{"event": event, "count": count})
	}
	sort.Slice(out, func(i, j int) bool {
		ci := out[i]["count"].(int64)
		cj := out[j]["count"].(int64)
		if ci != cj {
			return ci > cj
		}
		return out[i]["event"].(string) < out[j]["event"].(string)
	})
	renderNanos := time.Since(renderStart).Nanoseconds()
	return queryComputation{
		RowsScanned: totalScanned,
		Rows:        out,
		Diagnostics: rowScanQueryDiagnostics(totalScanned, totalScanned, len(out), renderNanos),
	}, nil
}

func runRowQ2(collection *collections.Collection, cfg runConfig, _ int) (queryComputation, error) {
	eventPath := rowProjectionPath(cfg.Projection, "event")
	didPath := rowProjectionPath(cfg.Projection, "did")
	paths := []string{
		rowProjectionPath(cfg.Projection, "kind"),
		rowProjectionPath(cfg.Projection, "operation"),
		eventPath,
		didPath,
	}
	baseProj, err := collection.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{
		RequiredRawJSONSubstrings: [][]byte{rowBytesCreate},
	})
	if err != nil {
		return queryComputation{}, err
	}
	fallback, err := newRowFallbackMaterializer(collection)
	if err != nil {
		_ = baseProj.Close()
		return queryComputation{}, err
	}

	type aggregate struct {
		count int64
		users map[string]struct{}
	}
	type workerState struct {
		counts  map[string]*aggregate
		scanned int
		matched int
		_       [40]byte
	}
	workers := rowScanWorkerCount()
	states := make([]workerState, workers)

	scanErr := collection.ScanBorrowedDocumentsParallel(
		context.Background(),
		collections.ParallelRowScanOptions{Workers: workers},
		func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) (retErr error) {
			proj, err := baseProj.Clone()
			if err != nil {
				return err
			}
			defer func() {
				if closeErr := proj.Close(); closeErr != nil {
					retErr = errors.Join(retErr, closeErr)
				}
			}()
			st := &states[workerID]
			counts := make(map[string]*aggregate, 32)
			var scalars [4]collections.ProjectedScalar
			var eventScratch [64]byte
			var didScratch [64]byte
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				st.scanned++
				extracted, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return err
				}
				if !extracted {
					continue
				}
				if !projectedScalarEqualsString(scalars[0], rowBytesCommit) || !projectedScalarEqualsString(scalars[1], rowBytesCreate) {
					continue
				}
				st.matched++
				eventBytes, err := projectedScalarBytes(scalars[2], eventScratch[:0], rec.Document, eventPath, fallback)
				if err != nil {
					return err
				}
				agg := counts[string(eventBytes)]
				if agg == nil {
					agg = &aggregate{users: make(map[string]struct{}, 64)}
					counts[string(eventBytes)] = agg
				}
				agg.count++
				didBytes, err := projectedScalarBytes(scalars[3], didScratch[:0], rec.Document, didPath, fallback)
				if err != nil {
					return err
				}
				if _, exists := agg.users[string(didBytes)]; !exists {
					agg.users[string(didBytes)] = struct{}{}
				}
			}
			st.counts = counts
			return nil
		},
	)
	if closeErr := baseProj.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if closeErr := fallback.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if scanErr != nil {
		return queryComputation{}, scanErr
	}

	merged := make(map[string]*aggregate, 32)
	totalScanned := 0
	totalMatched := 0
	for i := range states {
		totalScanned += states[i].scanned
		totalMatched += states[i].matched
		for event, wAgg := range states[i].counts {
			dst := merged[event]
			if dst == nil {
				merged[event] = wAgg
				continue
			}
			dst.count += wAgg.count
			if len(wAgg.users) > len(dst.users) {
				dst.users, wAgg.users = wAgg.users, dst.users
			}
			for did := range wAgg.users {
				dst.users[did] = struct{}{}
			}
		}
	}

	renderStart := time.Now()
	out := make([]queryRow, 0, len(merged))
	for event, agg := range merged {
		out = append(out, queryRow{"event": event, "count": agg.count, "users": int64(len(agg.users))})
	}
	sort.Slice(out, func(i, j int) bool {
		ci := out[i]["count"].(int64)
		cj := out[j]["count"].(int64)
		if ci != cj {
			return ci > cj
		}
		return out[i]["event"].(string) < out[j]["event"].(string)
	})
	renderNanos := time.Since(renderStart).Nanoseconds()
	return queryComputation{
		RowsScanned: totalScanned,
		Rows:        out,
		Diagnostics: rowScanQueryDiagnostics(totalScanned, totalMatched, len(out), renderNanos),
	}, nil
}

func runRowQ3(collection *collections.Collection, cfg runConfig, _ int) (queryComputation, error) {
	paths := []string{
		rowProjectionPath(cfg.Projection, "kind"),
		rowProjectionPath(cfg.Projection, "operation"),
		rowProjectionPath(cfg.Projection, "event"),
		rowProjectionPath(cfg.Projection, "time_us"),
	}
	baseProj, err := collection.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{
		RequiredRawJSONSubstrings:    [][]byte{rowBytesCreate},
		RequiredAnyRawJSONSubstrings: [][]byte{rowBytesFeedPost, rowBytesFeedRepost, rowBytesFeedLike},
	})
	if err != nil {
		return queryComputation{}, err
	}

	type workerState struct {
		counts  [3][24]int64
		scanned int
		matched int
		_       [48]byte
	}
	workers := rowScanWorkerCount()
	states := make([]workerState, workers)

	scanErr := collection.ScanBorrowedDocumentsParallel(
		context.Background(),
		collections.ParallelRowScanOptions{Workers: workers},
		func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) (retErr error) {
			proj, err := baseProj.Clone()
			if err != nil {
				return err
			}
			defer func() {
				if closeErr := proj.Close(); closeErr != nil {
					retErr = errors.Join(retErr, closeErr)
				}
			}()
			st := &states[workerID]
			var scalars [4]collections.ProjectedScalar
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				st.scanned++
				extracted, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return err
				}
				if !extracted {
					continue
				}
				if !projectedScalarEqualsString(scalars[0], rowBytesCommit) || !projectedScalarEqualsString(scalars[1], rowBytesCreate) {
					continue
				}
				if scalars[2].Kind != collections.ProjectedScalarString {
					continue
				}
				var eventIdx int
				switch {
				case bytes.Equal(scalars[2].Bytes, rowBytesFeedPost):
					eventIdx = 0
				case bytes.Equal(scalars[2].Bytes, rowBytesFeedRepost):
					eventIdx = 1
				case bytes.Equal(scalars[2].Bytes, rowBytesFeedLike):
					eventIdx = 2
				default:
					continue
				}
				st.matched++
				hour := utcHourFromUnixMicros(projectedScalarInt64(scalars[3]))
				st.counts[eventIdx][hour]++
			}
			return nil
		},
	)
	if closeErr := baseProj.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if scanErr != nil {
		return queryComputation{}, scanErr
	}

	var totalCounts [3][24]int64
	totalScanned := 0
	totalMatched := 0
	for i := range states {
		totalScanned += states[i].scanned
		totalMatched += states[i].matched
		for e := 0; e < 3; e++ {
			for h := 0; h < 24; h++ {
				totalCounts[e][h] += states[i].counts[e][h]
			}
		}
	}

	renderStart := time.Now()
	out := make([]queryRow, 0, 72)
	for h := 0; h < 24; h++ {
		for e := 0; e < 3; e++ {
			count := totalCounts[e][h]
			if count == 0 {
				continue
			}
			out = append(out, queryRow{
				"event":       rowQ3EventNames[e],
				"hour_of_day": int64(h),
				"count":       count,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		hi := out[i]["hour_of_day"].(int64)
		hj := out[j]["hour_of_day"].(int64)
		if hi != hj {
			return hi < hj
		}
		return out[i]["event"].(string) < out[j]["event"].(string)
	})
	renderNanos := time.Since(renderStart).Nanoseconds()
	return queryComputation{
		RowsScanned: totalScanned,
		Rows:        out,
		Diagnostics: rowScanQueryDiagnostics(totalScanned, totalMatched, len(out), renderNanos),
	}, nil
}

func rowPostProjectorOptions(_ string) collections.RowFieldProjectorOptions {
	return collections.RowFieldProjectorOptions{
		RequiredRawJSONSubstrings: [][]byte{rowBytesFeedPost, rowBytesCreate},
	}
}

func runRowQ4(collection *collections.Collection, cfg runConfig, _ int) (queryComputation, error) {
	didPath := rowProjectionPath(cfg.Projection, "did")
	paths := []string{
		rowProjectionPath(cfg.Projection, "kind"),
		rowProjectionPath(cfg.Projection, "operation"),
		rowProjectionPath(cfg.Projection, "event"),
		didPath,
		rowProjectionPath(cfg.Projection, "time_us"),
	}
	baseProj, err := collection.NewRowFieldProjector(paths, rowPostProjectorOptions(cfg.Projection))
	if err != nil {
		return queryComputation{}, err
	}
	fallback, err := newRowFallbackMaterializer(collection)
	if err != nil {
		_ = baseProj.Close()
		return queryComputation{}, err
	}

	type minCell struct {
		ts int64
	}
	type workerState struct {
		first   map[string]*minCell
		scanned int
		matched int
		_       [40]byte
	}
	workers := rowScanWorkerCount()
	states := make([]workerState, workers)

	scanErr := collection.ScanBorrowedDocumentsParallel(
		context.Background(),
		collections.ParallelRowScanOptions{Workers: workers},
		func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) (retErr error) {
			proj, err := baseProj.Clone()
			if err != nil {
				return err
			}
			defer func() {
				if closeErr := proj.Close(); closeErr != nil {
					retErr = errors.Join(retErr, closeErr)
				}
			}()
			st := &states[workerID]
			first := make(map[string]*minCell, 1024)
			var scalars [5]collections.ProjectedScalar
			var didScratch [64]byte
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				st.scanned++
				extracted, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return err
				}
				if !extracted {
					continue
				}
				if !projectedScalarEqualsString(scalars[0], rowBytesCommit) ||
					!projectedScalarEqualsString(scalars[1], rowBytesCreate) ||
					!projectedScalarEqualsString(scalars[2], rowBytesFeedPost) {
					continue
				}
				st.matched++
				didBytes, err := projectedScalarBytes(scalars[3], didScratch[:0], rec.Document, didPath, fallback)
				if err != nil {
					return err
				}
				ts := projectedScalarInt64(scalars[4])
				if cell, ok := first[string(didBytes)]; ok {
					if ts < cell.ts {
						cell.ts = ts
					}
				} else {
					first[string(didBytes)] = &minCell{ts: ts}
				}
			}
			st.first = first
			return nil
		},
	)
	if closeErr := baseProj.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if closeErr := fallback.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if scanErr != nil {
		return queryComputation{}, scanErr
	}

	totalScanned := 0
	totalMatched := 0
	largestIdx := -1
	for i := range states {
		totalScanned += states[i].scanned
		totalMatched += states[i].matched
		if largestIdx < 0 || len(states[i].first) > len(states[largestIdx].first) {
			largestIdx = i
		}
	}
	var merged map[string]*minCell
	if largestIdx >= 0 && states[largestIdx].first != nil {
		merged = states[largestIdx].first
	} else {
		merged = make(map[string]*minCell)
	}
	for i := range states {
		if i == largestIdx {
			continue
		}
		for user, cell := range states[i].first {
			if dst, ok := merged[user]; ok {
				if cell.ts < dst.ts {
					dst.ts = cell.ts
				}
			} else {
				merged[user] = cell
			}
		}
	}

	renderStart := time.Now()
	out := make([]queryRow, 0, len(merged))
	for user, cell := range merged {
		out = append(out, queryRow{"user_id": user, "first_post_time_us": cell.ts})
	}
	sort.Slice(out, func(i, j int) bool {
		ti := out[i]["first_post_time_us"].(int64)
		tj := out[j]["first_post_time_us"].(int64)
		if ti != tj {
			return ti < tj
		}
		return out[i]["user_id"].(string) < out[j]["user_id"].(string)
	})
	if len(out) > 3 {
		out = out[:3]
	}
	renderNanos := time.Since(renderStart).Nanoseconds()
	return queryComputation{
		RowsScanned: totalScanned,
		Rows:        out,
		Diagnostics: rowScanQueryDiagnostics(totalScanned, totalMatched, len(out), renderNanos),
	}, nil
}

func runRowQ5(collection *collections.Collection, cfg runConfig, _ int) (queryComputation, error) {
	didPath := rowProjectionPath(cfg.Projection, "did")
	paths := []string{
		rowProjectionPath(cfg.Projection, "kind"),
		rowProjectionPath(cfg.Projection, "operation"),
		rowProjectionPath(cfg.Projection, "event"),
		didPath,
		rowProjectionPath(cfg.Projection, "time_us"),
	}
	baseProj, err := collection.NewRowFieldProjector(paths, rowPostProjectorOptions(cfg.Projection))
	if err != nil {
		return queryComputation{}, err
	}
	fallback, err := newRowFallbackMaterializer(collection)
	if err != nil {
		_ = baseProj.Close()
		return queryComputation{}, err
	}

	type spanCell struct {
		min int64
		max int64
	}
	type workerState struct {
		spans   map[string]*spanCell
		scanned int
		matched int
		_       [40]byte
	}
	workers := rowScanWorkerCount()
	states := make([]workerState, workers)

	scanErr := collection.ScanBorrowedDocumentsParallel(
		context.Background(),
		collections.ParallelRowScanOptions{Workers: workers},
		func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) (retErr error) {
			proj, err := baseProj.Clone()
			if err != nil {
				return err
			}
			defer func() {
				if closeErr := proj.Close(); closeErr != nil {
					retErr = errors.Join(retErr, closeErr)
				}
			}()
			st := &states[workerID]
			spans := make(map[string]*spanCell, 1024)
			var scalars [5]collections.ProjectedScalar
			var didScratch [64]byte
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				st.scanned++
				extracted, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return err
				}
				if !extracted {
					continue
				}
				if !projectedScalarEqualsString(scalars[0], rowBytesCommit) ||
					!projectedScalarEqualsString(scalars[1], rowBytesCreate) ||
					!projectedScalarEqualsString(scalars[2], rowBytesFeedPost) {
					continue
				}
				st.matched++
				didBytes, err := projectedScalarBytes(scalars[3], didScratch[:0], rec.Document, didPath, fallback)
				if err != nil {
					return err
				}
				ts := projectedScalarInt64(scalars[4])
				if cell, ok := spans[string(didBytes)]; ok {
					if ts < cell.min {
						cell.min = ts
					}
					if ts > cell.max {
						cell.max = ts
					}
				} else {
					spans[string(didBytes)] = &spanCell{min: ts, max: ts}
				}
			}
			st.spans = spans
			return nil
		},
	)
	if closeErr := baseProj.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if closeErr := fallback.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if scanErr != nil {
		return queryComputation{}, scanErr
	}

	totalScanned := 0
	totalMatched := 0
	largestIdx := -1
	for i := range states {
		totalScanned += states[i].scanned
		totalMatched += states[i].matched
		if largestIdx < 0 || len(states[i].spans) > len(states[largestIdx].spans) {
			largestIdx = i
		}
	}
	var merged map[string]*spanCell
	if largestIdx >= 0 && states[largestIdx].spans != nil {
		merged = states[largestIdx].spans
	} else {
		merged = make(map[string]*spanCell)
	}
	for i := range states {
		if i == largestIdx {
			continue
		}
		for user, cell := range states[i].spans {
			if dst, ok := merged[user]; ok {
				if cell.min < dst.min {
					dst.min = cell.min
				}
				if cell.max > dst.max {
					dst.max = cell.max
				}
			} else {
				merged[user] = cell
			}
		}
	}

	renderStart := time.Now()
	out := make([]queryRow, 0, len(merged))
	for user, cell := range merged {
		out = append(out, queryRow{"user_id": user, "activity_span_ms": (cell.max - cell.min) / 1000})
	}
	sort.Slice(out, func(i, j int) bool {
		si := out[i]["activity_span_ms"].(int64)
		sj := out[j]["activity_span_ms"].(int64)
		if si != sj {
			return si > sj
		}
		return out[i]["user_id"].(string) < out[j]["user_id"].(string)
	})
	if len(out) > 3 {
		out = out[:3]
	}
	renderNanos := time.Since(renderStart).Nanoseconds()
	return queryComputation{
		RowsScanned: totalScanned,
		Rows:        out,
		Diagnostics: rowScanQueryDiagnostics(totalScanned, totalMatched, len(out), renderNanos),
	}, nil
}

func runRowQExpr(collection *collections.Collection, cfg runConfig, _ int) (queryComputation, error) {
	paths := []string{rowProjectionPath(cfg.Projection, "time_us")}
	baseProj, err := collection.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
	if err != nil {
		return queryComputation{}, err
	}

	type workerState struct {
		sum     int64
		scanned int
		_       [48]byte
	}
	workers := rowScanWorkerCount()
	states := make([]workerState, workers)

	scanErr := collection.ScanBorrowedDocumentsParallel(
		context.Background(),
		collections.ParallelRowScanOptions{Workers: workers},
		func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) (retErr error) {
			proj, err := baseProj.Clone()
			if err != nil {
				return err
			}
			defer func() {
				if closeErr := proj.Close(); closeErr != nil {
					retErr = errors.Join(retErr, closeErr)
				}
			}()
			st := &states[workerID]
			var scalars [1]collections.ProjectedScalar
			for {
				rec, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				st.scanned++
				extracted, err := proj.Extract(rec.Document, scalars[:])
				if err != nil {
					return err
				}
				if !extracted {
					continue
				}
				st.sum += secondOfDaySquareFromUnixMicros(projectedScalarInt64(scalars[0]))
			}
			return nil
		},
	)
	if closeErr := baseProj.Close(); closeErr != nil {
		scanErr = errors.Join(scanErr, closeErr)
	}
	if scanErr != nil {
		return queryComputation{}, scanErr
	}

	var totalSum int64
	totalScanned := 0
	for i := range states {
		totalScanned += states[i].scanned
		totalSum += states[i].sum
	}

	renderStart := time.Now()
	out := []queryRow{{"second_of_day_square_sum": totalSum}}
	renderNanos := time.Since(renderStart).Nanoseconds()
	return queryComputation{
		RowsScanned: totalScanned,
		Rows:        out,
		Diagnostics: rowScanQueryDiagnostics(totalScanned, totalScanned, len(out), renderNanos),
	}, nil
}
