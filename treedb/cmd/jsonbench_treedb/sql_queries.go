package main

import (
	"bufio"
	"compress/gzip"
	"context"
	stdsql "database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/pgwire"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func jsonBenchSQLForQuery(collectionName, queryName string) (string, error) {
	tbl := collectionName
	if tbl == "" {
		tbl = "bluesky"
	}
	switch queryName {
	case "q1":
		return fmt.Sprintf(
			`SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM %s AS data GROUP BY event ORDER BY count DESC, event ASC`,
			tbl,
		), nil
	case "q2":
		return fmt.Sprintf(
			`SELECT data.commit.collection AS event, count() AS count, count(DISTINCT COALESCE(data.did, '')) AS users FROM %s AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection != '' GROUP BY event ORDER BY count DESC, event ASC`,
			tbl,
		), nil
	case "q3":
		return fmt.Sprintf(
			`SELECT data.commit.collection AS event, toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, count() AS count FROM %s AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection IN ['app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like'] GROUP BY event, hour_of_day ORDER BY hour_of_day ASC, event ASC`,
			tbl,
		), nil
	case "q4", "q4a", "q4b":
		return fmt.Sprintf(
			`SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM %s AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3`,
			tbl,
		), nil
	case "q5":
		return fmt.Sprintf(
			`SELECT data.did::String AS user_id, date_diff('milliseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM %s AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY activity_span DESC LIMIT 3`,
			tbl,
		), nil
	case "qexpr":
		return fmt.Sprintf(
			`SELECT SUM((intDiv(data.time_us, 1000000) %% 86400) * (intDiv(data.time_us, 1000000) %% 86400)) AS sum_sq FROM %s AS data`,
			tbl,
		), nil
	default:
		return "", fmt.Errorf("sql query engine: unsupported query %q", queryName)
	}
}

func runSQLQueryOnce(ctx context.Context, db *stdsql.DB, collectionName, queryName string, totalRows int) (queryComputation, error) {
	sqlText, err := jsonBenchSQLForQuery(collectionName, queryName)
	if err != nil {
		return queryComputation{}, err
	}
	rows, err := db.QueryContext(ctx, sqlText)
	if err != nil {
		return queryComputation{}, fmt.Errorf("sql %s: %w", queryName, err)
	}
	defer func() { _ = rows.Close() }()

	var out []queryRow
	switch queryName {
	case "q1":
		for rows.Next() {
			var ev string
			var cnt int64
			if err := rows.Scan(&ev, &cnt); err != nil {
				return queryComputation{}, fmt.Errorf("sql q1 scan: %w", err)
			}
			out = append(out, queryRow{"event": ev, "count": cnt})
		}
	case "q2":
		for rows.Next() {
			var ev string
			var cnt, users int64
			if err := rows.Scan(&ev, &cnt, &users); err != nil {
				return queryComputation{}, fmt.Errorf("sql q2 scan: %w", err)
			}
			out = append(out, queryRow{"event": ev, "count": cnt, "users": users})
		}
	case "q3":
		for rows.Next() {
			var ev string
			var hr, cnt int64
			if err := rows.Scan(&ev, &hr, &cnt); err != nil {
				return queryComputation{}, fmt.Errorf("sql q3 scan: %w", err)
			}
			out = append(out, queryRow{"event": ev, "hour_of_day": hr, "count": cnt})
		}
	case "q4", "q4a", "q4b":
		for rows.Next() {
			var did string
			var ts int64
			if err := rows.Scan(&did, &ts); err != nil {
				return queryComputation{}, fmt.Errorf("sql %s scan: %w", queryName, err)
			}
			out = append(out, queryRow{"user_id": did, "first_post_time_us": ts})
		}
	case "q5":
		for rows.Next() {
			var did string
			var spanMS int64
			if err := rows.Scan(&did, &spanMS); err != nil {
				return queryComputation{}, fmt.Errorf("sql q5 scan: %w", err)
			}
			out = append(out, queryRow{"user_id": did, "activity_span_ms": spanMS})
		}
	case "qexpr":
		var sum int64
		if rows.Next() {
			if err := rows.Scan(&sum); err != nil {
				return queryComputation{}, fmt.Errorf("sql qexpr scan: %w", err)
			}
		}
		out = []queryRow{{"second_of_day_square_sum": sum}}
	}
	if err := rows.Err(); err != nil {
		return queryComputation{}, fmt.Errorf("sql %s rows: %w", queryName, err)
	}
	return queryComputation{
		RowsScanned: totalRows,
		Rows:        out,
		Diagnostics: queryDiagnostics{
			QueryPath:     "sql_column_sidecar",
			StorageSource: "column_sidecar",
			RowsScanned:   totalRows,
			ResultRows:    len(out),
		},
	}, nil
}

// runPGWireCopyJSONLoad streams gzipped/plain NDJSON Bluesky files into the
// target collection over loopback PostgreSQL wire protocol using:
//
//	COPY <collection> FROM STDIN (FORMAT json, ON_ERROR ignore|stop, BATCH_SIZE <N>)
func runPGWireCopyJSONLoad(manager *collections.CollectionManager, cfg runConfig, files []string) (int64, time.Duration, error) {
	srv := pgwire.New(manager, pgwire.Config{
		DefaultEngine: "document",
		DefaultFormat: collections.DocumentFormatJSON,
	})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, 0, fmt.Errorf("pgwire listen: %w", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ln) }()
	defer func() {
		_ = srv.Close()
		<-serveDone
	}()

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		return 0, 0, fmt.Errorf("pgwire dial: %w", err)
	}
	defer func() { _ = conn.Close() }()

	bw := bufio.NewWriterSize(conn, 1<<20)
	br := bufio.NewReaderSize(conn, 64<<10)

	// Send PG v3.0 StartupMessage.
	var startup []byte
	startup = binary.BigEndian.AppendUint32(startup, 0) // length placeholder
	startup = binary.BigEndian.AppendUint32(startup, 196608)
	startup = append(startup, "user\x00jsonbench\x00database\x00treedb\x00\x00"...)
	binary.BigEndian.PutUint32(startup[0:4], uint32(len(startup)))
	if _, err := bw.Write(startup); err != nil {
		return 0, 0, err
	}
	if err := bw.Flush(); err != nil {
		return 0, 0, err
	}
	for {
		typ, payload, err := readPGMsg(br)
		if err != nil {
			return 0, 0, fmt.Errorf("pgwire startup read: %w", err)
		}
		if typ == 'E' {
			return 0, 0, fmt.Errorf("pgwire startup error: %s", string(payload))
		}
		if typ == 'Z' {
			break
		}
	}

	onErr := "stop"
	if cfg.AllowErrors {
		onErr = "ignore"
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 256000
	}
	copySQL := fmt.Sprintf("COPY %s FROM STDIN (FORMAT json, ON_ERROR %s, BATCH_SIZE %d)", cfg.Collection, onErr, batchSize)

	started := time.Now()
	if err := writePGMsg(bw, 'Q', append([]byte(copySQL), 0)); err != nil {
		return 0, 0, err
	}
	if err := bw.Flush(); err != nil {
		return 0, 0, err
	}
	typ, payload, err := readPGMsg(br)
	if err != nil {
		return 0, 0, fmt.Errorf("pgwire COPY response: %w", err)
	}
	if typ != 'G' { // CopyInResponse
		return 0, 0, fmt.Errorf("pgwire expected CopyInResponse ('G'), got %q: %s", typ, string(payload))
	}

	const frameSize = 256 << 10
	frame := make([]byte, 0, frameSize)
	flushFrame := func() error {
		if len(frame) == 0 {
			return nil
		}
		if err := writePGMsg(bw, 'd', frame); err != nil {
			return err
		}
		frame = frame[:0]
		return nil
	}
	linesSent := 0
	for _, path := range files {
		if cfg.Rows > 0 && linesSent >= cfg.Rows {
			break
		}
		f, err := os.Open(path)
		if err != nil {
			return 0, 0, fmt.Errorf("open %s: %w", path, err)
		}
		var r io.Reader = f
		var gz *gzip.Reader
		if strings.HasSuffix(strings.ToLower(filepath.Base(path)), ".gz") {
			gz, err = gzip.NewReader(f)
			if err != nil {
				_ = f.Close()
				return 0, 0, fmt.Errorf("gzip %s: %w", path, err)
			}
			r = gz
		}
		lr := bufio.NewReaderSize(r, 256<<10)
		for {
			if cfg.Rows > 0 && linesSent >= cfg.Rows {
				break
			}
			line, readErr := lr.ReadBytes('\n')
			if len(line) > 0 {
				if line[len(line)-1] != '\n' {
					line = append(line, '\n')
				}
				if len(frame)+len(line) > frameSize && len(frame) > 0 {
					if err := flushFrame(); err != nil {
						if gz != nil {
							_ = gz.Close()
						}
						_ = f.Close()
						return 0, 0, fmt.Errorf("pgwire CopyData: %w", err)
					}
				}
				frame = append(frame, line...)
				linesSent++
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				if gz != nil {
					_ = gz.Close()
				}
				_ = f.Close()
				return 0, 0, fmt.Errorf("read %s: %w", path, readErr)
			}
		}
		if gz != nil {
			_ = gz.Close()
		}
		_ = f.Close()
	}
	if err := flushFrame(); err != nil {
		return 0, 0, fmt.Errorf("pgwire CopyData flush: %w", err)
	}

	if err := writePGMsg(bw, 'c', nil); err != nil { // CopyDone
		return 0, 0, err
	}
	if err := bw.Flush(); err != nil {
		return 0, 0, err
	}

	var copiedRows int64
	for {
		typ, payload, err := readPGMsg(br)
		if err != nil {
			return 0, 0, fmt.Errorf("pgwire post-copy read: %w", err)
		}
		switch typ {
		case 'E':
			return 0, 0, fmt.Errorf("pgwire COPY error: %s", string(payload))
		case 'C':
			tag := strings.TrimSuffix(string(payload), "\x00")
			_, _ = fmt.Sscanf(tag, "COPY %d", &copiedRows)
		case 'Z':
			return copiedRows, time.Since(started), nil
		}
	}
}

func writePGMsg(w *bufio.Writer, typ byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func readPGMsg(r *bufio.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("invalid pgwire length %d", n+4)
	}
	payload := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], payload, nil
}

func openSQLBenchDB(manager *collections.CollectionManager, maxMemBytes int64) *stdsql.DB {
	if maxMemBytes < 8<<30 {
		maxMemBytes = 8 << 30
	}
	return tdbsql.OpenDB(
		manager,
		tdbsql.WithMaxMemoryBytes(maxMemBytes),
		tdbsql.WithMaxScanDocs(1<<40),
	)
}
