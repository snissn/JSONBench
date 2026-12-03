package main

import (
	"context"
	"os"
	"sync"

	"github.com/tidwall/gjson"
)

const (
	parallelReaderChanBuffer        = 2
	parallelReaderChunkReserveBytes = 3 << 20 // 2 MiB slab + 4000*(4+1) metadata + line overshoot headroom
	parallelReaderScratchPerWorker  = 1 << 20 // gzip + bufio scanner scratch per active file reader
	parallelReaderBytesPerWorker    = int64(parallelReaderChanBuffer+1)*parallelReaderChunkReserveBytes + parallelReaderScratchPerWorker
)

type parsedLineChunk struct {
	slab  []byte
	lens  []uint32
	valid []bool
	err   error
	done  bool
	readB int64
	compB int64
}

// startParallelFileReaders decompresses and validates input files concurrently
// across at most readers active files at a time. Callers must invoke
// releaseFile after finishing each file channel so the bounded semaphore keeps
// total live in-progress + queued reader buffers strictly <= readers *
// parallelReaderBytesPerWorker with no deadlock risk.
func startParallelFileReaders(ctx context.Context, files []string, maxInputLineBytes, readers int) ([]chan parsedLineChunk, func(), func()) {
	if readers < 1 {
		readers = 1
	}
	chans := make([]chan parsedLineChunk, len(files))
	for i := range chans {
		chans[i] = make(chan parsedLineChunk, parallelReaderChanBuffer)
	}
	subCtx, cancel := context.WithCancel(ctx)
	sem := make(chan struct{}, readers)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var fileWG sync.WaitGroup
		for i, path := range files {
			select {
			case <-subCtx.Done():
				close(chans[i])
				continue
			case sem <- struct{}{}:
			}
			fileWG.Add(1)
			go func(idx int, filePath string) {
				defer fileWG.Done()
				defer close(chans[idx])
				var fileCompBytes int64
				if st, statErr := os.Stat(filePath); statErr == nil {
					fileCompBytes = st.Size()
				}
				const chunkLines = 4000
				slab := make([]byte, 0, 2<<20)
				lens := make([]uint32, 0, chunkLines)
				valid := make([]bool, 0, chunkLines)
				flush := func() bool {
					if len(lens) == 0 {
						return true
					}
					chunkBytes := int64(len(slab)) + int64(len(lens))
					ch := parsedLineChunk{slab: slab, lens: lens, valid: valid, readB: chunkBytes, compB: fileCompBytes}
					select {
					case <-subCtx.Done():
						return false
					case chans[idx] <- ch:
					}
					slab = make([]byte, 0, 2<<20)
					lens = make([]uint32, 0, chunkLines)
					valid = make([]bool, 0, chunkLines)
					return true
				}
				readBytes, compBytes, err := scanInputFile(filePath, maxInputLineBytes, func(raw []byte) error {
					if subCtx.Err() != nil {
						return errStopScan
					}
					ok := gjson.ValidBytes(raw)
					slab = append(slab, raw...)
					lens = append(lens, uint32(len(raw)))
					valid = append(valid, ok)
					const maxChunkBytes = 2 << 20
					if len(lens) >= chunkLines || len(slab) >= maxChunkBytes {
						if !flush() {
							return errStopScan
						}
					}
					return nil
				})
				if err != nil {
					if !flush() {
						return
					}
					select {
					case chans[idx] <- parsedLineChunk{err: err}:
					case <-subCtx.Done():
					}
					return
				}
				if !flush() {
					return
				}
				select {
				case chans[idx] <- parsedLineChunk{done: true, readB: readBytes, compB: compBytes}:
				case <-subCtx.Done():
				}
			}(i, path)
		}
		fileWG.Wait()
	}()
	releaseFile := func() {
		select {
		case <-sem:
		default:
		}
	}
	cleanup := func() {
		cancel()
		for _, ch := range chans {
			for range ch {
			}
		}
		wg.Wait()
	}
	return chans, releaseFile, cleanup
}
