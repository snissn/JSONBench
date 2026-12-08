package main

import (
	"path/filepath"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestOpenBackendColumnStorePersistsFullCommandWALFormat(t *testing.T) {
	dir := t.TempDir()
	backend, cleanup, err := openBackend(runConfig{
		DBDir:         dir,
		Profile:       "durable",
		StorageLayout: storageLayoutColumnStoreFullPrepared,
		DataRoot:      "fast",
	})
	if err != nil {
		t.Fatalf("openBackend: %v", err)
	}
	if backend == nil {
		t.Fatalf("openBackend returned nil backend")
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	cfg, ok, err := backenddb.LoadFormatConfig(filepath.Join(dir, "maindb"))
	if err != nil {
		t.Fatalf("LoadFormatConfig(maindb): %v", err)
	}
	if !ok {
		cfg, ok, err = backenddb.LoadFormatConfig(dir)
		if err != nil {
			t.Fatalf("LoadFormatConfig(dir): %v", err)
		}
	}
	if !ok {
		t.Fatalf("format config not written")
	}
	if !cfg.RequiresCommandWALV1() {
		t.Fatalf("format config missing command WAL requirement: %+v", cfg)
	}
	if !cfg.IndexOuterLeavesInValueLog {
		t.Fatalf("IndexOuterLeavesInValueLog=false, want true so larger full-data column-store roots keep leaf_vlog pointers readable")
	}
	if cfg.IndexInternalBaseDelta {
		t.Fatalf("IndexInternalBaseDelta=true, want false with outer leaf-log refs")
	}
}

func TestOpenBackendColumnStorePromotesFastProfileToDurableContract(t *testing.T) {
	backend, cleanup, err := openBackend(runConfig{
		DBDir:         t.TempDir(),
		Profile:       "fast",
		StorageLayout: storageLayoutColumnStoreFullPrepared,
		DataRoot:      "fast",
	})
	if err != nil {
		t.Fatalf("openBackend: %v", err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	}()
	if got := backend.DurabilityMode(); got != backenddb.DurabilityDurable {
		t.Fatalf("durability=%v want durable", got)
	}
	if !backend.CommandWALEnabled() {
		t.Fatal("command WAL disabled, want enabled")
	}
}

func TestOpenBackendOptionsColumnStoreDefaultsValueLogToZSTD(t *testing.T) {
	colOpts, err := openBackendOptions(runConfig{
		DBDir:         t.TempDir(),
		Profile:       "fast",
		StorageLayout: storageLayoutColumnStoreFullPrepared,
		DataRoot:      "fast",
	})
	if err != nil {
		t.Fatalf("openBackendOptions(column-store): %v", err)
	}
	if colOpts.ValueLog.Compression != backenddb.ValueLogCompressionBlock {
		t.Fatalf("column-store ValueLog.Compression=%v want block", colOpts.ValueLog.Compression)
	}
	if colOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
		t.Fatalf("column-store ValueLog.BlockCodec=%v want zstd", colOpts.ValueLog.BlockCodec)
	}
	if colOpts.ValueLog.AllowOuterLeafZSTD {
		t.Fatal("column-store AllowOuterLeafZSTD=true want false so outer leaves remain on fast LZ4")
	}

	rowOpts, err := openBackendOptions(runConfig{
		DBDir:         t.TempDir(),
		Profile:       "fast",
		StorageLayout: storageLayoutRow,
		DataRoot:      "fast",
	})
	if err != nil {
		t.Fatalf("openBackendOptions(row): %v", err)
	}
	if rowOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockLZ4 {
		t.Fatalf("row default ValueLog.BlockCodec=%v want lz4", rowOpts.ValueLog.BlockCodec)
	}

	minlzOpts, err := openBackendOptions(runConfig{
		DBDir:         t.TempDir(),
		Profile:       "fast",
		StorageLayout: storageLayoutColumnStoreFullPrepared,
		DataRoot:      "fast",
		Compression:   "minlz",
	})
	if err != nil {
		t.Fatalf("openBackendOptions(minlz): %v", err)
	}
	if minlzOpts.ValueLog.Compression != backenddb.ValueLogCompressionBlock {
		t.Fatalf("minlz ValueLog.Compression=%v want block", minlzOpts.ValueLog.Compression)
	}
	if minlzOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockMinLZ {
		t.Fatalf("minlz ValueLog.BlockCodec=%v want minlz", minlzOpts.ValueLog.BlockCodec)
	}
}
