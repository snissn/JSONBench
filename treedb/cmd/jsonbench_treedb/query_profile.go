package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
)

type queryAttemptProfile struct {
	Attempt             int    `json:"attempt"`
	CPUProfile          string `json:"cpu_profile,omitempty"`
	AllocsProfile       string `json:"allocs_profile,omitempty"`
	AllocsBeforeProfile string `json:"allocs_before_profile,omitempty"`
}

type phaseProfileFiles struct {
	Phase               string `json:"phase"`
	CPUProfile          string `json:"cpu_profile,omitempty"`
	AllocsBeforeProfile string `json:"allocs_before_profile,omitempty"`
	AllocsAfterProfile  string `json:"allocs_after_profile,omitempty"`
	HeapAfterProfile    string `json:"heap_after_profile,omitempty"`
}

type activeQueryProfile struct {
	attemptProfile queryAttemptProfile
	cpuFile        *os.File
}

type profileErrWriter struct {
	mu  sync.Mutex
	w   io.Writer
	err error
}

func (p *profileErrWriter) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	if err != nil {
		p.mu.Lock()
		if p.err == nil {
			p.err = err
		}
		p.mu.Unlock()
	}
	return n, err
}

func (p *profileErrWriter) Err() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

type activePhaseProfile struct {
	files     phaseProfileFiles
	cpuFile   *os.File
	cpuWriter *profileErrWriter
}

func writeNamedProfile(path, profileName string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	var writeErr error
	if prof := pprof.Lookup(profileName); prof != nil {
		writeErr = prof.WriteTo(f, 0)
	}
	closeErr := f.Close()
	return errors.Join(writeErr, closeErr)
}

func startPhaseProfile(dir, phase string) (*activePhaseProfile, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create %s profile dir: %w", phase, err)
	}
	baseName := sanitizeProfileName(phase)
	runtime.GC()
	beforePath := filepath.Join(dir, "allocs_"+baseName+"_before.pprof")
	if err := writeNamedProfile(beforePath, "allocs"); err != nil {
		return nil, fmt.Errorf("write %s before allocs profile: %w", phase, err)
	}
	cpuPath := filepath.Join(dir, "cpu_"+baseName+".pprof")
	cpuFile, err := os.Create(cpuPath)
	if err != nil {
		return nil, fmt.Errorf("create %s cpu profile: %w", phase, err)
	}
	cpuWriter := &profileErrWriter{w: cpuFile}
	if err := pprof.StartCPUProfile(cpuWriter); err != nil {
		_ = cpuFile.Close()
		_ = os.Remove(cpuPath)
		return nil, fmt.Errorf("start %s cpu profile: %w", phase, err)
	}
	return &activePhaseProfile{
		files: phaseProfileFiles{
			Phase:               phase,
			CPUProfile:          cpuPath,
			AllocsBeforeProfile: beforePath,
		},
		cpuFile:   cpuFile,
		cpuWriter: cpuWriter,
	}, nil
}

func (p *activePhaseProfile) Stop(dir, phase string) (phaseProfileFiles, error) {
	if p == nil {
		return phaseProfileFiles{}, nil
	}
	pprof.StopCPUProfile()
	var errs []error
	if writeErr := p.cpuWriter.Err(); writeErr != nil {
		p.files.CPUProfile = ""
		errs = append(errs, fmt.Errorf("write %s cpu profile: %w", phase, writeErr))
	}
	if err := p.cpuFile.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close %s cpu profile: %w", phase, err))
	}
	runtime.GC()
	baseName := sanitizeProfileName(phase)
	afterPath := filepath.Join(dir, "allocs_"+baseName+"_after.pprof")
	if err := writeNamedProfile(afterPath, "allocs"); err != nil {
		errs = append(errs, fmt.Errorf("write %s after allocs profile: %w", phase, err))
	} else {
		p.files.AllocsAfterProfile = afterPath
	}
	heapPath := filepath.Join(dir, "heap_"+baseName+"_after.pprof")
	if err := writeNamedProfile(heapPath, "heap"); err != nil {
		errs = append(errs, fmt.Errorf("write %s after heap profile: %w", phase, err))
	} else {
		p.files.HeapAfterProfile = heapPath
	}
	return p.files, errors.Join(errs...)
}

func startQueryAttemptProfile(dir, query string, attempt int) (*activeQueryProfile, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create query profile dir: %w", err)
	}
	base := fmt.Sprintf("%s_attempt%d", sanitizeProfileName(query), attempt)
	runtime.GC()
	beforePath := filepath.Join(dir, "allocs_"+base+"_before.pprof")
	if err := writeNamedProfile(beforePath, "allocs"); err != nil {
		return nil, fmt.Errorf("write query before allocs profile: %w", err)
	}
	cpuPath := filepath.Join(dir, "cpu_"+base+".pprof")
	cpuFile, err := os.Create(cpuPath)
	if err != nil {
		return nil, fmt.Errorf("create query cpu profile: %w", err)
	}
	if err := pprof.StartCPUProfile(cpuFile); err != nil {
		_ = cpuFile.Close()
		_ = os.Remove(cpuPath)
		return nil, fmt.Errorf("start query cpu profile: %w", err)
	}
	return &activeQueryProfile{
		attemptProfile: queryAttemptProfile{
			Attempt:             attempt,
			CPUProfile:          cpuPath,
			AllocsBeforeProfile: beforePath,
		},
		cpuFile: cpuFile,
	}, nil
}

func (p *activeQueryProfile) Stop(dir, query string, attempt int) (queryAttemptProfile, error) {
	if p == nil {
		return queryAttemptProfile{}, nil
	}
	pprof.StopCPUProfile()
	var errs []error
	if err := p.cpuFile.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close query cpu profile: %w", err))
	}
	runtime.GC()
	base := fmt.Sprintf("%s_attempt%d", sanitizeProfileName(query), attempt)
	allocsPath := filepath.Join(dir, "allocs_"+base+".pprof")
	if err := writeNamedProfile(allocsPath, "allocs"); err != nil {
		errs = append(errs, fmt.Errorf("write query allocs profile: %w", err))
		return p.attemptProfile, errors.Join(errs...)
	}
	p.attemptProfile.AllocsProfile = allocsPath
	return p.attemptProfile, errors.Join(errs...)
}

func sanitizeProfileName(raw string) string {
	raw = strings.TrimSpace(strings.ToLower(raw))
	if raw == "" {
		return "query"
	}
	var b strings.Builder
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "query"
	}
	return out
}
