package region

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

type RootLock struct {
	file *os.File
	dir  string
}

func LockRoot(dir string) (*RootLock, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(abs, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("lock writer root %s: %w", abs, err), file.Close())
	}
	return &RootLock{file: file, dir: abs}, nil
}

func (r *RootLock) Dir() string {
	return r.dir
}

// Generations returns every region generation file in the root, newest first.
func (r *RootLock) Generations() ([]uint64, error) {
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if gen, ok := GenerationName(entry.Name()); ok {
			out = append(out, gen)
		}
	}
	slices.SortFunc(out, func(a, b uint64) int {
		if a > b {
			return -1
		}
		if a < b {
			return 1
		}
		return 0
	})
	return out, nil
}

// NextGeneration numbers a fresh generation above every existing file so a
// retired layout can never be handed out again.
func (r *RootLock) NextGeneration() (uint64, error) {
	generations, err := r.Generations()
	if err != nil {
		return 0, err
	}
	if len(generations) == 0 {
		return 1, nil
	}
	newest := generations[0]
	if newest == ^uint64(0) {
		return 0, fmt.Errorf("region generation exhausted")
	}
	return newest + 1, nil
}

func GenerationName(name string) (uint64, bool) {
	serial, hasPrefix := strings.CutPrefix(name, "region-")
	serial, hasSuffix := strings.CutSuffix(serial, ".shm")
	if !hasPrefix || !hasSuffix || len(serial) != 20 {
		return 0, false
	}
	n, err := strconv.ParseUint(serial, 10, 64)
	return n, err == nil && n != 0
}

func (r *RootLock) Close() error {
	if r.file == nil {
		return nil
	}
	file := r.file
	r.file = nil
	return file.Close()
}
