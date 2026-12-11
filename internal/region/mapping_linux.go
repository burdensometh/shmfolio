package region

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"unsafe"
)

type Mapping struct {
	path     string
	layout   Layout
	file     *os.File
	bytes    []byte
	writable bool
}

func Create(root string, gen uint64, layout Layout) (*Mapping, error) {
	if gen == 0 {
		return nil, fmt.Errorf("region generation is required")
	}
	if err := layout.Validate(os.Getpagesize()); err != nil {
		return nil, err
	}
	path := filepath.Join(root, fmt.Sprintf("region-%020d.shm", gen))
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	if err := file.Truncate(int64(layout.Bytes())); err != nil {
		return nil, errors.Join(err, file.Close(), os.Remove(path))
	}
	mapping, err := mapFile(file, layout, true)
	if err != nil {
		return nil, errors.Join(err, os.Remove(path))
	}
	return mapping, nil
}

func Open(path string, layout Layout) (*Mapping, error) {
	if err := layout.Validate(os.Getpagesize()); err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return mapFile(file, layout, false)
}

func mapFile(file *os.File, layout Layout, writable bool) (*Mapping, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() || info.Size() != int64(layout.Bytes()) {
		return nil, errors.Join(fmt.Errorf("region %s requires %d bytes", file.Name(), layout.Bytes()), file.Close())
	}
	protection := syscall.PROT_READ
	if writable {
		protection |= syscall.PROT_WRITE
	}
	data, err := syscall.Mmap(int(file.Fd()), 0, layout.Bytes(), protection, syscall.MAP_SHARED)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &Mapping{path: file.Name(), layout: layout, file: file, bytes: data, writable: writable}, nil
}

func (m *Mapping) Path() string {
	return m.path
}

func (m *Mapping) Layout() Layout {
	return m.layout
}

func (m *Mapping) slot(index int) ([]byte, error) {
	offset, err := m.layout.Offset(index)
	if err != nil {
		return nil, err
	}
	if m.bytes == nil {
		return nil, os.ErrClosed
	}
	return m.bytes[offset : offset+int64(m.layout.SlotBytes)], nil
}

func (m *Mapping) Publish(index int, generation, sequence uint64, ns int64, b Batch) (Descriptor, error) {
	if !m.writable {
		return Descriptor{}, fmt.Errorf("region is read-only")
	}
	slot, err := m.slot(index)
	if err != nil {
		return Descriptor{}, err
	}
	h, err := Write(slot, generation, sequence, ns, b)
	if err != nil {
		return Descriptor{}, err
	}
	offset, _ := m.layout.Offset(index)
	return Descriptor{Header: h, Slot: index, Offset: offset, Path: m.path, Layout: m.layout}, nil
}

// Snapshot copies the raw bytes of one slot so an unpublished group can be
// rolled back after overwriting a retained page.
func (m *Mapping) Snapshot(index int) ([]byte, error) {
	if !m.writable {
		return nil, fmt.Errorf("region is read-only")
	}
	slot, err := m.slot(index)
	if err != nil {
		return nil, err
	}
	return m.copySlot(slot), nil
}

// SlotBytes returns a copy of the raw bytes currently held in a slot. It works
// on read-only mappings and does not interpret the publication word.
func (m *Mapping) SlotBytes(index int) ([]byte, error) {
	slot, err := m.slot(index)
	if err != nil {
		return nil, err
	}
	return m.copySlot(slot), nil
}

func (m *Mapping) copySlot(slot []byte) []byte {
	out := make([]byte, len(slot))
	copy(out, slot)
	runtime.KeepAlive(m)
	return out
}

// Restore rewrites a slot from a Snapshot. The body is rebuilt first and the
// publication word is published last, matching the commit ordering in Write.
func (m *Mapping) Restore(index int, snapshot []byte) error {
	if !m.writable {
		return fmt.Errorf("region is read-only")
	}
	slot, err := m.slot(index)
	if err != nil {
		return err
	}
	if len(snapshot) != len(slot) {
		return fmt.Errorf("slot snapshot for %d has %d bytes, want %d", index, len(snapshot), len(slot))
	}
	copy(slot[8:], snapshot[8:])
	atomic.StoreUint64(publicationWord(slot), binary.LittleEndian.Uint64(snapshot[:8]))
	runtime.KeepAlive(m)
	return nil
}

func (m *Mapping) Read(index int, expected uint64, samples bool) (Page, error) {
	slot, err := m.slot(index)
	if err != nil {
		return Page{}, err
	}
	header, records, err := Read(slot, expected, samples)
	if err != nil {
		return Page{}, err
	}
	offset, _ := m.layout.Offset(index)
	return Page{Descriptor: Descriptor{
		Header: header, Slot: index, Offset: offset, Path: m.path, Layout: m.layout,
	}, Samples: records}, nil
}

func (m *Mapping) Identity() (Identity, error) {
	if m.file == nil {
		return Identity{}, os.ErrClosed
	}
	info, err := m.file.Stat()
	if err != nil {
		return Identity{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return Identity{}, fmt.Errorf("region filesystem identity unavailable")
	}
	return Identity{Device: uint64(stat.Dev), Inode: stat.Ino, FileBytes: info.Size()}, nil
}

func (m *Mapping) Residency() (Residency, error) {
	if len(m.bytes) == 0 {
		return Residency{}, os.ErrClosed
	}
	osPage := os.Getpagesize()
	vector := make([]byte, len(m.bytes)/osPage)
	_, _, errno := syscall.Syscall(
		syscall.SYS_MINCORE,
		uintptr(unsafe.Pointer(&m.bytes[0])),
		uintptr(len(m.bytes)),
		uintptr(unsafe.Pointer(&vector[0])),
	)
	runtime.KeepAlive(m)
	runtime.KeepAlive(vector)
	if errno != 0 {
		return Residency{}, errno
	}
	out := Residency{FileBytes: len(m.bytes), OSPageBytes: osPage, Slots: make([]int, m.layout.Slots)}
	pagesInSlot := m.layout.SlotBytes / osPage
	for i, value := range vector {
		if value&1 == 1 {
			out.ResidentPages++
			out.Slots[i/pagesInSlot]++
		}
	}
	return out, nil
}

func (m *Mapping) Sync() error {
	if m.file == nil {
		return os.ErrClosed
	}
	return m.file.Sync()
}

func (m *Mapping) Close() error {
	var unmap, closeErr error
	if m.bytes != nil {
		unmap = syscall.Munmap(m.bytes)
		m.bytes = nil
	}
	if m.file != nil {
		closeErr = m.file.Close()
		m.file = nil
	}
	return errors.Join(unmap, closeErr)
}

func (m *Mapping) Remove() error {
	return errors.Join(m.Close(), os.Remove(m.path))
}
