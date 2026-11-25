package archive

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"

	"shmfolio/internal/reader"
)

type Writer struct {
	file    *os.File
	mu      sync.Mutex
	offset  int64
	tail    map[string]reader.Receipt
	broken  bool
	removed int64
}

type AppendResult struct {
	Receipt   reader.Receipt `json:"receipt"`
	Offset    int64          `json:"offset"`
	End       int64          `json:"end"`
	Duplicate bool           `json:"duplicate"`
}

type WriterState struct {
	Bytes     int64                     `json:"bytes"`
	Truncated int64                     `json:"truncated_bytes"`
	Tail      map[string]reader.Receipt `json:"tail_by_source"`
}

func OpenWriter(path string, recoverTail bool) (*Writer, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("capture archive already has a writer: %w", err), file.Close())
	}
	out := &Writer{file: file, tail: make(map[string]reader.Receipt), offset: fileHeaderBytes}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, errors.Join(fmt.Errorf("capture archive must be a regular file"), file.Close())
	}
	if info.Size() == 0 {
		header := makeFileHeader()
		if err := writeAt(file, header[:], 0); err != nil {
			return nil, errors.Join(err, file.Close())
		}
		return out, nil
	}
	if err := checkFileHeader(file); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if err := out.scan(info.Size(), recoverTail); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return out, nil
}

func (w *Writer) scan(size int64, recoverTail bool) error {
	for w.offset < size {
		record, end, err := readFrame(w.file, w.offset, size)
		if errors.Is(err, ErrIncomplete) && recoverTail {
			if err := w.file.Truncate(w.offset); err != nil {
				return err
			}
			if err := w.file.Sync(); err != nil {
				return err
			}
			w.removed = size - w.offset
			return nil
		}
		if err != nil {
			return err
		}
		previous := w.tail[record.Receipt.Source]
		if previous.Sequence != 0 && previous.Sequence >= record.Receipt.Sequence {
			return fmt.Errorf("%w: nonmonotonic capture from %q at %d", ErrCorrupt, record.Receipt.Source, w.offset)
		}
		w.tail[record.Receipt.Source] = record.Receipt
		w.offset = end
	}
	return nil
}

func (w *Writer) Append(record Record, sync bool) (AppendResult, error) {
	data, err := encode(record)
	if err != nil {
		return AppendResult{}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil || w.broken {
		return AppendResult{}, fmt.Errorf("archive writer is closed or has a failed append")
	}
	previous := w.tail[record.Receipt.Source]
	out := AppendResult{Receipt: record.Receipt, Offset: w.offset, End: w.offset}
	if record.Receipt.Sequence <= previous.Sequence {
		if record.Receipt == previous {
			out.Duplicate = true
			return out, nil
		}
		return AppendResult{}, fmt.Errorf("source %q already advanced past sequence %d",
			record.Receipt.Source, record.Receipt.Sequence)
	}
	if err := writeAt(w.file, data, w.offset); err != nil {
		w.broken = true
		return AppendResult{}, errors.Join(err, w.file.Truncate(w.offset))
	}
	if sync {
		if err := w.file.Sync(); err != nil {
			w.broken = true
			return AppendResult{}, err
		}
	}
	w.offset += int64(len(data))
	w.tail[record.Receipt.Source] = record.Receipt
	out.End = w.offset
	return out, nil
}

func writeAt(file *os.File, data []byte, offset int64) error {
	n, err := file.WriteAt(data, offset)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func (w *Writer) State() WriterState {
	w.mu.Lock()
	defer w.mu.Unlock()
	tail := make(map[string]reader.Receipt, len(w.tail))
	for key, record := range w.tail {
		tail[key] = record
	}
	return WriterState{Bytes: w.offset, Truncated: w.removed, Tail: tail}
}

func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := errors.Join(w.file.Sync(), w.file.Close())
	w.file = nil
	return err
}

type Scanner struct {
	file   *os.File
	offset int64
	size   int64
}

func Open(path string) (*Scanner, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, errors.Join(fmt.Errorf("capture archive must be a regular file"), file.Close())
	}
	if err := checkFileHeader(file); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &Scanner{file: file, offset: fileHeaderBytes, size: info.Size()}, nil
}

func (s *Scanner) Offset() int64 {
	return s.offset
}

func (s *Scanner) Next() (Record, error) {
	if s.file == nil {
		return Record{}, os.ErrClosed
	}
	record, end, err := readFrame(s.file, s.offset, s.size)
	if err != nil {
		return Record{}, err
	}
	s.offset = end
	return record, nil
}

func (s *Scanner) Close() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}
