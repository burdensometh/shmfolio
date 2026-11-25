package archive

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

func archiveRecord(t *testing.T, seq uint64) Record {
	t.Helper()
	layout := region.Layout{Slots: 2, SlotBytes: os.Getpagesize()}
	m, err := region.Create(t.TempDir(), 1, layout)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	batch := region.Batch{Channel: "t", Samples: []region.Sample{{TimeNS: 10, Reading: 17.5, Sensor: 7}}}
	d, err := m.Publish(0, 1, seq, 100, batch)
	if err != nil {
		t.Fatal(err)
	}
	page := region.Page{Descriptor: d, Samples: batch.Samples}
	return Record{CapturedNS: 101, Receipt: reader.PageReceipt("source", page), Page: page}
}

func TestTailRecoveryAndReplayRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.sfa")
	w, err := OpenWriter(path, false)
	if err != nil {
		t.Fatal(err)
	}
	rec := archiveRecord(t, 1)
	first, err := w.Append(rec, true)
	if err != nil {
		t.Fatal(err)
	}
	if next, err := w.Append(rec, true); err != nil || !next.Duplicate {
		t.Fatalf("expected duplicate: %+v %v", next, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := encode(archiveRecord(t, 2))
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(data[:len(data)-8]); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if unopened, err := OpenWriter(path, false); !errors.Is(err, ErrIncomplete) {
		if unopened != nil {
			unopened.Close()
		}
		t.Fatalf("expected incomplete frame error: %v", err)
	}
	recovered, err := OpenWriter(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if state := recovered.State(); state.Bytes != first.End || state.Truncated <= 0 {
		t.Fatalf("bad recovered archive: %+v", state)
	}
	if _, err := recovered.Append(archiveRecord(t, 2), true); err != nil {
		t.Fatal(err)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
	scanner, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer scanner.Close()
	for seq := uint64(1); seq <= 2; seq++ {
		record, err := scanner.Next()
		if err != nil || record.Receipt.Sequence != seq || record.Page.Samples[0].Reading != 17.5 {
			t.Fatalf("wrong recovered frame: %+v %v", record, err)
		}
	}
	if _, err := scanner.Next(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
}
