package reader

import (
	"os"
	"testing"
	"time"

	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

// TestCacheReadsOldAndNewRingsAcrossRotate drives the same Cache path the
// `capture` and `page` commands use: a descriptor from the pre-rotation ring
// must decode repeatedly from its original file while a descriptor from the
// post-rotation ring decodes from the new geometry.
func TestCacheReadsOldAndNewRingsAcrossRotate(t *testing.T) {
	cfg := producer.Defaults(t.TempDir())
	cfg.Layout = region.Layout{Slots: 2, SlotBytes: os.Getpagesize()}
	cfg.LeaseTTL = time.Minute
	cfg.SessionTTL = time.Hour
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	oldBatch := region.Batch{Channel: "temperature", Samples: []region.Sample{
		{TimeNS: 1_000_000, Reading: 19.75, Sensor: 1},
	}}
	oldPage, err := store.Publish(oldBatch)
	if err != nil {
		t.Fatal(err)
	}
	pos, err := store.Open("cache-reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := store.Borrow(pos.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	oldDescriptor := loan.Pages[0]
	if oldDescriptor.Checksum != oldPage.Checksum {
		t.Fatalf("loan descriptor checksum mismatch")
	}

	newLayout := region.Layout{Slots: 8, SlotBytes: 8192}
	if _, err := store.Rotate(newLayout); err != nil {
		t.Fatalf("rotate with loan: %v", err)
	}
	newBatch := region.Batch{Channel: "temperature", Samples: []region.Sample{
		{TimeNS: 2_000_000, Reading: 20.25, Sensor: 1},
		{TimeNS: 2_100_000, Reading: 2.125, Sensor: 2, Flags: 4},
	}}
	newPage, err := store.Publish(newBatch)
	if err != nil {
		t.Fatal(err)
	}
	if newPage.Sequence != oldPage.Sequence+1 || newPage.Layout != newLayout {
		t.Fatalf("new page identity wrong: %+v", newPage)
	}

	cache := NewCache(4)
	t.Cleanup(func() { _ = cache.Close() })

	// The held old page is read again and again through the cache, including
	// after the cache has also opened the new ring.
	for i := 0; i < 4; i++ {
		got, err := cache.Read(oldDescriptor, true)
		if err != nil {
			t.Fatalf("old page reread %d: %v", i, err)
		}
		if err := ValidatePage(got); err != nil {
			t.Fatalf("old page validation %d: %v", i, err)
		}
		if got.Descriptor.Checksum != oldPage.Checksum || len(got.Samples) != 1 ||
			got.Samples[0].Reading != 19.75 || got.Samples[0].TimeNS != 1_000_000 {
			t.Fatalf("old page data drifted on reread %d: %+v", i, got.Samples)
		}
	}

	gotNew, err := cache.Read(newPage, true)
	if err != nil {
		t.Fatalf("new page read: %v", err)
	}
	if err := ValidatePage(gotNew); err != nil {
		t.Fatalf("new page validation: %v", err)
	}
	if len(gotNew.Samples) != 2 || gotNew.Samples[0].Reading != 20.25 ||
		gotNew.Samples[1].Reading != 2.125 {
		t.Fatalf("new page samples wrong: %+v", gotNew.Samples)
	}

	// Returning the old loan lets the writer reclaim the old region; the new
	// ring and its page remain fully readable.
	if _, err := store.Return(pos.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(oldDescriptor.Path); !os.IsNotExist(err) {
		t.Fatalf("old region should be reclaimed after return, stat=%v", err)
	}
	again, err := cache.Read(newPage, true)
	if err != nil || len(again.Samples) != 2 {
		t.Fatalf("new ring must survive old-ring reclamation: %+v %v", again, err)
	}
}
