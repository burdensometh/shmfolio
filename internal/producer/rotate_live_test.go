package producer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"shmfolio/internal/region"
)

// newLiveRotateStore builds a store on a private temp root with a controllable
// clock and long lease/session TTLs so loans stay held until a test releases
// them explicitly.
func newLiveRotateStore(t *testing.T, slots, slotBytes int) (*Store, *time.Time) {
	t.Helper()
	now := time.Unix(1_700_000_000, 0)
	cfg := Defaults(t.TempDir())
	cfg.Layout = region.Layout{Slots: slots, SlotBytes: slotBytes}
	cfg.Now = func() time.Time { return now }
	cfg.LeaseTTL = time.Hour
	cfg.SessionTTL = 2 * time.Hour
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, &now
}

func liveRotateAssertRegionFile(t *testing.T, path string, exists bool) {
	t.Helper()
	_, err := os.Stat(path)
	switch {
	case exists && err != nil:
		t.Fatalf("expected region file %s to exist: %v", path, err)
	case !exists && !os.IsNotExist(err):
		t.Fatalf("expected region file %s to be reclaimed, stat error=%v", path, err)
	}
}

func liveRotateReadDescriptorPage(t *testing.T, desc region.Descriptor) region.Page {
	t.Helper()
	mapping, err := region.Open(desc.Path, desc.Layout)
	if err != nil {
		t.Fatalf("open region %s: %v", desc.Path, err)
	}
	defer mapping.Close()
	page, err := mapping.Read(desc.Slot, desc.Sequence, true)
	if err != nil {
		t.Fatalf("read sequence %d from %s: %v", desc.Sequence, desc.Path, err)
	}
	return page
}

// TestLiveRotateWithOutstandingLoan is the core scenario: a rotation requested
// while an old page is borrowed must switch the writer to the new capacity at
// once, keep the old bytes readable, continue the sequence stream, let a
// reader joining after the switch consume new pages, and reclaim the old
// region only after the last old loan returns.
func TestLiveRotateWithOutstandingLoan(t *testing.T) {
	s, _ := newLiveRotateStore(t, 2, os.Getpagesize())

	first, err := s.Publish(testBatch("temperature", 1))
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.Open("old-reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	oldLoan, err := s.Borrow(holder.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldLoan.Pages) != 1 || oldLoan.Pages[0].Sequence != first.Sequence {
		t.Fatalf("unexpected old loan pages: %+v", oldLoan.Pages)
	}
	oldDescriptor := oldLoan.Pages[0]
	oldPath := first.Path

	// Rotation must no longer wait for the pin to drain.
	newLayout := region.Layout{Slots: 8, SlotBytes: 8192}
	generation, err := s.Rotate(newLayout)
	if err != nil {
		t.Fatalf("Rotate with an outstanding loan failed: %v", err)
	}
	if generation.ID != first.Generation+1 || generation.Layout != newLayout {
		t.Fatalf("unexpected new generation: %+v", generation)
	}
	liveRotateAssertRegionFile(t, oldPath, true)

	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation.ID != generation.ID || status.Pool.Capacity != 8 {
		t.Fatalf("status did not switch to the new geometry: %+v", status.Generation)
	}
	if len(status.Retired) != 1 || status.Retired[0].Generation != first.Generation ||
		status.Retired[0].Pool.PinnedPages != 1 || status.Retired[0].Pool.Pins != 1 {
		t.Fatalf("retired ring not advertised: %+v", status.Retired)
	}

	// The writer keeps publishing at the new capacity with continuous sequence.
	second, err := s.Publish(testBatch("temperature", 2))
	if err != nil {
		t.Fatalf("publish after rotate: %v", err)
	}
	if second.Sequence != first.Sequence+1 || second.Generation != generation.ID ||
		second.Layout != newLayout || second.Slot < 0 || second.Slot >= newLayout.Slots {
		t.Fatalf("post-rotate descriptor breaks continuity/geometry: %+v", second)
	}

	// The borrowed old page is unchanged and readable repeatedly before return.
	for i := 0; i < 3; i++ {
		page := liveRotateReadDescriptorPage(t, oldDescriptor)
		if page.Descriptor != oldDescriptor {
			t.Fatalf("reread %d descriptor changed: %+v vs %+v", i, page.Descriptor, oldDescriptor)
		}
		if len(page.Samples) != 1 || page.Samples[0].Reading != 1 || page.Descriptor.Checksum != first.Checksum {
			t.Fatalf("reread %d returned bad original data: %+v", i, page)
		}
	}

	// Consistency check spans the active ring and the pinned retired ring.
	consistency, err := s.Check()
	if err != nil {
		t.Fatalf("Check with cross-generation pin: %v", err)
	}
	if consistency.Generation != generation.ID || consistency.Checked != 2 ||
		consistency.Pins != 1 || consistency.RetiredGenerations != 1 || consistency.RetiredPages != 1 {
		t.Fatalf("unexpected cross-generation consistency: %+v", consistency)
	}

	// A subscriber that joins after the switch catches the post-switch page.
	late, err := s.Open("new-reader", "", second.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	newLoan, err := s.Borrow(late.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(newLoan.Pages) != 1 || newLoan.Pages[0].Sequence != second.Sequence ||
		newLoan.Pages[0].Generation != generation.ID {
		t.Fatalf("late reader did not receive post-switch page: %+v", newLoan.Pages)
	}
	newPage := liveRotateReadDescriptorPage(t, newLoan.Pages[0])
	if len(newPage.Samples) != 1 || newPage.Samples[0].Reading != 2 {
		t.Fatalf("post-switch page data wrong: %+v", newPage.Samples)
	}

	// Returning the last old loan reclaims the old region immediately.
	if _, err := s.Return(holder.Session, oldLoan.Token); err != nil {
		t.Fatalf("return old loan: %v", err)
	}
	liveRotateAssertRegionFile(t, oldPath, false)
	status, err = s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Retired) != 0 || status.Counters.ReclaimedRings != 1 {
		t.Fatalf("old ring not reclaimed/advertised: retired=%+v reclaimed=%d",
			status.Retired, status.Counters.ReclaimedRings)
	}

	// The still-open new-reader loan keeps the active ring's pin accounting sane.
	consistency, err = s.Check()
	if err != nil {
		t.Fatalf("Check after old reclaim: %v", err)
	}
	if consistency.Pins != 1 || consistency.RetiredGenerations != 0 {
		t.Fatalf("unexpected consistency after reclaim: %+v", consistency)
	}
	if _, err := s.Return(late.Session, newLoan.Token); err != nil {
		t.Fatalf("return new loan: %v", err)
	}
	if consistency, err := s.Check(); err != nil || consistency.Pins != 0 {
		t.Fatalf("final check failed: %+v %v", consistency, err)
	}
}

// TestMultipleRotationsAcrossLoans exercises several rotations in one process
// with loans living on different generations: sequences stay contiguous and
// each retired region is reclaimed independently when its own last pin goes.
func TestMultipleRotationsAcrossLoans(t *testing.T) {
	s, _ := newLiveRotateStore(t, 2, os.Getpagesize())

	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	holderA, err := s.Open("a", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loanA, err := s.Borrow(holderA.Session, 1)
	if err != nil {
		t.Fatal(err)
	}

	gen2, err := s.Rotate(region.Layout{Slots: 4, SlotBytes: os.Getpagesize()})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Publish(testBatch("t", 2))
	if err != nil {
		t.Fatal(err)
	}
	holderB, err := s.Open("b", "", 2)
	if err != nil {
		t.Fatal(err)
	}
	loanB, err := s.Borrow(holderB.Session, 1)
	if err != nil {
		t.Fatal(err)
	}

	gen3, err := s.Rotate(region.Layout{Slots: 8, SlotBytes: os.Getpagesize()})
	if err != nil {
		t.Fatal(err)
	}
	third, err := s.Publish(testBatch("t", 3))
	if err != nil {
		t.Fatal(err)
	}

	if first.Sequence != 1 || second.Sequence != 2 || third.Sequence != 3 {
		t.Fatalf("sequence stream not continuous across rotations: %d %d %d",
			first.Sequence, second.Sequence, third.Sequence)
	}
	if first.Generation != 1 || gen2.ID != 2 || second.Generation != 2 ||
		gen3.ID != 3 || third.Generation != 3 {
		t.Fatalf("generation identities wrong: first=%d gen2=%d second=%d gen3=%d third=%d",
			first.Generation, gen2.ID, second.Generation, gen3.ID, third.Generation)
	}

	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Retired) != 2 || status.Retired[0].Generation != 1 || status.Retired[1].Generation != 2 {
		t.Fatalf("expected generations 1 and 2 parked in order: %+v", status.Retired)
	}
	if consistency, err := s.Check(); err != nil || consistency.Checked != 3 ||
		consistency.Pins != 2 || consistency.RetiredGenerations != 2 {
		t.Fatalf("multi-generation check failed: %+v %v", consistency, err)
	}

	// Both old generations still serve their original bytes.
	for _, desc := range []region.Descriptor{loanA.Pages[0], loanB.Pages[0]} {
		page := liveRotateReadDescriptorPage(t, desc)
		want := float64(desc.Sequence)
		if len(page.Samples) != 1 || page.Samples[0].Reading != want {
			t.Fatalf("generation %d sequence %d data wrong: %+v", desc.Generation, desc.Sequence, page.Samples)
		}
	}

	// Returning A's loan reclaims only generation 1; generation 2 stays pinned.
	if _, err := s.Return(holderA.Session, loanA.Token); err != nil {
		t.Fatal(err)
	}
	liveRotateAssertRegionFile(t, first.Path, false)
	liveRotateAssertRegionFile(t, second.Path, true)
	liveRotateAssertRegionFile(t, third.Path, true)
	status, _ = s.Status()
	if len(status.Retired) != 1 || status.Retired[0].Generation != 2 {
		t.Fatalf("only generation 2 should remain retired: %+v", status.Retired)
	}

	// Returning B reclaims generation 2 as well.
	if _, err := s.Return(holderB.Session, loanB.Token); err != nil {
		t.Fatal(err)
	}
	liveRotateAssertRegionFile(t, second.Path, false)
	liveRotateAssertRegionFile(t, third.Path, true)
	status, _ = s.Status()
	if len(status.Retired) != 0 || status.Counters.Rotations != 2 || status.Counters.ReclaimedRings != 2 {
		t.Fatalf("post-drain state wrong: retired=%+v counters=%+v", status.Retired, status.Counters)
	}
	if consistency, err := s.Check(); err != nil || consistency.Pins != 0 || consistency.Checked != 1 {
		t.Fatalf("final multi-rotation check failed: %+v %v", consistency, err)
	}
}

// TestRotateWithoutPinsRemovesOldRegionImmediately preserves the original
// fast path: a rotation with no outstanding loans retires and unlinks the old
// backing file right away.
func TestRotateWithoutPinsRemovesOldRegionImmediately(t *testing.T) {
	s, _ := newLiveRotateStore(t, 2, os.Getpagesize())
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	generation, err := s.Rotate(region.Layout{Slots: 4, SlotBytes: os.Getpagesize()})
	if err != nil {
		t.Fatal(err)
	}
	liveRotateAssertRegionFile(t, first.Path, false)
	liveRotateAssertRegionFile(t, generation.Path, true)
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Retired) != 0 || status.Counters.ReclaimedRings != 1 {
		t.Fatalf("unexpected retired state: %+v", status.Retired)
	}
	second, err := s.Publish(testBatch("t", 2))
	if err != nil {
		t.Fatal(err)
	}
	if second.Sequence != 2 || second.Generation == first.Generation {
		t.Fatalf("sequence/generation after pinless rotate wrong: %+v", second)
	}
	if consistency, err := s.Check(); err != nil || consistency.Checked != 1 {
		t.Fatalf("check after pinless rotation failed: %+v %v", consistency, err)
	}
}

// TestExpiredLoanReclaimsRetiredRing ensures lease expiry releases the pin and
// reclaims a parked region without an explicit return.
func TestExpiredLoanReclaimsRetiredRing(t *testing.T) {
	now := time.Unix(42, 0)
	cfg := Defaults(t.TempDir())
	cfg.Layout = region.Layout{Slots: 2, SlotBytes: os.Getpagesize()}
	cfg.Now = func() time.Time { return now }
	cfg.LeaseTTL = time.Second
	cfg.SessionTTL = 2 * time.Second
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.Open("expiring", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(holder.Session, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Rotate(region.Layout{Slots: 4, SlotBytes: os.Getpagesize()}); err != nil {
		t.Fatal(err)
	}
	liveRotateAssertRegionFile(t, first.Path, true)

	now = now.Add(2 * time.Second)
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}
	liveRotateAssertRegionFile(t, first.Path, false)
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Counters.ExpiredLoans != 1 || status.Counters.ReclaimedRings != 1 {
		t.Fatalf("expiry/reclaim accounting wrong: %+v", status.Counters)
	}
}

// TestCloseSessionReleasesRetiredRing verifies closing a subscriber registry
// entry returns its loans and reclaims the ring parked behind them.
func TestCloseSessionReleasesRetiredRing(t *testing.T) {
	s, _ := newLiveRotateStore(t, 2, os.Getpagesize())
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.Open("closing", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(holder.Session, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Rotate(region.Layout{Slots: 4, SlotBytes: os.Getpagesize()}); err != nil {
		t.Fatal(err)
	}
	liveRotateAssertRegionFile(t, first.Path, true)
	if err := s.CloseSession(holder.Session); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	liveRotateAssertRegionFile(t, first.Path, false)
	if consistency, err := s.Check(); err != nil || consistency.Pins != 0 {
		t.Fatalf("check after session close failed: %+v %v", consistency, err)
	}
}

// TestRetiredRingFilesAreGenerationDistinct guards the naming scheme that
// lets old and new regions coexist in one root.
func TestRetiredRingFilesAreGenerationDistinct(t *testing.T) {
	s, _ := newLiveRotateStore(t, 2, os.Getpagesize())
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.Open("u", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(holder.Session, 1); err != nil {
		t.Fatal(err)
	}
	gen2, err := s.Rotate(region.Layout{Slots: 4, SlotBytes: os.Getpagesize()})
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(first.Path) == filepath.Base(gen2.Path) {
		t.Fatalf("generations share a file name: %s", first.Path)
	}
	entries, err := os.ReadDir(s.cfg.Root)
	if err != nil {
		t.Fatal(err)
	}
	var regions int
	for _, entry := range entries {
		if _, ok := region.GenerationName(entry.Name()); ok {
			regions++
		}
	}
	if regions != 2 {
		t.Fatalf("expected two coexisting region files, got %d", regions)
	}
}
