package producer

import (
	"errors"
	"testing"

	"shmfolio/internal/region"
)

func residentSlots(t *testing.T, r region.Residency) map[int]int {
	t.Helper()
	out := make(map[int]int, len(r.Slots))
	for slot, pages := range r.Slots {
		out[slot] = pages
	}
	return out
}

func TestPruneReleasesEmptySlotPages(t *testing.T) {
	s, _ := newTestStore(t, 4)
	published := make([]region.Descriptor, 0, 4)
	for n := int64(1); n <= 4; n++ {
		page, err := s.Publish(testBatch("t", n))
		if err != nil {
			t.Fatal(err)
		}
		published = append(published, page)
	}
	full, err := s.Residency()
	if err != nil {
		t.Fatal(err)
	}
	for slot, pages := range residentSlots(t, full) {
		if pages == 0 {
			t.Fatalf("slot %d not resident after filling the ring", slot)
		}
	}
	mappedBefore, err := s.mapping.ProcessMemory()
	if err != nil {
		t.Fatal(err)
	}
	identityBefore, err := s.mapping.Identity()
	if err != nil {
		t.Fatal(err)
	}

	pos, err := s.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := s.Borrow(pos.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(loan.Pages) != 1 {
		t.Fatalf("borrow returned %+v", loan)
	}
	held := loan.Pages[0]
	retained := published[3]

	pruned, err := s.Prune(4)
	if err != nil {
		t.Fatal(err)
	}
	if len(pruned.Removed) != 2 || pruned.Released != len(pruned.Removed) {
		t.Fatalf("prune removed/released: %+v", pruned)
	}

	// The mapping length and file size stay unchanged.
	mappedAfter, err := s.mapping.ProcessMemory()
	if err != nil {
		t.Fatal(err)
	}
	if mappedAfter.MappedBytes != mappedBefore.MappedBytes {
		t.Fatalf("mapping length changed: %d -> %d", mappedBefore.MappedBytes, mappedAfter.MappedBytes)
	}
	identityAfter, err := s.mapping.Identity()
	if err != nil {
		t.Fatal(err)
	}
	if identityAfter.FileBytes != identityBefore.FileBytes {
		t.Fatalf("file size changed: %d -> %d", identityBefore.FileBytes, identityAfter.FileBytes)
	}

	// Empty slots lost their resident pages; the pinned and retained slots keep theirs.
	after, err := s.Residency()
	if err != nil {
		t.Fatal(err)
	}
	slots := residentSlots(t, after)
	for _, page := range pruned.Removed {
		if slots[page.Slot] != 0 {
			t.Fatalf("pruned slot %d still holds %d resident pages", page.Slot, slots[page.Slot])
		}
		if _, err := s.mapping.Read(page.Slot, 0, false); !errors.Is(err, region.ErrEmpty) {
			t.Fatalf("pruned slot %d reads as %v", page.Slot, err)
		}
	}
	if slots[held.Slot] == 0 || slots[retained.Slot] == 0 {
		t.Fatalf("pinned or retained slot lost residency: %+v", slots)
	}

	// The borrowed page and the retained recent page still decode.
	reader, err := region.Open(held.Path, held.Layout)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	heldPage, err := reader.Read(held.Slot, held.Sequence, true)
	if err != nil || len(heldPage.Samples) != 1 || heldPage.Samples[0].Reading != 1 {
		t.Fatalf("borrowed page after prune: %+v %v", heldPage, err)
	}
	retainedPage, err := reader.Read(retained.Slot, retained.Sequence, true)
	if err != nil || len(retainedPage.Samples) != 1 || retainedPage.Samples[0].Reading != 4 {
		t.Fatalf("retained page after prune: %+v %v", retainedPage, err)
	}
	if _, err := s.Return(pos.Session, loan.Token); err != nil {
		t.Fatal(err)
	}

	// Refilling the released slots publishes complete new pages.
	for n := int64(5); n <= 6; n++ {
		page, err := s.Publish(testBatch("t", n))
		if err != nil {
			t.Fatal(err)
		}
		reread, err := reader.Read(page.Slot, page.Sequence, true)
		if err != nil || len(reread.Samples) != 1 || reread.Samples[0].Reading != float64(n) {
			t.Fatalf("republished page %d: %+v %v", n, reread, err)
		}
	}
	if _, err := s.Check(); err != nil {
		t.Fatal(err)
	}

	// Fill the ring again and prune again: the emptied slots drop residency again.
	for n := int64(7); n <= 8; n++ {
		if _, err := s.Publish(testBatch("t", n)); err != nil {
			t.Fatal(err)
		}
	}
	refilled, err := s.Residency()
	if err != nil {
		t.Fatal(err)
	}
	for slot, pages := range residentSlots(t, refilled) {
		if pages == 0 {
			t.Fatalf("slot %d not resident after refilling the ring", slot)
		}
	}
	again, err := s.Prune(9)
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Removed) != 4 || again.Released != 4 {
		t.Fatalf("second prune removed/released: %+v", again)
	}
	empty, err := s.Residency()
	if err != nil {
		t.Fatal(err)
	}
	if empty.ResidentPages != 0 {
		t.Fatalf("empty ring still resident: %+v", empty)
	}
	identityEnd, err := s.mapping.Identity()
	if err != nil {
		t.Fatal(err)
	}
	if identityEnd.FileBytes != identityBefore.FileBytes {
		t.Fatalf("file size changed after second prune: %d -> %d", identityBefore.FileBytes, identityEnd.FileBytes)
	}
}
