package pagepool

import (
	"errors"
	"slices"
	"testing"

	"shmfolio/internal/region"
)

func installSeq(t *testing.T, d *Directory, slot, seq int) {
	t.Helper()
	if _, err := d.Install(region.Descriptor{
		Header: region.Header{Sequence: uint64(seq)}, Slot: slot,
	}); err != nil {
		t.Fatalf("install seq %d slot %d: %v", seq, slot, err)
	}
}

func TestReserveEmptyRingUsesDistinctSlots(t *testing.T) {
	d := New(4)
	plan, err := d.Reserve(4)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(plan, []int{0, 1, 2, 3}) {
		t.Fatalf("unexpected plan %v", plan)
	}
	if d.Summary().Retained != 0 {
		t.Fatal("reservation must not mutate directory state")
	}
}

func TestReserveRecyclesInGroupAndSkipsPins(t *testing.T) {
	// Two retained pages; the oldest is pinned. A five-page group must never
	// touch slot 0 and must recycle its own in-group slots for later pages.
	d := New(2)
	installSeq(t, d, 0, 1)
	installSeq(t, d, 1, 2)
	if _, ok := d.Loan(1); !ok {
		t.Fatal("pin failed")
	}
	plan, err := d.Reserve(5)
	if err != nil {
		t.Fatalf("group should fit by recycling slot 1: %v", err)
	}
	for _, slot := range plan {
		if slot == 0 {
			t.Fatalf("plan %v touches the pinned slot 0", plan)
		}
	}
	if d.Summary().Pins != 1 || d.Summary().Retained != 2 {
		t.Fatal("reservation mutated directory state")
	}
}

func TestReserveFullyPinnedRing(t *testing.T) {
	d := New(2)
	installSeq(t, d, 0, 1)
	installSeq(t, d, 1, 2)
	if _, ok := d.Loan(1); !ok {
		t.Fatal("pin failed")
	}
	if _, ok := d.Loan(2); !ok {
		t.Fatal("pin failed")
	}
	for _, count := range []int{1, 3} {
		if _, err := d.Reserve(count); !errors.Is(err, ErrPinned) {
			t.Fatalf("Reserve(%d) on fully pinned ring: %v", count, err)
		}
	}
}

func TestReservePlanIsCommitCompatible(t *testing.T) {
	// Drive a real directory through the exact plan produced by Reserve and
	// confirm every planned Install succeeds in order without touching pins.
	d := New(3)
	installSeq(t, d, 0, 1)
	installSeq(t, d, 1, 2)
	if _, ok := d.Loan(1); !ok {
		t.Fatal("pin failed")
	}
	plan, err := d.Reserve(6)
	if err != nil {
		t.Fatal(err)
	}
	seq := uint64(3)
	for _, slot := range plan {
		if slot == 0 {
			t.Fatalf("plan %v touches pinned slot", plan)
		}
		installSeq(t, d, slot, int(seq))
		seq++
	}
	if d.Summary().Retained != 3 || d.Summary().Pins != 1 {
		t.Fatalf("directory state after planned commit: %+v", d.Summary())
	}
	entry, _ := d.EntryAt(0)
	if entry.Page.Sequence != 1 || entry.Pins != 1 {
		t.Fatalf("pinned page was disturbed: %+v", entry)
	}
	if err := d.Check(); err != nil {
		t.Fatal(err)
	}
}
