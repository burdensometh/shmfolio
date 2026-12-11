package producer

import (
	"errors"
	"testing"
	"time"

	"shmfolio/internal/region"
)

func s161SnapshotProblemCode(t *testing.T, err error) Code {
	t.Helper()
	var problem *Problem
	if !errors.As(err, &problem) {
		t.Fatalf("expected *Problem, got %T: %v", err, err)
	}
	return problem.Code
}

func s161SnapshotSegmentCode(t *testing.T, s *Store, ticket string, from, count int) Code {
	t.Helper()
	_, err := s.SnapshotSegment(ticket, from, count)
	return s161SnapshotProblemCode(t, err)
}

// TestSnapshotFreezesPhysicalViewAcrossTurnover is the core requirement:
// a fixed view captures slot identities once; heavy writer turnover afterwards
// must not change what later segments report, and the writer must never block.
func TestS161SnapshotFreezesPhysicalViewAcrossTurnover(t *testing.T) {
	s, _ := newTestStore(t, 4)
	want := make(map[int]uint64, 4)
	for n := int64(1); n <= 4; n++ {
		page, err := s.Publish(testBatch("temperature", n*1000))
		if err != nil {
			t.Fatalf("seed publish %d: %v", n, err)
		}
		want[page.Slot] = page.Sequence
	}
	view, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if view.TotalSlots != 4 || view.Head != 5 || view.Ticket == "" {
		t.Fatalf("unexpected view: %+v", view)
	}
	if view.Generation != s.generation.ID {
		t.Fatalf("view generation %d != active %d", view.Generation, s.generation.ID)
	}

	// Turn the ring over several times while the inspection is open. With
	// four slots, sequences 5..24 replace every frozen slot repeatedly.
	for n := int64(5); n <= 24; n++ {
		page, err := s.Publish(testBatch("temperature", n*1000))
		if err != nil {
			t.Fatalf("writer must advance during snapshot (n=%d): %v", n, err)
		}
		if page.Sequence != uint64(n) {
			t.Fatalf("writer sequence drifted: got %d want %d", page.Sequence, n)
		}
	}
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.NextSequence != 25 {
		t.Fatalf("writer head must reach 25, got %d", status.NextSequence)
	}
	if status.Counters.Blocked != 0 {
		t.Fatalf("snapshot must not create slot pins that block writes, blocked=%d", status.Counters.Blocked)
	}

	// Walk the fixed view in two segments of width 2, after the churn.
	seen := make(map[int]SnapshotSlotResult, 4)
	for from := 0; from < 4; from += 2 {
		segment, err := s.SnapshotSegment(view.Ticket, from, 2)
		if err != nil {
			t.Fatalf("segment from=%d: %v", from, err)
		}
		if segment.Ticket != view.Ticket || segment.Generation != view.Generation || segment.CapturedNS != view.CapturedNS {
			t.Fatalf("segment identity not pinned to the view: %+v", segment)
		}
		if segment.Count != 2 || segment.Returned != 2 {
			t.Fatalf("segment width wrong at from=%d: %+v", from, segment)
		}
		if segment.Next != from+2 {
			t.Fatalf("cursor: next=%d want %d", segment.Next, from+2)
		}
		if segment.Done != (from+2 >= 4) {
			t.Fatalf("done flag wrong at from=%d: %+v", from, segment)
		}
		for _, slot := range segment.Slots {
			seen[slot.Slot] = slot
		}
	}
	if len(seen) != 4 {
		t.Fatalf("expected 4 slot results, got %d", len(seen))
	}
	for slot, seq := range want {
		got := seen[slot]
		if got.State != region.SlotPresent {
			t.Fatalf("slot %d frozen state=%s error=%q, want present", slot, got.State, got.Error)
		}
		if got.Sequence != seq {
			t.Fatalf("slot %d mixed time: frozen sequence %d, view reports %d", slot, seq, got.Sequence)
		}
		if got.ChecksumOK == nil || !*got.ChecksumOK {
			t.Fatalf("slot %d checksum not valid: stored=%d actual=%d err=%q",
				slot, got.ChecksumStored, got.ChecksumActual, got.Error)
		}
		if got.Metadata == nil || got.Metadata.Channel != "temperature" || got.Metadata.Count != 1 {
			t.Fatalf("slot %d metadata missing/wrong: %+v", slot, got.Metadata)
		}
		if got.Metadata.Sequence != seq || got.Offset != int64(slot)*4096 {
			t.Fatalf("slot %d metadata/offset mismatch: %+v", slot, got.Metadata)
		}
	}

	// Re-fetching an earlier segment must return identical frozen verdicts.
	again, err := s.SnapshotSegment(view.Ticket, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if again.Slots[0].Sequence != seen[0].Sequence ||
		*again.Slots[0].ChecksumOK != *seen[0].ChecksumOK {
		t.Fatalf("repeated segment changed: %+v vs %+v", again.Slots[0], seen[0])
	}
	if again.Present != 2 || again.Invalid != 0 || again.Checksum != 2 {
		t.Fatalf("first segment tallies wrong: %+v", again)
	}

	// Closing releases the view and the ticket stops working.
	if err := s.CloseSnapshot(view.Ticket); err != nil {
		t.Fatal(err)
	}
	if got := s161SnapshotSegmentCode(t, s, view.Ticket, 0, 4); got != NoSnapshot {
		t.Fatalf("after close code=%s want %s", got, NoSnapshot)
	}
	if s.SnapshotCount() != 0 {
		t.Fatalf("snapshot registry not released: %d", s.SnapshotCount())
	}
	if err := s.CloseSnapshot(view.Ticket); s161SnapshotProblemCode(t, err) != NoSnapshot {
		t.Fatal("double close must report missing snapshot")
	}
}

// TestSnapshotDoesNotConsumeReaderQuota proves the inspection resource is
// separate from subscriber sessions and per-session loans.
func TestS161SnapshotDoesNotConsumeReaderQuota(t *testing.T) {
	s, _ := newTestStore(t, 2)
	s.cfg.MaxSessions = 1
	s.cfg.MaxLoans = 1
	s.cfg.MaxSnapshots = 2
	for n := int64(1); n <= 3; n++ {
		if _, err := s.Publish(testBatch("t", n)); err != nil {
			t.Fatal(err)
		}
	}
	v1, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	v2, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if code := s161SnapshotProblemCode(t, func() error { _, err := s.OpenSnapshot(); return err }()); code != Limit {
		t.Fatalf("snapshot cap code=%s want %s", code, Limit)
	}

	// The ordinary reader still gets the only session and its one loan quota.
	pos, err := s.Open("reader", "", 1)
	if err != nil {
		t.Fatalf("ordinary reader open affected by snapshots: %v", err)
	}
	loan, err := s.Borrow(pos.Session, 1)
	if err != nil {
		t.Fatalf("ordinary reader borrow affected by snapshots: %v", err)
	}
	if len(loan.Pages) != 1 {
		t.Fatalf("loan pages=%d", len(loan.Pages))
	}
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Sessions) != 1 || status.Sessions[0].Subscriber != "reader" {
		t.Fatalf("sessions changed by snapshot: %+v", status.Sessions)
	}
	if len(status.Snapshots) != 2 {
		t.Fatalf("expected 2 snapshot statuses, got %+v", status.Snapshots)
	}
	if status.Limits.Snapshots != 2 || status.Limits.SnapshotTTLNS != int64(s.cfg.SnapshotTTL) {
		t.Fatalf("limits not reported: %+v", status.Limits)
	}

	// Return/close the reader normally; snapshots remain untouched.
	if _, err := s.Return(pos.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(pos.Session); err != nil {
		t.Fatal(err)
	}
	if s.SnapshotCount() != 2 {
		t.Fatalf("reader lifecycle disturbed snapshots: %d", s.SnapshotCount())
	}
	if err := s.CloseSnapshot(v1.Ticket); err != nil {
		t.Fatal(err)
	}
	v3, err := s.OpenSnapshot()
	if err != nil {
		t.Fatalf("released snapshot slot must be reusable: %v", err)
	}
	if err := s.CloseSnapshot(v2.Ticket); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSnapshot(v3.Ticket); err != nil {
		t.Fatal(err)
	}
}

// TestSnapshotTTLReapsIdleView verifies end-of-life resource release without
// an explicit close.
func TestS161SnapshotTTLReapsIdleView(t *testing.T) {
	s, clock := newTestStore(t, 2)
	s.cfg.SnapshotTTL = time.Second
	view, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if s.SnapshotCount() != 1 {
		t.Fatal("snapshot not registered")
	}
	*clock = clock.Add(2 * time.Second)
	status, err := s.Status() // locked() runs the reaper
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Snapshots) != 0 {
		t.Fatalf("expired snapshot still listed: %+v", status.Snapshots)
	}
	if status.Counters.ExpiredSnapshots != 1 {
		t.Fatalf("expired counter=%d want 1", status.Counters.ExpiredSnapshots)
	}
	if code := s161SnapshotSegmentCode(t, s, view.Ticket, 0, 2); code != NoSnapshot {
		t.Fatalf("expired ticket code=%s want %s", code, NoSnapshot)
	}
}

// TestSnapshotSegmentValidation checks range and width rules.
func TestS161SnapshotSegmentValidation(t *testing.T) {
	s, _ := newTestStore(t, 3)
	view, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer s.CloseSnapshot(view.Ticket)
	cases := []struct {
		from, count int
		code        Code
	}{
		{-1, 2, Invalid},
		{0, -1, Invalid},
		{4, 1, Invalid}, // from == slots is outside (from > total)
		{0, 8193, Invalid},
	}
	for _, tc := range cases {
		_, err := s.SnapshotSegment(view.Ticket, tc.from, tc.count)
		if code := s161SnapshotProblemCode(t, err); code != tc.code {
			t.Fatalf("from=%d count=%d code=%s want %s (%v)", tc.from, tc.count, code, tc.code, err)
		}
	}
	// count zero uses the default width and clamps to the ring.
	segment, err := s.SnapshotSegment(view.Ticket, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if segment.Returned != 3 || !segment.Done || segment.Next != 3 {
		t.Fatalf("default segment should cover 3 slots: %+v", segment)
	}
	// A partial tail segment reports completion correctly.
	tail, err := s.SnapshotSegment(view.Ticket, 2, 16)
	if err != nil {
		t.Fatal(err)
	}
	if tail.Returned != 1 || !tail.Done || tail.Next != 3 {
		t.Fatalf("tail segment wrong: %+v", tail)
	}
}

// TestSnapshotEmptyRingAllSlotsEmpty ensures a fresh ring view reports empty
// slots rather than errors.
func TestS161SnapshotEmptyRingAllSlotsEmpty(t *testing.T) {
	s, _ := newTestStore(t, 5)
	view, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer s.CloseSnapshot(view.Ticket)
	segment, err := s.SnapshotSegment(view.Ticket, 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	if segment.Empty != 5 || segment.Present != 0 || segment.Invalid != 0 {
		t.Fatalf("fresh ring tally wrong: %+v", segment)
	}
	for _, slot := range segment.Slots {
		if slot.State != region.SlotEmpty || slot.Sequence != 0 || slot.ChecksumOK != nil {
			t.Fatalf("empty slot result wrong: %+v", slot)
		}
	}
}

// TestS161SnapshotDoesNotBlockRotationOrChangeView checks that a snapshot adds
// no directory pins (so rotation's drain check passes) and that the frozen
// image keeps verifying against the old geometry after the active generation
// is rotated underneath it.
func TestS161SnapshotDoesNotBlockRotationOrChangeView(t *testing.T) {
	s, _ := newTestStore(t, 4)
	for n := int64(1); n <= 3; n++ {
		if _, err := s.Publish(testBatch("temperature", n)); err != nil {
			t.Fatal(err)
		}
	}
	view, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer s.CloseSnapshot(view.Ticket)

	rotated, err := s.Rotate(region.Layout{Slots: 6, SlotBytes: 4096})
	if err != nil {
		t.Fatalf("rotation must not wait for a snapshot: %v", err)
	}
	if rotated.ID != view.Generation+1 {
		t.Fatalf("generation %d -> %d", view.Generation, rotated.ID)
	}

	// The old view still serves its original four-slot frozen image.
	segment, err := s.SnapshotSegment(view.Ticket, 0, 4)
	if err != nil {
		t.Fatalf("segment after rotation: %v", err)
	}
	if segment.Total != 4 || segment.Generation != view.Generation {
		t.Fatalf("view geometry changed after rotation: %+v", segment)
	}
	wantSeq := map[int]uint64{0: 1, 1: 2, 2: 3}
	for _, slot := range segment.Slots {
		if want, ok := wantSeq[slot.Slot]; ok {
			if slot.State != region.SlotPresent || slot.Sequence != want || slot.ChecksumOK == nil || !*slot.ChecksumOK {
				t.Fatalf("frozen slot %d wrong after rotation: %+v", slot.Slot, slot)
			}
		} else if slot.State != region.SlotEmpty {
			t.Fatalf("slot %d should still be empty in the old image: %+v", slot.Slot, slot)
		}
	}

	// The writer advances in the new geometry.
	page, err := s.Publish(testBatch("new-channel", 99))
	if err != nil {
		t.Fatalf("publish after rotation: %v", err)
	}
	if page.Generation != rotated.ID || page.Slot < 0 || page.Slot >= 6 {
		t.Fatalf("new page outside rotated layout: %+v", page)
	}
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation.ID != rotated.ID || status.Generation.Layout.Slots != 6 {
		t.Fatalf("status did not reflect rotation: %+v", status.Generation)
	}
	if len(status.Snapshots) != 1 || status.Snapshots[0].TotalSlots != 4 {
		t.Fatalf("snapshot registry/view geometry wrong: %+v", status.Snapshots)
	}
}
