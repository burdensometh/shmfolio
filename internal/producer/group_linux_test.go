package producer

import (
	"errors"
	"sync"
	"testing"

	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

func groupBatches(channel string, count int, firstNS int64) []region.Batch {
	out := make([]region.Batch, count)
	for i := range out {
		out[i] = testBatch(channel, firstNS+int64(i))
	}
	return out
}

// A group larger than the ring cannot fit while a retained page is pinned.
// The rejected group must leave no trace: no pages, no sequence advance, no
// counter movement, and the original pages stay physically readable.
func TestPublishManyRejectedByPinIsInvisible(t *testing.T) {
	s, _ := newTestStore(t, 2)
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Publish(testBatch("t", 2))
	if err != nil {
		t.Fatal(err)
	}
	pos, err := s.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := s.Borrow(pos.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	status, _ := s.Status()
	before := status.Counters

	out, err := s.PublishMany(groupBatches("t", 3, 10))
	if err == nil || AsProblem(err).Code != Pinned {
		t.Fatalf("group must be rejected as pinned, got %+v %v", out, err)
	}
	if len(out.Pages) != 0 || out.Failure != nil {
		t.Fatalf("rejected group leaked descriptors: %+v", out)
	}
	status, _ = s.Status()
	if status.NextSequence != 3 {
		t.Fatalf("sequence frontier moved after rejection: %d", status.NextSequence)
	}
	if status.Counters.Writes != before.Writes || status.Counters.Replaced != before.Replaced ||
		status.Counters.Samples != before.Samples || status.Counters.PayloadBytes != before.PayloadBytes {
		t.Fatalf("publication counters changed on rejected group: before %+v after %+v", before, status.Counters)
	}
	if status.Counters.Blocked != before.Blocked+1 {
		t.Fatalf("rejection must record one blocked count: before %d after %d",
			before.Blocked, status.Counters.Blocked)
	}
	inventory, err := s.Manifest()
	if err != nil || len(inventory) != 2 ||
		inventory[0].Sequence != 1 || inventory[1].Sequence != 2 {
		t.Fatalf("inventory changed after rejection: %+v %v", inventory, err)
	}
	mapping, err := region.Open(first.Path, first.Layout)
	if err != nil {
		t.Fatal(err)
	}
	defer mapping.Close()
	for _, desc := range []region.Descriptor{first, second} {
		page, readErr := mapping.Read(desc.Slot, desc.Sequence, true)
		if readErr != nil || len(page.Samples) != 1 || page.Samples[0].Reading != float64(desc.Sequence) {
			t.Fatalf("retained page %d damaged: %+v %v", desc.Sequence, page, readErr)
		}
	}

	// After the loan is returned the slots free up and the identical group is
	// accepted with a contiguous sequence range.
	if _, err := s.Return(pos.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	out, err = s.PublishMany(groupBatches("t", 3, 10))
	if err != nil {
		t.Fatalf("resubmitted group failed: %v", err)
	}
	if len(out.Pages) != 3 {
		t.Fatalf("resubmitted group returned %d pages", len(out.Pages))
	}
	for i, page := range out.Pages {
		if want := uint64(3 + i); page.Sequence != want {
			t.Fatalf("page %d got sequence %d, want %d", i, page.Sequence, want)
		}
	}
	status, _ = s.Status()
	if status.NextSequence != 6 {
		t.Fatalf("frontier after commit is %d, want 6", status.NextSequence)
	}
}

// An invalid batch anywhere in the group rejects the whole group before any
// slot is touched, even when the ring has plenty of room.
func TestPublishManyInvalidBatchChangesNothing(t *testing.T) {
	s, _ := newTestStore(t, 4)
	if _, err := s.Publish(testBatch("t", 1)); err != nil {
		t.Fatal(err)
	}
	bad := region.Batch{Channel: "t", Samples: nil}
	good := testBatch("t", 2)
	cases := [][]region.Batch{
		{bad, good, good},
		{good, bad, good},
		{good, good, bad},
	}
	for i, batches := range cases {
		out, err := s.PublishMany(batches)
		if err == nil || AsProblem(err).Code != Invalid {
			t.Fatalf("case %d: want invalid error, got %+v %v", i, out, err)
		}
		status, _ := s.Status()
		if status.NextSequence != 2 {
			t.Fatalf("case %d: frontier moved to %d", i, status.NextSequence)
		}
		inventory, _ := s.Manifest()
		if len(inventory) != 1 || inventory[0].Sequence != 1 {
			t.Fatalf("case %d: inventory changed: %+v", i, inventory)
		}
	}
}

// A successful group appears as one contiguous, in-order range and every page
// is independently decodable through the read-only mapping.
func TestPublishManyCommitsContiguousRange(t *testing.T) {
	s, _ := newTestStore(t, 4)
	out, err := s.PublishMany(groupBatches("t", 4, 100))
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Pages) != 4 {
		t.Fatalf("committed %d pages", len(out.Pages))
	}
	slots := map[int]bool{}
	for i, page := range out.Pages {
		if page.Sequence != uint64(i+1) {
			t.Fatalf("page %d has sequence %d", i, page.Sequence)
		}
		if slots[page.Slot] {
			t.Fatalf("slot %d used twice in one group", page.Slot)
		}
		slots[page.Slot] = true
	}
	inventory, err := s.Manifest()
	if err != nil || len(inventory) != 4 {
		t.Fatalf("inventory after commit: %+v %v", inventory, err)
	}
	mapping, err := region.Open(out.Pages[0].Path, out.Pages[0].Layout)
	if err != nil {
		t.Fatal(err)
	}
	defer mapping.Close()
	for i, desc := range out.Pages {
		page, readErr := mapping.Read(desc.Slot, desc.Sequence, true)
		if readErr != nil || page.Samples[0].Reading != float64(100+i) {
			t.Fatalf("committed page %d unreadable: %+v %v", desc.Sequence, page, readErr)
		}
	}
}

// A physical write failure midway through the group must roll the overwritten
// slots back to their exact original bytes; directory, frontier and the
// retained pages all remain as they were, and the group can be retried.
func TestPublishManyRollsBackPhysicalOverwrites(t *testing.T) {
	s, _ := newTestStore(t, 3)
	original := make([]region.Descriptor, 0, 3)
	for ns := int64(1); ns <= 3; ns++ {
		page, err := s.Publish(testBatch("t", ns))
		if err != nil {
			t.Fatal(err)
		}
		original = append(original, page)
	}
	readOnly, err := region.Open(original[0].Path, original[0].Layout)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	before := make([][]byte, len(original))
	for i, desc := range original {
		before[i], err = readOnly.SlotBytes(desc.Slot)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Fault after two of three pages have physically landed. The third slot
	// must be chosen too, exercising restoration of all overwritten slots.
	s.faultAfter = func(written int) error {
		if written == 2 {
			return errors.New("injected write fault")
		}
		return nil
	}
	t.Cleanup(func() { s.faultAfter = nil })

	out, err := s.PublishMany(groupBatches("t", 3, 50))
	if err == nil || err.Error() != "injected write fault" {
		t.Fatalf("want injected fault, got %+v %v", out, err)
	}
	if len(out.Pages) != 0 {
		t.Fatalf("aborted group exposed pages: %+v", out.Pages)
	}
	status, _ := s.Status()
	if status.NextSequence != 4 {
		t.Fatalf("frontier moved after abort: %d", status.NextSequence)
	}
	inventory, _ := s.Manifest()
	if len(inventory) != 3 {
		t.Fatalf("inventory changed after abort: %+v", inventory)
	}
	for i, seq := range []uint64{1, 2, 3} {
		if inventory[i].Sequence != seq {
			t.Fatalf("inventory order changed at %d: %d", i, inventory[i].Sequence)
		}
	}
	for i, desc := range original {
		after, snapErr := readOnly.SlotBytes(desc.Slot)
		if snapErr != nil {
			t.Fatal(snapErr)
		}
		if string(after) != string(before[i]) {
			t.Fatalf("slot %d bytes were not restored", desc.Slot)
		}
		page, readErr := readOnly.Read(desc.Slot, desc.Sequence, true)
		if readErr != nil || page.Samples[0].Reading != float64(desc.Sequence) {
			t.Fatalf("retained page %d unreadable after abort: %+v %v", desc.Sequence, page, readErr)
		}
	}
	check, err := s.Check()
	if err != nil || check.Checked != 3 {
		t.Fatalf("consistency check after abort: %+v %v", check, err)
	}

	// Retry without the fault: the same group now commits in full.
	s.faultAfter = nil
	out, err = s.PublishMany(groupBatches("t", 3, 50))
	if err != nil || len(out.Pages) != 3 {
		t.Fatalf("retried group failed: %+v %v", out, err)
	}
	for i, page := range out.Pages {
		if want := uint64(4 + i); page.Sequence != want {
			t.Fatalf("retried page %d got sequence %d, want %d", i, page.Sequence, want)
		}
	}
}

// Empty slots and evictable retained slots are both usable, while pinned
// retained slots are never selected for a group.
func TestReservePrefersEmptyAndSkipsPinned(t *testing.T) {
	d := pagepool.New(4)
	plan, err := d.Reserve(4)
	if err != nil || len(plan) != 4 {
		t.Fatalf("empty ring reservation: %v %v", plan, err)
	}
	s, _ := newTestStore(t, 4)
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Publish(testBatch("t", 2))
	if err != nil {
		t.Fatal(err)
	}
	pos, err := s.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(pos.Session, 2); err != nil {
		t.Fatal(err)
	}
	// Both retained slots are pinned; two empty slots remain.
	plan, err = s.directory.Reserve(2)
	if err != nil {
		t.Fatalf("two empty slots should host the group: %v", err)
	}
	for _, slot := range plan {
		if slot == first.Slot || slot == second.Slot {
			t.Fatalf("reservation selected a pinned slot")
		}
	}
	// A group larger than the free area may still fit by recycling its own
	// in-group slots, but it must never touch a pinned slot.
	plan, err = s.directory.Reserve(6)
	if err != nil {
		t.Fatalf("in-group recycling should fit a larger group: %v", err)
	}
	for _, slot := range plan {
		if slot == first.Slot || slot == second.Slot {
			t.Fatalf("reservation selected a pinned slot")
		}
	}
	// Reservation is side-effect free.
	if summary := s.directory.Summary(); summary.Retained != 2 || summary.Pins != 2 {
		t.Fatalf("reservation mutated directory state: %+v", summary)
	}
}

// When every physical slot is pinned, no group of any size can be planned.
func TestReserveFailsWhenRingFullyPinned(t *testing.T) {
	s, _ := newTestStore(t, 2)
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Publish(testBatch("t", 2))
	if err != nil {
		t.Fatal(err)
	}
	pos, err := s.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(pos.Session, 2); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 2, 5} {
		plan, err := s.directory.Reserve(n)
		if !errors.Is(err, pagepool.ErrPinned) {
			t.Fatalf("Reserve(%d) on fully pinned ring: %v %v", n, plan, err)
		}
	}
	_ = first
	_ = second
}

// Concurrent groups must commit as indivisible, contiguous ranges while
// readers borrow and return pages. Every successful group appears in full and
// the sequence frontier never exposes a partial range.
func TestPublishManyConcurrentGroupsAndReaders(t *testing.T) {
	s, _ := newTestStore(t, 8)
	const writers = 6
	const groupsPerWriter = 20
	const groupSize = 4
	var wg sync.WaitGroup
	errs := make(chan error, writers+1)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for g := 0; g < groupsPerWriter; g++ {
				batches := groupBatches("t", groupSize, int64(id*1000+g))
				out, err := s.PublishMany(batches)
				if err != nil {
					errs <- err
					return
				}
				if len(out.Pages) != groupSize {
					errs <- errors.New("group committed with wrong page count")
					return
				}
				for i, page := range out.Pages {
					if page.Sequence != out.Pages[0].Sequence+uint64(i) {
						errs <- errors.New("committed group is not contiguous")
						return
					}
				}
			}
		}(w)
	}
	// A reader continuously borrows whatever is available and returns it.
	readerDone := make(chan struct{})
	go func() {
		pos, err := s.Open("r", "", 1)
		if err != nil {
			errs <- err
			close(readerDone)
			return
		}
		for i := 0; i < writers*groupsPerWriter; i++ {
			loan, err := s.Borrow(pos.Session, 2)
			if err != nil {
				errs <- err
				break
			}
			if loan.Token != "" {
				if _, err := s.Return(pos.Session, loan.Token); err != nil {
					errs <- err
					break
				}
			}
		}
		close(readerDone)
	}()
	wg.Wait()
	<-readerDone
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	want := uint64(1 + writers*groupsPerWriter*groupSize)
	if status.NextSequence != want {
		t.Fatalf("frontier %d, want %d", status.NextSequence, want)
	}
	inventory, err := s.Manifest()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(inventory); i++ {
		if inventory[i].Sequence != inventory[i-1].Sequence+1 {
			t.Fatalf("inventory gap at %d: %d -> %d", i, inventory[i-1].Sequence, inventory[i].Sequence)
		}
	}
	check, err := s.Check()
	if err != nil || check.Pins != 0 {
		t.Fatalf("final consistency check: %+v %v", check, err)
	}
}

// Rollback must restore exact slot bytes no matter which page in the group
// triggers the abort.
func TestPublishManyRollbackAtEveryPosition(t *testing.T) {
	for faultAt := 1; faultAt <= 3; faultAt++ {
		t.Run("fault", func(t *testing.T) {
			s, _ := newTestStore(t, 3)
			original := make([]region.Descriptor, 0, 3)
			for ns := int64(1); ns <= 3; ns++ {
				page, err := s.Publish(testBatch("t", ns))
				if err != nil {
					t.Fatal(err)
				}
				original = append(original, page)
			}
			readOnly, err := region.Open(original[0].Path, original[0].Layout)
			if err != nil {
				t.Fatal(err)
			}
			defer readOnly.Close()
			before := make([][]byte, 3)
			for i, desc := range original {
				before[i], _ = readOnly.SlotBytes(desc.Slot)
			}
			s.faultAfter = func(written int) error {
				if written == faultAt {
					return errors.New("injected write fault")
				}
				return nil
			}
			if _, err := s.PublishMany(groupBatches("t", 3, 70)); err == nil {
				t.Fatalf("faultAt %d: expected abort", faultAt)
			}
			for i, desc := range original {
				after, _ := readOnly.SlotBytes(desc.Slot)
				if string(after) != string(before[i]) {
					t.Fatalf("faultAt %d: slot %d not restored", faultAt, desc.Slot)
				}
			}
			if check, err := s.Check(); err != nil || check.Checked != 3 {
				t.Fatalf("faultAt %d: check %+v %v", faultAt, check, err)
			}
		})
	}
}
