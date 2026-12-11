package producer

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"shmfolio/internal/region"
)

func newStoreAt(t *testing.T, root string, slots int, now *time.Time) *Store {
	t.Helper()
	cfg := Defaults(root)
	cfg.Layout.Slots = slots
	cfg.Now = func() time.Time { return *now }
	cfg.LeaseTTL = time.Second
	cfg.SessionTTL = 2 * time.Second
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func mustPublish(t *testing.T, s *Store, channel string, ns int64) region.Descriptor {
	t.Helper()
	page, err := s.Publish(testBatch(channel, ns))
	if err != nil {
		t.Fatal(err)
	}
	return page
}

// corrupt writes bytes into a retained region file at an absolute offset. The
// writer has already synced, so the change simulates on-disk damage or a torn
// write rather than an in-memory-only artifact.
func corrupt(t *testing.T, dir string, gen uint64, offset int64, data []byte) {
	t.Helper()
	path := generationPath(dir, gen)
	file, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteAt(data, offset); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestRestartAdoptsSyncedRingAndContinuesSequence(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(400, 0)
	s := newStoreAt(t, root, 4, &now)
	var published []region.Descriptor
	for n := int64(1); n <= 3; n++ {
		published = append(published, mustPublish(t, s, "t", n))
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	generation := s.generation.ID
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := newStoreAt(t, root, 4, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation.ID != generation {
		t.Fatalf("restart opened generation %d, want %d", status.Generation.ID, generation)
	}
	if !status.Recovery.Adopted || status.Recovery.Recovered != 3 {
		t.Fatalf("unexpected recovery: %+v", status.Recovery)
	}
	if status.NextSequence != 4 {
		t.Fatalf("next sequence = %d, want 4", status.NextSequence)
	}
	for _, want := range published {
		page, err := restarted.mapping.Read(want.Slot, want.Sequence, true)
		if err != nil {
			t.Fatalf("recovered page %d unreadable: %v", want.Sequence, err)
		}
		if page.Descriptor.Checksum != want.Checksum || len(page.Samples) != 1 {
			t.Fatalf("recovered page %d mismatch: %+v", want.Sequence, page.Descriptor)
		}
	}

	// A new reader continues from the original numbering, and new writes extend
	// the same stream rather than reusing 1..3.
	sub, err := restarted.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := restarted.Borrow(sub.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(loan.Pages) != 3 || loan.Missing != 0 {
		t.Fatalf("reader saw wrong retained window: %+v", loan)
	}
	if _, err := restarted.Return(sub.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	next := mustPublish(t, restarted, "t", 4)
	if next.Sequence != 4 {
		t.Fatalf("new write got sequence %d, want 4", next.Sequence)
	}
}

func TestRestartReportsTornTailAsGapWithoutReusingSequence(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(500, 0)
	s := newStoreAt(t, root, 4, &now)
	for n := int64(1); n <= 2; n++ {
		mustPublish(t, s, "t", n)
	}
	generation := s.generation.ID
	layout := s.generation.Layout
	// Simulate a torn final write: sequence 3 was assigned but the process died
	// after clearing the publication word and writing a partial header into the
	// next slot.
	header := make([]byte, region.HeaderBytes)
	binary.LittleEndian.PutUint64(header[8:16], 0x314f494c4f464853) // page signature
	binary.LittleEndian.PutUint16(header[16:18], region.Version)
	binary.LittleEndian.PutUint16(header[18:20], 1)
	binary.LittleEndian.PutUint32(header[20:24], 1)
	binary.LittleEndian.PutUint64(header[24:32], generation)
	binary.LittleEndian.PutUint64(header[32:40], 3)
	corrupt(t, root, generation, int64(2)*int64(layout.SlotBytes), header)
	// Record that sequence 3 was assigned even though its bytes never landed.
	s.next = 4
	if err := s.persistState(true); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := newStoreAt(t, root, 4, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.NextSequence != 4 {
		t.Fatalf("sequence 3 was reused or lost: next=%d", status.NextSequence)
	}
	found := false
	for _, gap := range status.Gaps {
		if gap.First <= 3 && 3 <= gap.Through {
			found = true
		}
	}
	if !found {
		t.Fatalf("torn position 3 not reported as a gap: %+v", status.Gaps)
	}
	// New writes continue past the gap; the position is never reassigned.
	next := mustPublish(t, restarted, "t", 4)
	if next.Sequence != 4 {
		t.Fatalf("new write got %d, want 4", next.Sequence)
	}
}

func TestRestartReportsCorruptRetainedPageAsGap(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(600, 0)
	s := newStoreAt(t, root, 4, &now)
	var pages []region.Descriptor
	for n := int64(1); n <= 3; n++ {
		pages = append(pages, mustPublish(t, s, "t", n))
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	generation := s.generation.ID
	// Corrupt the payload of the middle page while leaving its publication
	// word and header intact, so only the checksum can detect the damage.
	corrupt(t, root, generation, pages[1].Offset+int64(region.HeaderBytes), []byte{0xff})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := newStoreAt(t, root, 4, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Recovery.Recovered != 2 || status.Recovery.Damaged != 1 {
		t.Fatalf("unexpected recovery tally: %+v", status.Recovery)
	}
	if status.NextSequence != 4 {
		t.Fatalf("next sequence = %d, want 4", status.NextSequence)
	}
	gapFound := false
	for _, gap := range status.Gaps {
		if gap.First == 2 && gap.Through == 2 && gap.Reason == "damaged" {
			gapFound = true
		}
	}
	if !gapFound {
		t.Fatalf("damaged sequence 2 not exposed as a gap: %+v", status.Gaps)
	}
	// A reader must be told about the hole rather than silently skipping it.
	sub, err := restarted.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.CloseSession(sub.Session)
	loan, err := restarted.Borrow(sub.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Return(sub.Session, loan.Token)
	if len(loan.Gaps) != 1 || loan.Gaps[0].First != 2 {
		t.Fatalf("borrow did not surface the recovered gap: %+v", loan.Gaps)
	}
	if len(loan.Pages) != 2 || loan.Pages[0].Sequence != 1 || loan.Pages[1].Sequence != 3 {
		t.Fatalf("recovered pages wrong: %+v", loan.Pages)
	}
}

func TestRetentionReportsRecoveryState(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(700, 0)
	s := newStoreAt(t, root, 4, &now)
	mustPublish(t, s, "t", 1)
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := newStoreAt(t, root, 4, &now)
	defer restarted.Close()
	retention, err := restarted.Retention()
	if err != nil {
		t.Fatal(err)
	}
	if !retention.Adopted || retention.Next != 2 || retention.SyncedThrough != 1 {
		t.Fatalf("unexpected retention: %+v", retention)
	}
}

func TestRestartAfterRotateKeepsSequenceStream(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(800, 0)
	s := newStoreAt(t, root, 4, &now)
	for n := int64(1); n <= 3; n++ {
		mustPublish(t, s, "t", n)
	}
	generation, err := s.Rotate(region.Layout{Slots: 8, SlotBytes: os.Getpagesize()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := newStoreAt(t, root, 8, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation.ID != generation.ID {
		t.Fatalf("restart opened %d, want %d", status.Generation.ID, generation.ID)
	}
	if status.NextSequence != 4 {
		t.Fatalf("rotation lost the sequence frontier: next=%d", status.NextSequence)
	}
	next := mustPublish(t, restarted, "t", 4)
	if next.Sequence != 4 {
		t.Fatalf("write after rotated restart got %d", next.Sequence)
	}
}

func TestDamagedSidecarFallsBackToRing(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(900, 0)
	s := newStoreAt(t, root, 4, &now)
	for n := int64(1); n <= 2; n++ {
		mustPublish(t, s, "t", n)
	}
	generation := s.generation.ID
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, stateName), []byte("{not json"), 0600); err != nil {
		t.Fatal(err)
	}
	restarted := newStoreAt(t, root, 4, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation.ID != generation || status.NextSequence != 3 {
		t.Fatalf("fallback did not recover the ring: generation=%d next=%d", status.Generation.ID, status.NextSequence)
	}
}

func TestFreshRootStartsAtSequenceOne(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(1000, 0)
	s := newStoreAt(t, root, 4, &now)
	defer s.Close()
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Recovery.Adopted || status.NextSequence != 1 || status.Generation.ID != 1 {
		t.Fatalf("fresh root should start clean: %+v", status)
	}
}

func TestRestartRecoversLargerLayoutFromSidecar(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(1100, 0)
	s := newStoreAt(t, root, 6, &now)
	for n := int64(1); n <= 2; n++ {
		mustPublish(t, s, "t", n)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Restart without repeating -slots: the sidecar must win over the default.
	cfg := Defaults(root)
	cfg.Now = func() time.Time { return now }
	restarted, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Generation.Layout.Slots != 6 || status.NextSequence != 3 {
		t.Fatalf("layout not restored from sidecar: %+v", status.Generation.Layout)
	}
	if status.Recovery.Recovered != 2 {
		t.Fatalf("pages not recovered: %+v", status.Recovery)
	}
}

func TestPrunedPositionsAreNotReportedAsDamage(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(1200, 0)
	s := newStoreAt(t, root, 4, &now)
	for n := int64(1); n <= 4; n++ {
		mustPublish(t, s, "t", n)
	}
	if _, err := s.Prune(3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := newStoreAt(t, root, 4, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	for _, gap := range status.Gaps {
		if gap.Through <= 2 {
			t.Fatalf("pruned positions were reported as damage: %+v", status.Gaps)
		}
	}
	retention, err := restarted.Retention()
	if err != nil {
		t.Fatal(err)
	}
	if retention.Oldest != 3 {
		t.Fatalf("pruned window not preserved: %+v", retention)
	}
}

func TestLostSidecarAfterRotationDoesNotRegressSequence(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(1300, 0)
	s := newStoreAt(t, root, 4, &now)
	for n := int64(1); n <= 3; n++ {
		mustPublish(t, s, "t", n)
	}
	// Simulate a rotation whose cleanup failed: a newer, empty generation
	// exists beside the old one that still carries sequences 1..3.
	if _, err := region.Create(root, 2, region.Layout{Slots: 8, SlotBytes: os.Getpagesize()}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, stateName)); err != nil {
		t.Fatal(err)
	}
	restarted := newStoreAt(t, root, 8, &now)
	defer restarted.Close()
	status, err := restarted.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.NextSequence < 4 {
		t.Fatalf("lost sidecar regressed the frontier: next=%d", status.NextSequence)
	}
	next := mustPublish(t, restarted, "t", 9)
	if next.Sequence < 4 {
		t.Fatalf("write reused a delivered sequence: %d", next.Sequence)
	}
}

func TestInteriorGapSpanMergesAdjacentDamage(t *testing.T) {
	// missingSpans must split a run around classified positions and coalesce
	// the remainder into spans.
	gaps := missingSpans(5, 12, []uint64{7, 8, 11})
	want := []Gap{
		{First: 5, Through: 6, Count: 2, Reason: "missing"},
		{First: 9, Through: 10, Count: 2, Reason: "missing"},
		{First: 12, Through: 12, Count: 1, Reason: "missing"},
	}
	if len(gaps) != len(want) {
		t.Fatalf("got %+v", gaps)
	}
	for i := range want {
		if gaps[i] != want[i] {
			t.Fatalf("span %d = %+v, want %+v", i, gaps[i], want[i])
		}
	}
	if got := missingSpans(5, 5, nil); len(got) != 1 || got[0] != (Gap{First: 5, Through: 5, Count: 1, Reason: "missing"}) {
		t.Fatalf("single span: %+v", got)
	}
	if got := missingSpans(5, 5, []uint64{5}); len(got) != 0 {
		t.Fatalf("fully covered run should be empty: %+v", got)
	}
}
