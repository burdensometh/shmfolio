package producer

import (
	"errors"
	"testing"
	"time"

	"shmfolio/internal/region"
)

func testBatch(channel string, ns int64) region.Batch {
	return region.Batch{Channel: channel, Samples: []region.Sample{{TimeNS: ns, Reading: float64(ns), Sensor: 4}}}
}

func newTestStore(t *testing.T, slots int) (*Store, *time.Time) {
	t.Helper()
	now := time.Unix(30, 0)
	cfg := Defaults(t.TempDir())
	cfg.Layout.Slots = slots
	cfg.Now = func() time.Time { return now }
	cfg.LeaseTTL = time.Second
	cfg.SessionTTL = 2 * time.Second
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s, &now
}

func TestTwoReadersKeepBorrowedBytesAfterReplacement(t *testing.T) {
	s, _ := newTestStore(t, 2)
	first, err := s.Publish(testBatch("t", 1))
	if err != nil {
		t.Fatal(err)
	}
	a, err := s.Open("alpha", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Open("bravo", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loanA, err := s.Borrow(a.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	loanB, err := s.Borrow(b.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	for n := int64(2); n <= 5; n++ {
		page, err := s.Publish(testBatch("t", n))
		if err != nil || page.Slot == first.Slot {
			t.Fatalf("write replaced a held page: %+v %v", page, err)
		}
	}
	if _, err := s.Return(a.Session, loanA.Token); err != nil {
		t.Fatal(err)
	}
	m, err := region.Open(first.Path, first.Layout)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	page, err := m.Read(first.Slot, first.Sequence, true)
	if err != nil || len(page.Samples) != 1 || page.Samples[0].Reading != 1 {
		t.Fatalf("bad held page: %+v %v", page, err)
	}
	if _, err := s.Return(b.Session, loanB.Token); err != nil {
		t.Fatal(err)
	}
	end, err := s.Check()
	if err != nil || end.Pins != 0 {
		t.Fatalf("pins remain after releases: %+v %v", end, err)
	}
}

func TestTimeoutReturnsPageAndRetiresSession(t *testing.T) {
	s, clock := newTestStore(t, 1)
	if _, err := s.Publish(testBatch("t", 1)); err != nil {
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
	if _, err := s.Publish(testBatch("t", 2)); err == nil || AsProblem(err).Code != Pinned {
		t.Fatalf("write must wait for pin: %v", err)
	}
	*clock = clock.Add(time.Second)
	page, err := s.Publish(testBatch("t", 2))
	if err != nil || page.Sequence != 2 {
		t.Fatalf("write after lease expiry: %+v %v", page, err)
	}
	_, err = s.Return(pos.Session, loan.Token)
	var problem *Problem
	if !errors.As(err, &problem) || problem.Code != NoLoan {
		t.Fatalf("late return: %v", err)
	}
	*clock = clock.Add(2 * time.Second)
	status, err := s.Status()
	if err != nil || len(status.Sessions) != 0 || status.Counters.ExpiredLoans != 1 || status.Counters.ExpiredSessions != 1 {
		t.Fatalf("expiration accounting: %+v %v", status, err)
	}
}
