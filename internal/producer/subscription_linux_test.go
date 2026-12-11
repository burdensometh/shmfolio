package producer

import (
	"errors"
	"testing"
	"time"
)

// publishN publishes n single-sample pages on channel c and returns them.
func publishN(t *testing.T, s *Store, c string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := s.Publish(testBatch(c, int64(i+1))); err != nil {
			t.Fatalf("publish %d: %v", i+1, err)
		}
	}
}

func TestNewSessionResumesAfterAcknowledgedFrontier(t *testing.T) {
	s, clock := newTestStore(t, 4)
	publishN(t, s, "t", 4)

	first, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := s.Borrow(first.Session, 3)
	if err != nil || len(loan.Pages) != 3 {
		t.Fatalf("borrow: %+v %v", loan, err)
	}
	// Read but confirm only the first two pages; page 3 stays unacknowledged.
	if _, err := s.Return(first.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(first.Session, 2); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(first.Session); err != nil {
		t.Fatal(err)
	}

	// A brand-new session for the same subscription must not restart at 1.
	second, err := s.Open("meter", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if second.Next != 3 || second.Acked != 2 {
		t.Fatalf("resume position = next %d acked %d, want next 3 acked 2", second.Next, second.Acked)
	}
	again, err := s.Borrow(second.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]uint64, 0, len(again.Pages))
	for _, page := range again.Pages {
		got = append(got, page.Sequence)
	}
	// Confirmed 1..2 are not redelivered; unconfirmed 3,4 are resent in order.
	if len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("redelivered sequences %v, want [3 4]", got)
	}
	if again.Missing != 0 {
		t.Fatalf("unexpected missing count %d", again.Missing)
	}
	_ = clock
}

func TestAcknowledgedPagesAreNotRedeliveredAfterFullAck(t *testing.T) {
	s, _ := newTestStore(t, 4)
	publishN(t, s, "t", 3)

	first, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := s.Borrow(first.Session, 3)
	if err != nil {
		t.Fatal(err)
	}
	last := loan.Pages[len(loan.Pages)-1].Sequence
	if _, err := s.Return(first.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(first.Session, last); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(first.Session); err != nil {
		t.Fatal(err)
	}

	second, err := s.Open("meter", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := s.Borrow(second.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(empty.Pages) != 0 {
		t.Fatalf("confirmed pages redelivered: %+v", empty.Pages)
	}
}

func TestExpiredSessionKeepsSubscriptionAndRedeliversUnconfirmed(t *testing.T) {
	s, clock := newTestStore(t, 4)
	publishN(t, s, "t", 3)

	first, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(first.Session, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(first.Session, 1); err != nil {
		t.Fatal(err)
	}
	// Let the session (and its loans) expire.
	*clock = clock.Add(3 * time.Second)
	if _, err := s.Status(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Gaps("meter"); err != nil {
		t.Fatalf("durable subscription must survive session expiry: %v", err)
	}

	second, err := s.Open("meter", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if second.Next != 2 || second.Acked != 1 {
		t.Fatalf("resume after expiry = next %d acked %d, want next 2 acked 1", second.Next, second.Acked)
	}
	loan, err := s.Borrow(second.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]uint64, 0, len(loan.Pages))
	for _, page := range loan.Pages {
		got = append(got, page.Sequence)
	}
	if len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Fatalf("redelivery after expiry %v, want [2 3]", got)
	}
}

func TestOverwrittenRangeIsReportedAsGap(t *testing.T) {
	// Two ring slots: publishing past the window overwrites early pages.
	s, _ := newTestStore(t, 2)
	publishN(t, s, "t", 2)
	first, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	// The reader receives page 1 and confirms it while it is still in the ring.
	loan, err := s.Borrow(first.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(first.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(first.Session, 1); err != nil {
		t.Fatal(err)
	}
	// Three more publications wrap the two-slot ring: pages 2..3 are gone,
	// 4..5 remain.
	publishN(t, s, "t", 3)
	if err := s.CloseSession(first.Session); err != nil {
		t.Fatal(err)
	}

	report, err := s.Gaps("meter")
	if err != nil {
		t.Fatal(err)
	}
	if report.Acked != 1 || report.Head != 5 {
		t.Fatalf("gap report frontier acked=%d head=%d", report.Acked, report.Head)
	}
	if len(report.Ranges) != 1 || report.Ranges[0] != (SequenceRange{From: 2, Through: 3}) {
		t.Fatalf("gaps = %+v, want single range 2..3", report.Ranges)
	}

	// Resuming still delivers the unconfirmed pages that remain in the ring.
	second, err := s.Open("meter", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.Borrow(second.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]uint64, 0, len(again.Pages))
	for _, page := range again.Pages {
		got = append(got, page.Sequence)
	}
	if len(got) != 2 || got[0] != 4 || got[1] != 5 {
		t.Fatalf("surviving redelivery %v, want [4 5]", got)
	}
	if again.Missing != 2 {
		t.Fatalf("missing on resume = %d, want 2 overwritten pages", again.Missing)
	}
}

func TestGapRangesAccountForPrunedAndPinnedHoles(t *testing.T) {
	s, _ := newTestStore(t, 8)
	publishN(t, s, "t", 6)
	first, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	// Borrow the first four pages (advancing the session cursor to 5) and
	// return them so a prune can actually remove the unpinned early pages.
	pin, err := s.Borrow(first.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(first.Session, pin.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(4); err != nil {
		t.Fatal(err)
	}
	// Reader confirmed nothing; retained window is now 4..6, so 1..3 are gone.
	report, err := s.Gaps("meter")
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Ranges) != 1 || report.Ranges[0] != (SequenceRange{From: 1, Through: 3}) {
		t.Fatalf("post-prune gaps = %+v, want 1..3", report.Ranges)
	}

	// A second, untouched subscription sees the same physical holes but with
	// its own acknowledged frontier and start position.
	other, err := s.Open("gauge", "", 3)
	if err != nil {
		t.Fatal(err)
	}
	otherReport, err := s.Gaps("gauge")
	if err != nil {
		t.Fatal(err)
	}
	if otherReport.Acked != 0 || len(otherReport.Ranges) != 1 ||
		otherReport.Ranges[0] != (SequenceRange{From: 3, Through: 3}) {
		t.Fatalf("independent gap window = %+v, want only 3..3", otherReport.Ranges)
	}
	if err := s.CloseSession(other.Session); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionsTrackIndependentProgress(t *testing.T) {
	s, _ := newTestStore(t, 8)
	publishN(t, s, "t", 5)

	a, err := s.Open("alpha", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Open("bravo", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loanA, err := s.Borrow(a.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	loanB, err := s.Borrow(b.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(a.Session, loanA.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(b.Session, loanB.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(a.Session, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(b.Session, 4); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(a.Session); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(b.Session); err != nil {
		t.Fatal(err)
	}

	resumedA, err := s.Open("alpha", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	resumedB, err := s.Open("bravo", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if resumedA.Next != 3 || resumedB.Next != 5 {
		t.Fatalf("independent resume alpha next %d (want 3), bravo next %d (want 5)",
			resumedA.Next, resumedB.Next)
	}

	nextA, err := s.Borrow(resumedA.Session, 8)
	if err != nil {
		t.Fatal(err)
	}
	nextB, err := s.Borrow(resumedB.Session, 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(nextA.Pages) != 3 || nextA.Pages[0].Sequence != 3 {
		t.Fatalf("alpha redelivery %+v, want 3..5", nextA.Pages)
	}
	if len(nextB.Pages) != 1 || nextB.Pages[0].Sequence != 5 {
		t.Fatalf("bravo redelivery %+v, want only 5", nextB.Pages)
	}
}

func TestOpenRejectsSecondConcurrentSessionForSameSubscriber(t *testing.T) {
	s, _ := newTestStore(t, 4)
	active, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Open("meter", "", 1); err == nil || AsProblem(err).Code != ActiveSession {
		t.Fatalf("concurrent open error = %v, want %s", err, ActiveSession)
	}
	// Resuming the live ticket still works.
	resumed, err := s.Open("meter", active.Session, 1)
	if err != nil {
		t.Fatalf("resume live ticket: %v", err)
	}
	if resumed.Session != active.Session {
		t.Fatalf("resume changed the ticket")
	}
}

func TestAckBeyondDeliveredRejectedAndGapsClearAfterCatchUp(t *testing.T) {
	s, _ := newTestStore(t, 2)
	publishN(t, s, "t", 3)
	pos, err := s.Open("meter", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := s.Borrow(pos.Session, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(pos.Session, loan.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(pos.Session, 3); err == nil || AsProblem(err).Code != Invalid {
		var code Code
		if err != nil {
			code = AsProblem(err).Code
		}
		t.Fatalf("ack beyond delivered code = %s, want invalid", code)
	}
	// Page 1 was delivered but never confirmed; after two more publications
	// the two-slot ring retains only 4..5, so the unconfirmed window 1..5 has
	// one contiguous hole 1..3.
	publishN(t, s, "t", 2)
	report, err := s.Gaps("meter")
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Ranges) != 1 || report.Ranges[0] != (SequenceRange{From: 1, Through: 3}) {
		t.Fatalf("gaps before catch-up = %+v, want 1..3", report.Ranges)
	}
	// Advance through the surviving window and confirm the last page: the
	// acknowledged frontier passes every retained page, so no gap remains.
	catchUp, err := s.Borrow(pos.Session, 8)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(pos.Session, catchUp.Token); err != nil {
		t.Fatal(err)
	}
	last := catchUp.Pages[len(catchUp.Pages)-1].Sequence
	if _, err := s.Ack(pos.Session, last); err != nil {
		t.Fatal(err)
	}
	report, err = s.Gaps("meter")
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Ranges) != 0 {
		t.Fatalf("gaps after catch-up = %+v, want none", report.Ranges)
	}
}

func TestGapsRejectsUnknownSubscriber(t *testing.T) {
	s, _ := newTestStore(t, 2)
	var problem *Problem
	_, err := s.Gaps("ghost")
	if !errors.As(err, &problem) || problem.Code != NoSession {
		t.Fatalf("unknown subscriber error = %v, want %s", err, NoSession)
	}
}
