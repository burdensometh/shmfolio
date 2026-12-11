package producer

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func s08GroupSequences(loans ...Loan) []uint64 {
	var out []uint64
	for _, loan := range loans {
		for _, page := range loan.Pages {
			out = append(out, page.Sequence)
		}
	}
	return out
}

func s08PublishN(t *testing.T, s *Store, n int) []uint64 {
	t.Helper()
	seqs := make([]uint64, 0, n)
	for i := 1; i <= n; i++ {
		page, err := s.Publish(testBatch("temperature", int64(i)*1_000_000_000))
		if err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		seqs = append(seqs, page.Sequence)
	}
	return seqs
}

func TestS08GroupSplitsInFlightPagesBetweenMembers(t *testing.T) {
	s, _ := newTestStore(t, 16)
	s08PublishN(t, s, 6)

	a, viewA, err := s.JoinGroup("samplers", "member-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	b, viewB, err := s.JoinGroup("samplers", "member-b", 1)
	if err != nil {
		t.Fatal(err)
	}
	if a.Group != "samplers" || b.Group != "samplers" {
		t.Fatalf("positions lack group linkage: %+v %+v", a, b)
	}
	if viewA.Name != "samplers" || len(viewA.Members) != 1 {
		t.Fatalf("first join view: %+v", viewA)
	}
	if len(viewB.Members) != 2 {
		t.Fatalf("second join should list both members: %+v", viewB)
	}

	loanA, err := s.Borrow(a.Session, 3)
	if err != nil {
		t.Fatal(err)
	}
	loanB, err := s.Borrow(b.Session, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(loanA); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("member A pages = %v", got)
	}
	if got := s08GroupSequences(loanB); !slices.Equal(got, []uint64{4, 5, 6}) {
		t.Fatalf("member B pages = %v", got)
	}
	all := append(s08GroupSequences(loanA), s08GroupSequences(loanB)...)
	if len(all) != 6 || len(slices.Compact(slices.Sorted(slices.Values(all)))) != 6 {
		t.Fatalf("groups handed out overlapping pages: %v", all)
	}
	view, err := s.GroupView("samplers")
	if err != nil {
		t.Fatal(err)
	}
	if view.Claims != 2 || view.InFlightPages != 6 || len(view.Members) != 2 {
		t.Fatalf("group view during flight: %+v", view)
	}

	if _, err := s.Return(a.Session, loanA.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(b.Session, loanB.Token); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(a.Session); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSession(b.Session); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Check(); err != nil {
		t.Fatalf("pin accounting after group drain: %v", err)
	}
}

func TestS08GroupExitTransfersUnackedPagesToSurvivor(t *testing.T) {
	s, _ := newTestStore(t, 16)
	s08PublishN(t, s, 4)

	a, _, err := s.JoinGroup("samplers", "member-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := s.JoinGroup("samplers", "member-b", 1)
	if err != nil {
		t.Fatal(err)
	}
	loanA, err := s.Borrow(a.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	loanB, err := s.Borrow(b.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(loanA); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("A got %v", got)
	}
	if got := s08GroupSequences(loanB); !slices.Equal(got, []uint64{3, 4}) {
		t.Fatalf("B got %v", got)
	}

	// B finishes its batch and acknowledges it.
	if _, err := s.Ack(b.Session, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(b.Session, loanB.Token); err != nil {
		t.Fatal(err)
	}

	// A exits without acknowledging its two pages.
	if err := s.CloseSession(a.Session); err != nil {
		t.Fatal(err)
	}

	// The survivor takes over A's unacked pages; B's acked pages stay gone.
	takeover, err := s.Borrow(b.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(takeover); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("survivor takeover pages = %v, want [1 2]", got)
	}
	if _, err := s.Ack(b.Session, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(b.Session, takeover.Token); err != nil {
		t.Fatal(err)
	}

	view, err := s.GroupView("samplers")
	if err != nil {
		t.Fatal(err)
	}
	if view.AckedPages != 4 || view.AckedHigh != 4 || view.InFlightPages != 0 {
		t.Fatalf("final group view: %+v", view)
	}
	if view.RedeliveredPages != 2 {
		t.Fatalf("redelivered = %d, want 2", view.RedeliveredPages)
	}
	status, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.Counters.GroupRedelivered != 2 || status.Counters.GroupAckedPages != 4 {
		t.Fatalf("group counters: %+v", status.Counters)
	}
	if _, err := s.Check(); err != nil {
		t.Fatalf("check after failover: %v", err)
	}
}

func TestS08GroupAckedPagesOfDepartedMemberAreNotRedispatched(t *testing.T) {
	s, _ := newTestStore(t, 16)
	s08PublishN(t, s, 2)

	a, _, err := s.JoinGroup("samplers", "member-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	loanA, err := s.Borrow(a.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(loanA); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("A got %v", got)
	}
	if _, err := s.Ack(a.Session, 2); err != nil {
		t.Fatal(err)
	}
	// Process exits after ack but before returning the loan: the commit must
	// survive the session cleanup.
	if err := s.CloseSession(a.Session); err != nil {
		t.Fatal(err)
	}
	b, _, err := s.JoinGroup("samplers", "member-b", 1)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := s.Borrow(b.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(empty.Pages) != 0 {
		t.Fatalf("acked pages were redispatched: %v", s08GroupSequences(empty))
	}
	view, err := s.GroupView("samplers")
	if err != nil {
		t.Fatal(err)
	}
	if view.AckedPages != 2 || view.RedeliveredPages != 0 || view.InFlightPages != 0 {
		t.Fatalf("view after acked exit: %+v", view)
	}
	if _, err := s.Check(); err != nil {
		t.Fatal(err)
	}
}

func TestS08GroupLeaseExpiryRequeuesUnackedPagesAfterCrash(t *testing.T) {
	s, clock := newTestStore(t, 16)
	s08PublishN(t, s, 2)

	a, _, err := s.JoinGroup("samplers", "crasher", 1)
	if err != nil {
		t.Fatal(err)
	}
	loanA, err := s.Borrow(a.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(loanA); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("crasher pages = %v", got)
	}

	// The member dies without close/ack. Advance past the 1s claim lease but
	// before the 2s session idle deadline, then let the sweeper reap.
	*clock = clock.Add(1500 * time.Millisecond)
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}

	b, _, err := s.JoinGroup("samplers", "survivor", 1)
	if err != nil {
		t.Fatal(err)
	}
	takeover, err := s.Borrow(b.Session, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(takeover); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("lease takeover pages = %v, want [1 2]", got)
	}
	if _, err := s.Ack(b.Session, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Return(b.Session, takeover.Token); err != nil {
		t.Fatal(err)
	}
	view, err := s.GroupView("samplers")
	if err != nil {
		t.Fatal(err)
	}
	if view.RedeliveredPages != 2 {
		t.Fatalf("expected lease redelivery of 2 pages, view=%+v", view)
	}
}

func TestS08IndependentSubscriptionReadsWholeBatchWithGroupActive(t *testing.T) {
	s, _ := newTestStore(t, 16)
	s08PublishN(t, s, 6)

	// Group members hold disjoint pages and have acked some of them.
	a, _, err := s.JoinGroup("grouped", "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow(a.Session, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ack(a.Session, 3); err != nil {
		t.Fatal(err)
	}
	// Leave the group loan outstanding (pin held) while the independent
	// subscription reads everything.

	solo, err := s.Open("independent", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := s.Borrow(solo.Session, 8)
	if err != nil {
		t.Fatal(err)
	}
	if got := s08GroupSequences(loan); !slices.Equal(got, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("independent subscription pages = %v", got)
	}
	if len(loan.Pages) != 6 {
		t.Fatalf("independent read missing pages: %+v", loan)
	}
	// The independent cursor advanced exactly as before grouping existed.
	if loan.Position.Next != 7 || loan.Position.Delivered != 6 {
		t.Fatalf("independent position = %+v", loan.Position)
	}
	if _, err := s.Check(); err != nil {
		t.Fatalf("check with shared pins: %v", err)
	}
}

func TestS08GroupConcurrentMembersDeliverEveryPageExactlyOnce(t *testing.T) {
	cfg := Defaults(t.TempDir())
	cfg.Layout.Slots = 64
	cfg.LeaseTTL = 30 * time.Second
	cfg.SessionTTL = time.Minute
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	const pages = 24
	s08PublishN(t, s, pages)

	const members = 4
	tickets := make([]string, members)
	for i := range members {
		pos, _, err := s.JoinGroup("race", fmt.Sprintf("worker-%d", i), 1)
		if err != nil {
			t.Fatal(err)
		}
		tickets[i] = pos.Session
	}

	var mu sync.Mutex
	delivered := make([]uint64, 0, pages)
	var wg sync.WaitGroup
	errs := make(chan error, members)
	for _, ticket := range tickets {
		wg.Add(1)
		go func(ticket string) {
			defer wg.Done()
			for iteration := 0; iteration < 12; iteration++ {
				loan, err := s.Borrow(ticket, 2)
				if err != nil {
					errs <- err
					return
				}
				if len(loan.Pages) == 0 {
					continue
				}
				seqs := s08GroupSequences(loan)
				mu.Lock()
				delivered = append(delivered, seqs...)
				mu.Unlock()
				last := seqs[len(seqs)-1]
				if _, err := s.Ack(ticket, last); err != nil {
					errs <- err
					return
				}
				if _, err := s.Return(ticket, loan.Token); err != nil {
					errs <- err
					return
				}
			}
		}(ticket)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(delivered)
	if len(delivered) != pages {
		t.Fatalf("delivered %d page occurrences, want %d: %v", len(delivered), pages, delivered)
	}
	for i, seq := range delivered {
		if seq != uint64(i+1) {
			t.Fatalf("delivery multiset not exactly 1..%d: %v", pages, delivered)
		}
	}
	view, err := s.GroupView("race")
	if err != nil {
		t.Fatal(err)
	}
	if view.AckedPages != pages || view.InFlightPages != 0 {
		t.Fatalf("race group view: %+v", view)
	}
}

func TestS08JoinGroupRejectsInvalidNamesAndSequences(t *testing.T) {
	s, _ := newTestStore(t, 4)
	s08PublishN(t, s, 2)
	if _, _, err := s.JoinGroup("", "a", 1); !errors.As(err, new(*Problem)) {
		t.Fatalf("empty group: %v", err)
	}
	if _, _, err := s.JoinGroup("bad name", "a", 1); err == nil {
		t.Fatal("group names must reject spaces")
	}
	if _, _, err := s.JoinGroup("g", "a", 99); AsProblem(err).Code != Invalid {
		t.Fatalf("start beyond head: %v", err)
	}
	// Zero start follows the head and creates the group at the current edge.
	pos, view, err := s.JoinGroup("tail", "a", 0)
	if err != nil {
		t.Fatal(err)
	}
	if pos.Next != 3 || view.Start != 3 {
		t.Fatalf("zero start should follow head 3: pos=%+v view=%+v", pos, view)
	}
	loan, err := s.Borrow(pos.Session, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(loan.Pages) != 0 {
		t.Fatalf("tail group must not read earlier pages: %v", s08GroupSequences(loan))
	}
}
