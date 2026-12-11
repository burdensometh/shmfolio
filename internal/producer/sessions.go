package producer

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"shmfolio/internal/observe"
	"shmfolio/internal/region"
)

func validSubscriber(name string) bool {
	return name != "" && len(name) <= 80 && utf8.ValidString(name) &&
		strings.IndexFunc(name, func(r rune) bool { return r <= 32 || r == 127 }) < 0
}

func (s *Store) Open(name, resume string, next uint64) (Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Position{}, err
	}
	if !validSubscriber(name) {
		return Position{}, problem(Invalid, "subscriber name must have 1..80 visible bytes")
	}
	if resume != "" {
		existing, err := s.findSession(resume, now)
		if err != nil {
			return Position{}, err
		}
		if existing.name != name {
			return Position{}, problem(NoSession, "resume ticket belongs to a different subscriber")
		}
		s.counters.Reconnected++
		s.events.Log(now, observe.Event{Kind: "reconnect", Generation: s.generation.ID,
			Subscriber: name, Sequence: existing.next})
		return s.position(existing, true), nil
	}
	if len(s.sessions) >= s.cfg.MaxSessions {
		return Position{}, problem(Limit, "subscriber registry is full")
	}
	if next == 0 {
		next = s.next
	}
	if next > s.next {
		return Position{}, problem(Invalid, "starting sequence %d exceeds writer head %d", next, s.next)
	}
	token, err := newToken()
	if err != nil {
		return Position{}, err
	}
	entry := &session{token: token, name: name, opened: now, touched: now, next: next,
		loans: make(map[string]loanState)}
	s.sessions[token] = entry
	s.counters.Opened++
	s.events.Log(now, observe.Event{Kind: "open", Generation: s.generation.ID,
		Subscriber: name, Sequence: next})
	return s.position(entry, true), nil
}

func (s *Store) findSession(token string, now time.Time) (*session, error) {
	entry := s.sessions[token]
	if entry == nil {
		return nil, problem(NoSession, "subscriber ticket expired or unknown")
	}
	entry.touched = now
	return entry, nil
}

func (s *Store) position(entry *session, includeToken bool) Position {
	out := Position{Subscriber: entry.name, Next: entry.next, Delivered: entry.delivered, Acked: entry.acked,
		Loans: len(entry.loans), ExpiresNS: entry.touched.Add(s.cfg.SessionTTL).UnixNano(),
		OpenedNS: entry.opened.UnixNano(), Missing: entry.missing}
	if includeToken {
		out.Session = entry.token
	}
	return out
}

func (s *Store) Heartbeat(token string) (Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Position{}, err
	}
	entry, err := s.findSession(token, now)
	if err != nil {
		return Position{}, err
	}
	return s.position(entry, true), nil
}

func (s *Store) Ack(token string, through uint64) (Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Position{}, err
	}
	entry, err := s.findSession(token, now)
	if err != nil {
		return Position{}, err
	}
	if through == 0 || through > entry.delivered {
		return Position{}, problem(Invalid, "acknowledgement is beyond delivered sequence %d", entry.delivered)
	}
	if through > entry.acked {
		entry.acked = through
		s.counters.Acked++
		s.events.Log(now, observe.Event{Kind: "ack", Generation: s.generation.ID,
			Subscriber: entry.name, Sequence: through})
	}
	return s.position(entry, true), nil
}

func (s *Store) CloseSession(token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return err
	}
	entry, err := s.findSession(token, now)
	if err != nil {
		return err
	}
	s.clearSession(entry, now)
	delete(s.sessions, token)
	s.counters.Closed++
	s.events.Log(now, observe.Event{Kind: "close", Generation: s.generation.ID, Subscriber: entry.name})
	return nil
}

func (s *Store) clearSession(entry *session, now time.Time) {
	for token, loan := range entry.loans {
		s.returnLoan(entry, token, loan, now, "return")
	}
}

func (s *Store) reap(now time.Time) {
	for token, entry := range s.sessions {
		for id, loan := range entry.loans {
			if !now.Before(loan.until) {
				s.returnLoan(entry, id, loan, now, "loan_expired")
				s.counters.ExpiredLoans++
			}
		}
		if !now.Before(entry.touched.Add(s.cfg.SessionTTL)) {
			s.clearSession(entry, now)
			delete(s.sessions, token)
			s.counters.ExpiredSessions++
			s.events.Log(now, observe.Event{Kind: "session_expired", Generation: s.generation.ID, Subscriber: entry.name})
		}
	}
}

func (s *Store) Borrow(token string, count int) (Loan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Loan{}, err
	}
	defer func() { s.borrowLatency.Add(s.cfg.Now().Sub(now)) }()
	if count < 1 || count > MaxBorrowPages {
		return Loan{}, problem(Invalid, "borrow accepts 1..%d pages", MaxBorrowPages)
	}
	entry, err := s.findSession(token, now)
	if err != nil {
		return Loan{}, err
	}
	if len(entry.loans) >= s.cfg.MaxLoans {
		return Loan{}, problem(Limit, "subscriber has %d outstanding loans", len(entry.loans))
	}
	pages := s.directory.From(entry.next, count)
	summary := s.directory.Summary()
	start := entry.next
	out := Loan{Pages: pages, Latest: s.next - 1, Oldest: summary.Oldest}
	if len(pages) == 0 {
		s.counters.EmptyReads++
		out.Missing = s.next - entry.next
		entry.next = s.next
		entry.missing += out.Missing
		s.counters.MissingPages += out.Missing
		// Report damage in the skipped range so a restart hole is visible even
		// when the reader jumps straight to the head.
		out.Gaps = gapsBetween(s.gaps, start, entry.next)
		out.Position = s.position(entry, true)
		return out, nil
	}
	loanID, err := newToken()
	if err != nil {
		return Loan{}, err
	}
	for _, page := range pages {
		if _, ok := s.directory.Loan(page.Sequence); !ok {
			panic(fmt.Sprintf("sequence %d missing during locked borrow", page.Sequence))
		}
		out.Missing += page.Sequence - entry.next
		entry.next = page.Sequence + 1
	}
	entry.delivered = entry.next - 1
	entry.missing += out.Missing
	s.counters.MissingPages += out.Missing
	// Gaps this borrow advances over are the known-damaged positions between
	// the old cursor and the new one.
	out.Gaps = gapsBetween(s.gaps, start, entry.next)
	until := now.Add(s.cfg.LeaseTTL)
	entry.loans[loanID] = loanState{pages: pages, until: until}
	out.Token = loanID
	out.ExpiresNS = until.UnixNano()
	out.Position = s.position(entry, true)
	s.counters.Loans++
	s.counters.LoanPages += uint64(len(pages))
	s.events.Log(now, observe.Event{Kind: "borrow", Generation: s.generation.ID, Subscriber: entry.name,
		Sequence: pages[0].Sequence, Pages: len(pages)})
	return out, nil
}

func (s *Store) Return(sessionToken, loanToken string) (Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Position{}, err
	}
	entry, err := s.findSession(sessionToken, now)
	if err != nil {
		return Position{}, err
	}
	loan, ok := entry.loans[loanToken]
	if !ok {
		return Position{}, problem(NoLoan, "loan expired, returned or unknown")
	}
	s.returnLoan(entry, loanToken, loan, now, "return")
	return s.position(entry, true), nil
}

func (s *Store) returnLoan(entry *session, token string, loan loanState, now time.Time, kind string) {
	for _, page := range loan.pages {
		if !s.directory.Return(page.Sequence) {
			panic(fmt.Sprintf("loan for page %d lost its pin", page.Sequence))
		}
	}
	delete(entry.loans, token)
	s.counters.Returns++
	s.events.Log(now, observe.Event{Kind: kind, Generation: s.generation.ID, Subscriber: entry.name,
		Sequence: loan.pages[0].Sequence, Pages: len(loan.pages)})
}

func (s *Store) sessionView(entry *session) SessionView {
	out := SessionView{Position: s.position(entry, false), LastSeenNS: entry.touched.UnixNano()}
	for _, loan := range entry.loans {
		out.PinnedPages += len(loan.pages)
		for _, page := range loan.pages {
			if out.OldestLoan == 0 || page.Sequence < out.OldestLoan {
				out.OldestLoan = page.Sequence
			}
			out.NewestLoan = max(out.NewestLoan, page.Sequence)
		}
	}
	return out
}

func (s *Store) Manifest() ([]region.Descriptor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return nil, err
	}
	return s.directory.From(1, s.generation.Layout.Slots), nil
}

// Retention reports the retained window, the frontier, and the known gaps in
// one locked view so a reader can reconcile a position after a restart.
func (s *Store) Retention() (Retention, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return Retention{}, err
	}
	summary := s.directory.Summary()
	gaps := slices.Clone(s.gaps)
	if gaps == nil {
		gaps = []Gap{}
	}
	return Retention{
		Generation: s.generation.ID, Next: s.next, Oldest: summary.Oldest, Newest: summary.Newest,
		SyncedThrough: s.syncedThrough, GenerationStart: s.generationStart, Gaps: gaps,
		Adopted: s.recovery.Adopted,
	}, nil
}

// Retention is a reader-facing summary of what the writer can still deliver.
type Retention struct {
	Generation      uint64 `json:"generation"`
	Next            uint64 `json:"next_sequence"`
	Oldest          uint64 `json:"oldest"`
	Newest          uint64 `json:"newest"`
	SyncedThrough   uint64 `json:"synced_through"`
	GenerationStart uint64 `json:"generation_start"`
	Adopted         bool   `json:"adopted"`
	Gaps            []Gap  `json:"gaps"`
}

// gapsBetween clips the recorded gap list to [from, to). The end bound is
// exclusive so a reader opening at the head sees no spurious trailing gap.
func gapsBetween(gaps []Gap, from, to uint64) []Gap {
	if len(gaps) == 0 || from >= to {
		return nil
	}
	out := make([]Gap, 0, len(gaps))
	for _, gap := range gaps {
		low := max(gap.First, from)
		high := min(gap.Through, to-1)
		if low > high {
			continue
		}
		out = append(out, Gap{First: low, Through: high, Count: high - low + 1, Reason: gap.Reason})
	}
	return out
}
