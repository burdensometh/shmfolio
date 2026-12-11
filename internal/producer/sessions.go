package producer

import (
	"fmt"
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

// Open starts a session for a named subscription. A subscription's
// acknowledged frontier outlives any single session: when no ticket is
// supplied and the subscriber already exists, the new session resumes just
// after its last acknowledged page so confirmed pages are never redelivered
// and unconfirmed pages still held by the ring are handed out again.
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
		entry, sub, err := s.findSession(resume, now)
		if err != nil {
			return Position{}, err
		}
		if sub.name != name {
			return Position{}, problem(NoSession, "resume ticket belongs to a different subscriber")
		}
		s.counters.Reconnected++
		s.events.Log(now, observe.Event{Kind: "reconnect", Generation: s.generation.ID,
			Subscriber: name, Sequence: entry.next})
		return s.position(entry, true), nil
	}
	sub, known := s.subscriptions[name]
	if known && sub.active != "" {
		return Position{}, problem(ActiveSession,
			"subscriber %q already has an active session; resume its ticket or close it first", name)
	}
	var start uint64
	if !known {
		if len(s.subscriptions) >= s.cfg.MaxSessions {
			return Position{}, problem(Limit, "subscriber registry is full")
		}
		start = next
		if start == 0 {
			start = s.next
		}
		if start > s.next {
			return Position{}, problem(Invalid, "starting sequence %d exceeds writer head %d", start, s.next)
		}
		sub = &subscription{name: name, opened: now, start: start}
		s.subscriptions[name] = sub
		s.counters.Opened++
		s.events.Log(now, observe.Event{Kind: "open", Generation: s.generation.ID,
			Subscriber: name, Sequence: start})
	} else {
		// Durable subscription whose previous session ended. Resume after the
		// acknowledged frontier; an explicit cursor may only move forward of it.
		start = sub.acked + 1
		if next != 0 {
			if next < start {
				return Position{}, problem(Invalid,
					"subscriber %q already confirmed through %d; start at least %d", name, sub.acked, start)
			}
			start = next
		}
		if start > s.next {
			return Position{}, problem(Invalid, "starting sequence %d exceeds writer head %d", start, s.next)
		}
		s.counters.Reconnected++
		s.events.Log(now, observe.Event{Kind: "reconnect", Generation: s.generation.ID,
			Subscriber: name, Sequence: start})
	}
	token, err := newToken()
	if err != nil {
		return Position{}, err
	}
	entry := &session{token: token, name: name, opened: now, touched: now, next: start,
		loans: make(map[string]loanState)}
	s.sessions[token] = entry
	sub.active = token
	return s.position(entry, true), nil
}

func (s *Store) findSession(token string, now time.Time) (*session, *subscription, error) {
	entry := s.sessions[token]
	if entry == nil {
		return nil, nil, problem(NoSession, "subscriber ticket expired or unknown")
	}
	sub := s.subscriptions[entry.name]
	if sub == nil || sub.active != token {
		return nil, nil, problem(NoSession, "subscriber ticket is no longer registered")
	}
	entry.touched = now
	return entry, sub, nil
}

func (s *Store) position(entry *session, includeToken bool) Position {
	sub := s.subscriptions[entry.name]
	out := Position{
		Subscriber: entry.name, Start: sub.start, Next: entry.next, Delivered: sub.delivered,
		Acked: sub.acked, Loans: len(entry.loans),
		ExpiresNS: entry.touched.Add(s.cfg.SessionTTL).UnixNano(),
		OpenedNS:  entry.opened.UnixNano(), Missing: entry.missing,
		Gaps: s.gapsFor(sub),
	}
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
	entry, _, err := s.findSession(token, now)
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
	entry, sub, err := s.findSession(token, now)
	if err != nil {
		return Position{}, err
	}
	if through == 0 || through > sub.delivered {
		return Position{}, problem(Invalid, "acknowledgement is beyond delivered sequence %d", sub.delivered)
	}
	if through > sub.acked {
		sub.acked = through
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
	entry, sub, err := s.findSession(token, now)
	if err != nil {
		return err
	}
	s.retireSession(entry, sub, now)
	s.counters.Closed++
	s.events.Log(now, observe.Event{Kind: "close", Generation: s.generation.ID, Subscriber: entry.name})
	return nil
}

// retireSession releases the session's loans and detaches it from the durable
// subscription. The subscription itself is retained with its progress.
func (s *Store) retireSession(entry *session, sub *subscription, now time.Time) {
	s.clearSession(entry, now)
	if sub != nil && sub.active == entry.token {
		sub.active = ""
	}
	delete(s.sessions, entry.token)
}

func (s *Store) clearSession(entry *session, now time.Time) {
	for token, loan := range entry.loans {
		s.returnLoan(entry, token, loan, now, "return")
	}
}

func (s *Store) reap(now time.Time) {
	for _, entry := range s.sessions {
		for id, loan := range entry.loans {
			if !now.Before(loan.until) {
				s.returnLoan(entry, id, loan, now, "loan_expired")
				s.counters.ExpiredLoans++
			}
		}
		if !now.Before(entry.touched.Add(s.cfg.SessionTTL)) {
			sub := s.subscriptions[entry.name]
			s.retireSession(entry, sub, now)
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
	entry, sub, err := s.findSession(token, now)
	if err != nil {
		return Loan{}, err
	}
	if len(entry.loans) >= s.cfg.MaxLoans {
		return Loan{}, problem(Limit, "subscriber has %d outstanding loans", len(entry.loans))
	}
	pages := s.directory.From(entry.next, count)
	summary := s.directory.Summary()
	out := Loan{Pages: pages, Latest: s.next - 1, Oldest: summary.Oldest}
	if len(pages) == 0 {
		s.counters.EmptyReads++
		out.Missing = s.next - entry.next
		entry.next = s.next
		entry.missing += out.Missing
		sub.missingTotal += out.Missing
		sub.delivered = max(sub.delivered, entry.next-1)
		s.counters.MissingPages += out.Missing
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
	sub.delivered = max(sub.delivered, entry.next-1)
	entry.missing += out.Missing
	sub.missingTotal += out.Missing
	s.counters.MissingPages += out.Missing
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
	entry, _, err := s.findSession(sessionToken, now)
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

func (s *Store) subscriptionView(sub *subscription) SubscriptionView {
	return SubscriptionView{
		Name: sub.name, Start: sub.start, Acked: sub.acked, Delivered: sub.delivered,
		OpenedNS: sub.opened.UnixNano(), Active: sub.active != "",
		MissingTotal: sub.missingTotal, Gaps: s.gapsFor(sub),
	}
}

func (s *Store) Manifest() ([]region.Descriptor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return nil, err
	}
	return s.directory.From(1, s.generation.Layout.Slots), nil
}

// Gaps reports the published sequence intervals that a subscription can no
// longer read: pages after its acknowledged frontier which the ring has
// overwritten or a prune/rotation has removed. The ranges are queryable by
// subscriber name even after the reader's session has expired.
func (s *Store) Gaps(name string) (GapReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return GapReport{}, err
	}
	if !validSubscriber(name) {
		return GapReport{}, problem(Invalid, "subscriber name must have 1..80 visible bytes")
	}
	sub := s.subscriptions[name]
	if sub == nil {
		return GapReport{}, problem(NoSession, "unknown subscriber %q", name)
	}
	return GapReport{
		Subscriber: name, Head: s.next - 1, Acked: sub.acked,
		Ranges: s.gapsFor(sub),
	}, nil
}

// gapsFor returns the absent published intervals in the subscription's
// unconfirmed window: [max(start, acked+1), head]. Callers hold s.mu.
func (s *Store) gapsFor(sub *subscription) []SequenceRange {
	lo := max(sub.start, sub.acked+1)
	hi := s.next - 1
	if lo > hi {
		return []SequenceRange{}
	}
	ranges := make([]SequenceRange, 0)
	cursor := lo
	for _, entry := range s.directory.Entries() {
		seq := entry.Page.Sequence
		if seq < lo {
			continue
		}
		if seq > hi {
			break
		}
		if seq > cursor {
			ranges = append(ranges, SequenceRange{From: cursor, Through: seq - 1})
		}
		cursor = seq + 1
	}
	if cursor <= hi {
		ranges = append(ranges, SequenceRange{From: cursor, Through: hi})
	}
	return ranges
}
