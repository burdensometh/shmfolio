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

// Open opens a subscriber position. The optional channel restricts the
// subscription to pages of one measurement channel; an empty channel means a
// full subscription that receives every channel in sequence order. The
// variadic channel argument keeps the original three-argument call shape
// working for full subscriptions.
func (s *Store) Open(name, resume string, next uint64, channels ...string) (Position, error) {
	channel := ""
	if len(channels) > 0 {
		channel = channels[0]
	}
	return s.OpenChannel(name, resume, next, channel)
}

func (s *Store) OpenChannel(name, resume string, next uint64, channel string) (Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openLocked(name, resume, next, channel)
}

// OpenWithChannel is an explicit alias for OpenChannel.
func (s *Store) OpenWithChannel(name, resume string, next uint64, channel string) (Position, error) {
	return s.OpenChannel(name, resume, next, channel)
}

func (s *Store) openLocked(name, resume string, next uint64, channel string) (Position, error) {
	now, err := s.locked()
	if err != nil {
		return Position{}, err
	}
	if !validSubscriber(name) {
		return Position{}, problem(Invalid, "subscriber name must have 1..80 visible bytes")
	}
	if channel != "" && !region.ValidChannel(channel) {
		return Position{}, problem(Invalid, "channel must contain 1..%d bytes without spaces or controls", region.MaxChannelBytes)
	}
	if resume != "" {
		existing, err := s.findSession(resume, now)
		if err != nil {
			return Position{}, err
		}
		if existing.name != name {
			return Position{}, problem(NoSession, "resume ticket belongs to a different subscriber")
		}
		if channel != "" && existing.channel != channel {
			return Position{}, problem(Invalid, "resume ticket is bound to channel %q, not %q", existing.channel, channel)
		}
		s.counters.Reconnected++
		s.events.Log(now, observe.Event{Kind: "reconnect", Generation: s.generation.ID,
			Subscriber: name, Channel: existing.channel, Sequence: existing.next})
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
	entry := &session{token: token, name: name, channel: channel, opened: now, touched: now, next: next,
		loans: make(map[string]loanState)}
	s.sessions[token] = entry
	s.counters.Opened++
	s.events.Log(now, observe.Event{Kind: "open", Generation: s.generation.ID,
		Subscriber: name, Channel: channel, Sequence: next})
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
	out := Position{Subscriber: entry.name, Channel: entry.channel, Next: entry.next, Delivered: entry.delivered, Acked: entry.acked,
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
	if entry.channel == "" {
		return s.borrowFull(entry, count, now)
	}
	return s.borrowChannel(entry, count, now)
}

// borrowFull is the original whole-stream borrow: the next count retained
// pages in sequence order are all loaned. Gaps in the sequence stream
// (pruned or overwritten pages) are reported as missing and the cursor
// advances over them.
func (s *Store) borrowFull(entry *session, count int, now time.Time) (Loan, error) {
	pages := s.directory.From(entry.next, count)
	summary := s.directory.Summary()
	out := Loan{Channel: entry.channel, Pages: pages, Latest: s.next - 1, Oldest: summary.Oldest}
	if len(pages) == 0 {
		s.counters.EmptyReads++
		out.Missing = s.next - entry.next
		entry.next = s.next
		entry.missing += out.Missing
		s.counters.MissingPages += out.Missing
		out.Position = s.position(entry, true)
		return out, nil
	}
	for _, page := range pages {
		out.Missing += page.Sequence - entry.next
		entry.next = page.Sequence + 1
	}
	entry.delivered = entry.next - 1
	entry.missing += out.Missing
	s.counters.MissingPages += out.Missing
	return s.commitBorrow(entry, pages, out, now)
}

// borrowChannel serves a channel-filtered subscription. The ordered directory
// is scanned from the session cursor; at most count pages of the bound
// channel are loaned (and therefore pinned). Pages of other channels are
// crossed: the cursor advances past them as usual, but they are neither
// pinned nor counted as missing. Sequence numbers absent from the directory
// remain missing, exactly as on a full subscription.
func (s *Store) borrowChannel(entry *session, count int, now time.Time) (Loan, error) {
	summary := s.directory.Summary()
	out := Loan{Channel: entry.channel, Pages: make([]region.Descriptor, 0, count),
		Latest: s.next - 1, Oldest: summary.Oldest}
	cursor := entry.next
	reachedDirectoryEnd := true
	for _, held := range s.directory.EntriesFrom(cursor) {
		page := held.Page
		if page.Sequence > cursor {
			gap := page.Sequence - cursor
			out.Missing += gap
			entry.missing += gap
			s.counters.MissingPages += gap
		}
		cursor = page.Sequence + 1
		if page.Channel != entry.channel {
			continue
		}
		out.Pages = append(out.Pages, page)
		if len(out.Pages) == count {
			reachedDirectoryEnd = false
			break
		}
	}
	if reachedDirectoryEnd && cursor < s.next {
		// The scan covered every retained page at or after the cursor; the
		// remaining sequence numbers up to the writer head were pruned or
		// overwritten before this subscription reached them.
		gap := s.next - cursor
		out.Missing += gap
		entry.missing += gap
		s.counters.MissingPages += gap
		cursor = s.next
	}
	entry.next = cursor
	if len(out.Pages) == 0 {
		s.counters.EmptyReads++
		out.Position = s.position(entry, true)
		return out, nil
	}
	entry.delivered = out.Pages[len(out.Pages)-1].Sequence
	return s.commitBorrow(entry, out.Pages, out, now)
}

// commitBorrow pins the selected pages, records the outstanding loan and
// fills the loan envelope. The caller has already advanced the session
// cursor and accumulated missing counters.
func (s *Store) commitBorrow(entry *session, pages []region.Descriptor, out Loan, now time.Time) (Loan, error) {
	loanID, err := newToken()
	if err != nil {
		return Loan{}, err
	}
	for _, page := range pages {
		if _, ok := s.directory.Loan(page.Sequence); !ok {
			panic(fmt.Sprintf("sequence %d missing during locked borrow", page.Sequence))
		}
	}
	until := now.Add(s.cfg.LeaseTTL)
	entry.loans[loanID] = loanState{pages: pages, until: until}
	out.Token = loanID
	out.ExpiresNS = until.UnixNano()
	out.Position = s.position(entry, true)
	s.counters.Loans++
	s.counters.LoanPages += uint64(len(pages))
	s.events.Log(now, observe.Event{Kind: "borrow", Generation: s.generation.ID, Subscriber: entry.name,
		Channel: entry.channel, Sequence: pages[0].Sequence, Pages: len(pages)})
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
