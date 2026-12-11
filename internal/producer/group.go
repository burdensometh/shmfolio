package producer

import (
	"fmt"
	"sort"
	"time"

	"shmfolio/internal/observe"
	"shmfolio/internal/region"
)

// Consumer groups let several sampling processes share one subscription.
// Each group member owns a regular registry session (its ticket drives
// heartbeat, loan limits, TTL reaping and close), while the group keeps the
// shared scheduling state: which sequences are acknowledged and which are
// currently claimed by a member. A page is dispatched to at most one member
// at a time. Unacknowledged claims return to the shared pool when their
// member leaves (close or session/lease expiry) and are handed to another
// member; acknowledged sequences are never dispatched again.

type groupState struct {
	name      string
	start     uint64
	acked     map[uint64]struct{}
	claims    map[string]*groupClaim // loan token -> claim
	seqClaim  map[uint64]string      // sequence -> loan token holding its claim
	members   map[string]struct{}    // session tickets
	redeliver uint64
}

type groupClaim struct {
	token  string
	member string
	pages  []region.Descriptor
	until  time.Time
	acked  bool
}

// GroupView is the read-only snapshot of one consumer group.
type GroupView struct {
	Name             string            `json:"name"`
	Start            uint64            `json:"start"`
	Members          []GroupMemberView `json:"members"`
	Claims           int               `json:"claims"`
	InFlightPages    int               `json:"in_flight_pages"`
	AckedPages       int               `json:"acked_pages"`
	AckedHigh        uint64            `json:"acked_high"`
	RedeliveredPages uint64            `json:"redelivered_pages"`
}

type GroupMemberView struct {
	Session     string `json:"session"`
	Name        string `json:"name"`
	OpenedNS    int64  `json:"opened_ns"`
	LastSeenNS  int64  `json:"last_seen_ns"`
	Loans       int    `json:"loans"`
	PinnedPages int    `json:"pinned_pages"`
	Acked       uint64 `json:"acked"`
}

func newGroup(name string, start uint64) *groupState {
	return &groupState{
		name:     name,
		start:    start,
		acked:    make(map[uint64]struct{}),
		claims:   make(map[string]*groupClaim),
		seqClaim: make(map[uint64]string),
		members:  make(map[string]struct{}),
	}
}

// JoinGroup creates or joins the named subscription and returns the new
// member's position (its Session is the member ticket used by borrow, ack
// and close). The start position only applies when the group is created;
// joining an existing group never rewinds its shared frontier.
func (s *Store) JoinGroup(group, member string, next uint64) (Position, GroupView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Position{}, GroupView{}, err
	}
	if !validSubscriber(group) {
		return Position{}, GroupView{}, problem(Invalid, "group name must have 1..80 visible bytes")
	}
	display := member
	if display == "" {
		display = group
	}
	if !validSubscriber(display) {
		return Position{}, GroupView{}, problem(Invalid, "member name must have 1..80 visible bytes")
	}
	g, exists := s.groups[group]
	if !exists {
		if len(s.groups) >= s.cfg.MaxSessions {
			return Position{}, GroupView{}, problem(Limit, "consumer group registry is full")
		}
		if next == 0 {
			next = s.next
		}
		if next > s.next {
			return Position{}, GroupView{}, problem(Invalid, "group start sequence %d exceeds writer head %d", next, s.next)
		}
		g = newGroup(group, next)
		s.groups[group] = g
	}
	if len(s.sessions) >= s.cfg.MaxSessions {
		return Position{}, GroupView{}, problem(Limit, "subscriber registry is full")
	}
	ticket, err := newToken()
	if err != nil {
		return Position{}, GroupView{}, err
	}
	entry := &session{
		token: ticket, name: display, group: group, opened: now, touched: now,
		next: g.start, loans: make(map[string]loanState),
	}
	s.sessions[ticket] = entry
	g.members[ticket] = struct{}{}
	s.counters.Opened++
	s.counters.GroupJoins++
	s.events.Log(now, observe.Event{Kind: "group_join", Generation: s.generation.ID,
		Subscriber: display, Sequence: g.start, Note: "group=" + group})
	return s.position(entry, true), s.groupViewLocked(g, now), nil
}

// GroupView returns a snapshot of one group.
func (s *Store) GroupView(name string) (GroupView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return GroupView{}, err
	}
	g := s.groups[name]
	if g == nil {
		return GroupView{}, problem(NoSession, "consumer group %q is unknown", name)
	}
	return s.groupViewLocked(g, now), nil
}

// OpenGroup joins a group using the group name as the member display name and
// returns the member position. It is the compact form of JoinGroup.
func (s *Store) OpenGroup(group string, next uint64) (Position, error) {
	pos, _, err := s.JoinGroup(group, group, next)
	return pos, err
}

// Groups returns snapshots of every consumer group, sorted by name.
func (s *Store) Groups() []GroupView {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return nil
	}
	return s.groupViewsLocked(now)
}

func (s *Store) groupViewsLocked(now time.Time) []GroupView {
	names := make([]string, 0, len(s.groups))
	for name := range s.groups {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]GroupView, 0, len(names))
	for _, name := range names {
		out = append(out, s.groupViewLocked(s.groups[name], now))
	}
	return out
}

func (s *Store) groupViewLocked(g *groupState, now time.Time) GroupView {
	out := GroupView{
		Name: g.name, Start: g.start, Claims: len(g.claims),
		InFlightPages: len(g.seqClaim), AckedPages: len(g.acked),
		RedeliveredPages: g.redeliver, Members: make([]GroupMemberView, 0, len(g.members)),
	}
	for seq := range g.acked {
		out.AckedHigh = max(out.AckedHigh, seq)
	}
	for ticket := range g.members {
		entry := s.sessions[ticket]
		if entry == nil {
			continue
		}
		view := GroupMemberView{
			Session: ticket, Name: entry.name, OpenedNS: entry.opened.UnixNano(),
			LastSeenNS: entry.touched.UnixNano(), Loans: len(entry.loans), Acked: entry.acked,
		}
		for _, loan := range entry.loans {
			view.PinnedPages += len(loan.pages)
		}
		out.Members = append(out.Members, view)
	}
	sort.Slice(out.Members, func(i, j int) bool {
		if out.Members[i].OpenedNS != out.Members[j].OpenedNS {
			return out.Members[i].OpenedNS < out.Members[j].OpenedNS
		}
		return out.Members[i].Session < out.Members[j].Session
	})
	return out
}

// selectGroupPages returns the lowest-sequence retained pages that the group
// still owes delivery to: not acknowledged and not currently claimed. Scanning
// the ordered directory makes redelivered (released) sequences compete with
// brand-new sequences in ascending order.
func (s *Store) selectGroupPages(g *groupState, count int) []region.Descriptor {
	picked := make([]region.Descriptor, 0, count)
	for _, entry := range s.directory.Entries() {
		seq := entry.Page.Sequence
		if seq < g.start {
			continue
		}
		if _, done := g.acked[seq]; done {
			continue
		}
		if _, claimed := g.seqClaim[seq]; claimed {
			continue
		}
		picked = append(picked, entry.Page)
		if len(picked) == count {
			break
		}
	}
	return picked
}

func (s *Store) borrowGroup(entry *session, count int, now time.Time) (Loan, error) {
	g := s.groups[entry.group]
	if g == nil {
		return Loan{}, problem(NoSession, "member ticket is not attached to a consumer group")
	}
	if len(entry.loans) >= s.cfg.MaxLoans {
		return Loan{}, problem(Limit, "group member %s has %d outstanding loans", entry.name, len(entry.loans))
	}
	pages := s.selectGroupPages(g, count)
	summary := s.directory.Summary()
	out := Loan{Pages: pages, Latest: s.next - 1, Oldest: summary.Oldest}
	if len(pages) == 0 {
		s.counters.EmptyReads++
		out.Position = s.position(entry, true)
		return out, nil
	}
	loanID, err := newToken()
	if err != nil {
		return Loan{}, err
	}
	until := now.Add(s.cfg.LeaseTTL)
	claim := &groupClaim{token: loanID, member: entry.token, pages: pages, until: until}
	g.claims[loanID] = claim
	entry.loans[loanID] = loanState{pages: pages, until: until, group: entry.group}
	for _, page := range pages {
		if _, ok := s.directory.Loan(page.Sequence); !ok {
			panic(fmt.Sprintf("group sequence %d missing during locked borrow", page.Sequence))
		}
		g.seqClaim[page.Sequence] = loanID
	}
	last := pages[len(pages)-1].Sequence
	entry.delivered = max(entry.delivered, last)
	entry.next = last + 1
	out.Token = loanID
	out.ExpiresNS = until.UnixNano()
	out.Position = s.position(entry, true)
	s.counters.Loans++
	s.counters.LoanPages += uint64(len(pages))
	s.events.Log(now, observe.Event{Kind: "group_borrow", Generation: s.generation.ID,
		Subscriber: entry.name, Sequence: pages[0].Sequence, Pages: len(pages),
		Note: "group=" + entry.group})
	return out, nil
}

// ackGroup commits the claim batch containing through. Acknowledgment is
// claim-scoped so a survivor that has taken over an older range cannot
// commit a newer batch held by another member. The loan/claim record stays
// until the client returns the loan (or the member exits); the acknowledged
// flag prevents any redispatch on release.
func (s *Store) ackGroup(entry *session, through uint64, now time.Time) (Position, error) {
	g := s.groups[entry.group]
	if g == nil {
		return Position{}, problem(NoSession, "member ticket is not attached to a consumer group")
	}
	if through == 0 {
		return Position{}, problem(Invalid, "acknowledgement sequence must be nonzero")
	}
	matched := false
	committed := 0
	for token, loan := range entry.loans {
		if loan.group != entry.group || len(loan.pages) == 0 {
			continue
		}
		first := loan.pages[0].Sequence
		last := loan.pages[len(loan.pages)-1].Sequence
		contains := through >= first && through <= last
		cumulative := last <= through
		if !contains && !cumulative {
			continue
		}
		matched = true
		claim := g.claims[token]
		if claim != nil && !claim.acked {
			claim.acked = true
			for _, page := range loan.pages {
				g.acked[page.Sequence] = struct{}{}
			}
			committed += len(loan.pages)
		}
	}
	if !matched {
		// Duplicate or lagging ack after the claim was already released.
		if through <= entry.acked {
			return s.position(entry, true), nil
		}
		return Position{}, problem(Invalid, "group ack %d is not within an outstanding claim of member %s", through, entry.name)
	}
	if through > entry.acked {
		entry.acked = through
	}
	s.counters.Acked++
	s.counters.GroupAckedPages += uint64(committed)
	s.events.Log(now, observe.Event{Kind: "group_ack", Generation: s.generation.ID,
		Subscriber: entry.name, Sequence: through, Pages: committed, Note: "group=" + entry.group})
	return s.position(entry, true), nil
}

// releaseGroupClaim detaches a returned/expired/closed group loan. Acked
// claims are discarded; unacked claims return their sequences to the shared
// dispatch pool so surviving members can take them over.
func (s *Store) releaseGroupClaim(groupName, loanToken string, now time.Time, kind string) {
	g := s.groups[groupName]
	if g == nil {
		return
	}
	claim := g.claims[loanToken]
	if claim == nil {
		return
	}
	for _, page := range claim.pages {
		if owner, ok := g.seqClaim[page.Sequence]; ok && owner == loanToken {
			delete(g.seqClaim, page.Sequence)
		}
	}
	delete(g.claims, loanToken)
	if claim.acked {
		return
	}
	g.redeliver += uint64(len(claim.pages))
	s.counters.GroupRedelivered += uint64(len(claim.pages))
	member := s.sessions[claim.member]
	name := claim.member
	if member != nil {
		name = member.name
	}
	s.events.Log(now, observe.Event{Kind: "group_redeliver", Generation: s.generation.ID,
		Subscriber: name, Sequence: claim.pages[0].Sequence, Pages: len(claim.pages),
		Note: "group=" + groupName + " reason=" + kind})
}

// detachGroupMember removes a member from its group when its session goes
// away. Outstanding claims are released through returnLoan first, which
// performs the takeover requeue for anything unacked.
func (s *Store) detachGroupMember(entry *session) {
	if entry.group == "" {
		return
	}
	if g := s.groups[entry.group]; g != nil {
		delete(g.members, entry.token)
	}
}
