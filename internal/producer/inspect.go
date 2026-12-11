package producer

import (
	"cmp"
	"fmt"
	"slices"

	"shmfolio/internal/observe"
	"shmfolio/internal/region"
)

func (s *Store) Status() (Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Status{}, err
	}
	out := Status{
		Instance: s.instance, StartedNS: s.started.UnixNano(), NowNS: now.UnixNano(),
		Generation: s.generation, Retired: s.retiredViews(), Pool: s.directory.Summary(),
		NextSequence: s.next,
		Sessions:     make([]SessionView, 0, len(s.sessions)), Counters: s.counters,
		PublishLatency: s.publishLatency.Snapshot(), BorrowLatency: s.borrowLatency.Snapshot(),
		Channels: s.channels.Snapshot(), Limits: Limits{
			LeaseTTLNS: int64(s.cfg.LeaseTTL), SessionTTLNS: int64(s.cfg.SessionTTL),
			Sessions: s.cfg.MaxSessions, LoansPerSession: s.cfg.MaxLoans, PagesPerLoan: MaxBorrowPages,
		},
	}
	for _, session := range s.sessions {
		out.Sessions = append(out.Sessions, s.sessionView(session))
	}
	slices.SortFunc(out.Sessions, func(a, b SessionView) int {
		if n := cmp.Compare(a.Subscriber, b.Subscriber); n != 0 {
			return n
		}
		return cmp.Compare(a.OpenedNS, b.OpenedNS)
	})
	return out, nil
}

func (s *Store) Events(after uint64, limit int, kind string) (observe.EventWindow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return observe.EventWindow{}, err
	}
	if limit < 1 || limit > 1024 {
		return observe.EventWindow{}, problem(Invalid, "event limit must be 1..1024")
	}
	return s.events.After(after, limit, kind), nil
}

func (s *Store) Residency() (region.Residency, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return region.Residency{}, err
	}
	return s.mapping.Residency()
}

type Consistency struct {
	Generation         uint64 `json:"generation"`
	Checked            int    `json:"checked"`
	Pins               int    `json:"pins"`
	RetiredGenerations int    `json:"retired_generations,omitempty"`
	RetiredPages       int    `json:"retired_pages,omitempty"`
}

func (s *Store) Check() (Consistency, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.locked(); err != nil {
		return Consistency{}, err
	}
	pins := make(map[uint64]int)
	for _, session := range s.sessions {
		for _, loan := range session.loans {
			for _, desc := range loan.pages {
				pins[desc.Sequence]++
			}
		}
	}
	out := Consistency{Generation: s.generation.ID}
	rings := make([]*ring, 0, len(s.retired)+1)
	rings = append(rings, &ring{gen: s.generation, mapping: s.mapping, directory: s.directory})
	for _, r := range s.retiredViews() {
		rings = append(rings, s.retired[r.Generation])
	}
	for _, r := range rings {
		if err := r.directory.Check(); err != nil {
			return Consistency{}, fmt.Errorf("generation %d directory: %w", r.gen.ID, err)
		}
		entries := r.directory.Entries()
		if r.gen.ID != s.generation.ID {
			out.RetiredGenerations++
			out.RetiredPages += len(entries)
		}
		for _, entry := range entries {
			if entry.Pins != pins[entry.Page.Sequence] {
				return Consistency{}, fmt.Errorf("sequence %d pin total mismatch in generation %d", entry.Page.Sequence, r.gen.ID)
			}
			page, err := r.mapping.Read(entry.Page.Slot, entry.Page.Sequence, false)
			if err != nil {
				return Consistency{}, fmt.Errorf("generation %d sequence %d: %w", r.gen.ID, entry.Page.Sequence, err)
			}
			if page.Descriptor != entry.Page {
				return Consistency{}, fmt.Errorf("generation %d sequence %d descriptor mismatch", r.gen.ID, entry.Page.Sequence)
			}
			delete(pins, entry.Page.Sequence)
			out.Checked++
			out.Pins += entry.Pins
		}
	}
	if len(pins) != 0 {
		return Consistency{}, fmt.Errorf("leases refer to %d absent sequences", len(pins))
	}
	return out, nil
}
