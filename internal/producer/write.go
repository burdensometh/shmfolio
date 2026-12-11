package producer

import (
	"errors"
	"fmt"
	"os"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

func (s *Store) Publish(batch region.Batch) (region.Descriptor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return region.Descriptor{}, err
	}
	defer func() { s.publishLatency.Add(s.cfg.Now().Sub(now)) }()
	if err := batch.Validate(s.generation.Layout); err != nil {
		return region.Descriptor{}, problem(Invalid, "%s", err)
	}
	if s.next == ^uint64(0) {
		return region.Descriptor{}, problem(Limit, "publication sequence exhausted")
	}
	slot, err := s.directory.Choose()
	if errors.Is(err, pagepool.ErrPinned) {
		s.counters.Blocked++
		s.events.Log(now, observe.Event{Kind: "blocked", Generation: s.generation.ID, Channel: batch.Channel})
		return region.Descriptor{}, problem(Pinned, "no writable slot")
	}
	if err != nil {
		return region.Descriptor{}, err
	}
	page, err := s.mapping.Publish(slot, s.generation.ID, s.next, now.UnixNano(), batch)
	if err != nil {
		return region.Descriptor{}, err
	}
	replaced, err := s.directory.Install(page)
	if err != nil {
		return region.Descriptor{}, err
	}
	if replaced.Sequence != 0 {
		s.counters.Replaced++
		s.channels.Evict(replaced.Channel)
		s.events.Log(now, observe.Event{Kind: "evict", Generation: replaced.Generation,
			Sequence: replaced.Sequence, Channel: replaced.Channel})
	}
	s.next++
	s.counters.Writes++
	s.counters.Samples += uint64(page.Count)
	s.counters.PayloadBytes += uint64(page.PayloadBytes)
	s.channels.Record(page.Channel, page.Sequence, page.Count, page.PayloadBytes, page.MinSampleNS, page.MaxSampleNS)
	s.events.Log(now, observe.Event{Kind: "publish", Generation: page.Generation,
		Sequence: page.Sequence, Channel: page.Channel, Pages: 1})
	return page, nil
}

// PublishMany reports the committed prefix when a later page cannot be written.
func (s *Store) PublishMany(batches []region.Batch) (Publication, error) {
	if len(batches) == 0 || len(batches) > MaxPublishPages {
		return Publication{}, problem(Invalid, "batch accepts 1..%d pages", MaxPublishPages)
	}
	out := Publication{Pages: make([]region.Descriptor, 0, len(batches))}
	for _, batch := range batches {
		page, err := s.Publish(batch)
		if err != nil {
			out.Failure = AsProblem(err)
			break
		}
		out.Pages = append(out.Pages, page)
	}
	return out, nil
}

// Rotate opens a new generation with the requested layout and makes it the
// active write ring immediately, without waiting for outstanding loans to
// drain. Publications keep assigning the single continuous sequence stream
// into the new geometry. The previous ring is either removed at once (no pins)
// or parked as a retired generation; its loaned pages remain readable from
// their original region until the last pin is released, at which point the
// old region is reclaimed.
func (s *Store) Rotate(layout region.Layout) (Generation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Generation{}, err
	}
	if err := layout.Validate(os.Getpagesize()); err != nil {
		return Generation{}, problem(Invalid, "%s", err)
	}
	oldGeneration := s.generation
	oldDirectory := s.directory
	oldMapping := s.mapping
	oldSummary := oldDirectory.Summary()

	id, err := s.root.NextGeneration()
	if err != nil {
		return Generation{}, err
	}
	mapping, generation, err := openGeneration(s.root.Dir(), id, layout)
	if err != nil {
		return Generation{}, err
	}

	// Switch the write path before any old loan drains so publishers can
	// continue at the new capacity and new readers join the current stream.
	s.mapping = mapping
	s.generation = generation
	s.directory = pagepool.New(layout.Slots)
	s.counters.Rotations++

	for _, entry := range oldDirectory.Entries() {
		s.channels.Evict(entry.Page.Channel)
	}
	if oldSummary.Pins == 0 {
		if err := oldMapping.Remove(); err != nil {
			s.events.Log(now, observe.Event{Kind: "cleanup_failed", Generation: oldGeneration.ID, Note: err.Error()})
		} else {
			s.counters.ReclaimedRings++
		}
		s.events.Log(now, observe.Event{Kind: "rotate", Generation: id, Sequence: s.next,
			Pages: oldSummary.Retained})
		return generation, nil
	}

	// Old pages are still borrowed: keep their region and directory alive and
	// route later returns to this generation's pin accounting.
	s.retired[oldGeneration.ID] = &ring{gen: oldGeneration, mapping: oldMapping, directory: oldDirectory}
	s.events.Log(now, observe.Event{
		Kind: "rotate", Generation: id, Sequence: s.next, Pages: oldSummary.Retained,
		Note: fmt.Sprintf("generation %d remains available for %d pinned page(s); it is reclaimed after its last loan returns",
			oldGeneration.ID, oldSummary.PinnedPages),
	})
	return generation, nil
}

func (s *Store) Prune(before uint64) (Pruned, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Pruned{}, err
	}
	if before == 0 || before > s.next {
		return Pruned{}, problem(Invalid, "prune frontier must be in 1..%d", s.next)
	}
	removed := s.directory.ForgetBefore(before)
	for _, page := range removed {
		s.channels.Evict(page.Channel)
	}
	s.counters.Pruned += uint64(len(removed))
	s.events.Log(now, observe.Event{Kind: "prune", Generation: s.generation.ID, Sequence: before, Pages: len(removed)})
	return Pruned{Before: before, Removed: removed}, nil
}

func (s *Store) Sync() (SyncResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return SyncResult{}, err
	}
	if err := s.mapping.Sync(); err != nil {
		return SyncResult{}, err
	}
	s.counters.Syncs++
	s.events.Log(now, observe.Event{Kind: "sync", Generation: s.generation.ID, Sequence: s.next - 1})
	return SyncResult{Generation: s.generation.ID, Through: s.next - 1}, nil
}
