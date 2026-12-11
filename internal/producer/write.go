package producer

import (
	"errors"
	"os"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

// PublishMany writes the whole group atomically: no page becomes visible
// until every page is written. A failure leaves the logical directory, the
// writer sequence frontier and every retained page exactly as they were, so
// the same group can be resubmitted once slots free up.
func (s *Store) PublishMany(batches []region.Batch) (Publication, error) {
	if len(batches) == 0 || len(batches) > MaxPublishPages {
		return Publication{}, problem(Invalid, "batch accepts 1..%d pages", MaxPublishPages)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return Publication{}, err
	}
	defer func() { s.publishLatency.Add(s.cfg.Now().Sub(now)) }()

	// Phase 1: validate every batch and the sequence range before touching
	// anything. A rejected group has no effect at all.
	for _, batch := range batches {
		if err := batch.Validate(s.generation.Layout); err != nil {
			return Publication{}, problem(Invalid, "%s", err)
		}
	}
	if uint64(len(batches))-1 > ^uint64(0)-s.next {
		return Publication{}, problem(Limit, "publication sequence exhausted")
	}

	// Phase 2: reserve every slot up front without mutating directory state.
	slots, err := s.directory.Reserve(len(batches))
	if errors.Is(err, pagepool.ErrPinned) {
		s.counters.Blocked++
		s.events.Log(now, observe.Event{Kind: "blocked", Generation: s.generation.ID,
			Channel: batches[0].Channel})
		return Publication{}, problem(Pinned, "no writable slot for %d-page group", len(batches))
	}
	if err != nil {
		return Publication{}, err
	}

	// Phase 3: write the physical pages. Snapshot every retained slot that is
	// about to be overwritten, so the bytes can be restored on abort. The
	// directory and the sequence frontier are still untouched, so readers
	// cannot observe the group through the logical path meanwhile.
	type staged struct {
		page     region.Descriptor
		snapshot []byte
	}
	stagedPages := make([]staged, 0, len(batches))
	rollback := func(cause error) error {
		for i := len(stagedPages) - 1; i >= 0; i-- {
			if stagedPages[i].snapshot == nil {
				continue
			}
			if restoreErr := s.mapping.Restore(stagedPages[i].page.Slot, stagedPages[i].snapshot); restoreErr != nil {
				return errors.Join(cause, restoreErr)
			}
		}
		return cause
	}
	sequence := s.next
	for i, batch := range batches {
		slot := slots[i]
		var snapshot []byte
		if old, ok := s.directory.EntryAt(slot); ok && old.Page.Sequence != 0 {
			snapshot, err = s.mapping.Snapshot(slot)
			if err != nil {
				return Publication{}, err
			}
		}
		page, writeErr := s.mapping.Publish(slot, s.generation.ID, sequence, now.UnixNano(), batch)
		if writeErr != nil {
			stagedPages = append(stagedPages, staged{page: region.Descriptor{Slot: slot}, snapshot: snapshot})
			return Publication{}, rollback(writeErr)
		}
		stagedPages = append(stagedPages, staged{page: page, snapshot: snapshot})
		sequence++
		if s.faultAfter != nil {
			if fault := s.faultAfter(i + 1); fault != nil {
				return Publication{}, rollback(fault)
			}
		}
	}

	// Phase 4: commit. The directory is the visibility boundary; installing the
	// pages in sequence order publishes the group as one contiguous range.
	pages := make([]region.Descriptor, 0, len(stagedPages))
	for _, item := range stagedPages {
		replaced, installErr := s.directory.Install(item.page)
		if installErr != nil {
			return Publication{}, rollback(installErr)
		}
		if replaced.Sequence != 0 {
			s.counters.Replaced++
			s.channels.Evict(replaced.Channel)
			s.events.Log(now, observe.Event{Kind: "evict", Generation: replaced.Generation,
				Sequence: replaced.Sequence, Channel: replaced.Channel})
		}
		s.counters.Writes++
		s.counters.Samples += uint64(item.page.Count)
		s.counters.PayloadBytes += uint64(item.page.PayloadBytes)
		s.channels.Record(item.page.Channel, item.page.Sequence, item.page.Count,
			item.page.PayloadBytes, item.page.MinSampleNS, item.page.MaxSampleNS)
		s.events.Log(now, observe.Event{Kind: "publish", Generation: item.page.Generation,
			Sequence: item.page.Sequence, Channel: item.page.Channel, Pages: 1})
		pages = append(pages, item.page)
	}
	s.next = sequence
	return Publication{Pages: pages}, nil
}

// Publish publishes a single page through the same atomic group path as
// PublishMany.
func (s *Store) Publish(batch region.Batch) (region.Descriptor, error) {
	out, err := s.PublishMany([]region.Batch{batch})
	if err != nil {
		return region.Descriptor{}, err
	}
	return out.Pages[0], nil
}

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
	summary := s.directory.Summary()
	if summary.Pins != 0 {
		return Generation{}, problem(Pinned, "rotation waits for %d pins", summary.Pins)
	}
	id, err := s.root.NextGeneration()
	if err != nil {
		return Generation{}, err
	}
	mapping, generation, err := openGeneration(s.root.Dir(), id, layout)
	if err != nil {
		return Generation{}, err
	}
	old := s.mapping
	for _, entry := range s.directory.Entries() {
		s.channels.Evict(entry.Page.Channel)
	}
	s.mapping = mapping
	s.generation = generation
	s.directory = pagepool.New(layout.Slots)
	s.counters.Rotations++
	s.events.Log(now, observe.Event{Kind: "rotate", Generation: id, Sequence: s.next, Pages: summary.Retained})
	if err := old.Remove(); err != nil {
		s.events.Log(now, observe.Event{Kind: "cleanup_failed", Generation: id - 1, Note: err.Error()})
	}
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
