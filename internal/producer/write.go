package producer

import (
	"context"
	"errors"
	"os"
	"time"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

// publishOnce runs one non-blocking publication attempt. When every candidate
// slot is pinned it accounts the blocked attempt and returns Problem{Pinned}
// instead of waiting; fair queueing lives in PublishContext (and the variadic
// Publish entry point routes a single batch argument here).
func (s *Store) publishOnce(batch region.Batch) (region.Descriptor, error) {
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
	return s.commitPublishLocked(slot, batch, now)
}

// commitPublishLocked writes the batch into the chosen slot, installs the
// descriptor in the directory and updates sequence/counters/events. The
// caller must hold s.mu and must have validated the batch and sequence head.
// Slot selection (including the pin check) is performed by the caller or the
// queue pump; Install rejects a slot that still carries pins.
func (s *Store) commitPublishLocked(slot int, batch region.Batch, now time.Time) (region.Descriptor, error) {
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
		page, err := s.publishOnce(batch)
		if err != nil {
			out.Failure = AsProblem(err)
			break
		}
		out.Pages = append(out.Pages, page)
	}
	return out, nil
}

// PublishManyContext is the queue-aware variant: each batch joins the FIFO
// writer queue in request order. It keeps the committed-prefix contract: the
// first failure (including context cancellation) stops the prefix.
func (s *Store) PublishManyContext(ctx context.Context, batches []region.Batch) (Publication, error) {
	if len(batches) == 0 || len(batches) > MaxPublishPages {
		return Publication{}, problem(Invalid, "batch accepts 1..%d pages", MaxPublishPages)
	}
	out := Publication{Pages: make([]region.Descriptor, 0, len(batches))}
	for _, batch := range batches {
		page, err := s.PublishContext(ctx, batch)
		if err != nil {
			out.Failure = AsProblem(err)
			break
		}
		out.Pages = append(out.Pages, page)
	}
	return out, nil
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
	// Pruning empties unpinned slots; admit queued writers in FIFO order into
	// the newly empty positions.
	s.pumpWritersLocked(now)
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
