package producer

import (
	"errors"
	"slices"
	"time"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

// ring is one physical generation of the shared ring: its mapped backing file
// together with the logical directory that owns slot identities and loan pins.
//
// The store has exactly one active ring, the write target of Publish. A ring
// replaced by Rotate moves into the retired set. Retired rings stay mapped and
// on disk while any of their pages are on loan: every loan descriptor names
// the ring's original path and layout, so readers keep decoding the same
// immutable bytes. Once every pin of a retired ring is released, the writer
// closes the mapping and removes the backing file, reclaiming the old region.
type ring struct {
	gen       Generation
	mapping   *region.Mapping
	directory *pagepool.Directory
}

// directoryForGeneration routes a loan page's pin accounting to the directory
// of the generation that published it. The active generation owns the current
// ring; older generations are found in the retired set until reclaimed.
func (s *Store) directoryForGeneration(id uint64) *pagepool.Directory {
	if id == s.generation.ID {
		return s.directory
	}
	if r := s.retired[id]; r != nil {
		return r.directory
	}
	return nil
}

// retiredViews reports parked generations in ascending generation order.
func (s *Store) retiredViews() []RetiredRing {
	ids := make([]uint64, 0, len(s.retired))
	for id := range s.retired {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]RetiredRing, 0, len(ids))
	for _, id := range ids {
		r := s.retired[id]
		out = append(out, RetiredRing{
			Generation: r.gen.ID,
			Path:       r.gen.Path,
			Layout:     r.gen.Layout,
			Pool:       r.directory.Summary(),
		})
	}
	return out
}

// reclaimDrained closes and unlinks every retired ring whose loan pins have
// all been released. Callers must hold s.mu.
func (s *Store) reclaimDrained(now time.Time) {
	if s.closed {
		return
	}
	for id, r := range s.retired {
		summary := r.directory.Summary()
		if summary.Pins != 0 {
			continue
		}
		if err := r.mapping.Remove(); err != nil {
			s.events.Log(now, observe.Event{
				Kind: "cleanup_failed", Generation: id,
				Note: "retired ring reclamation: " + err.Error(),
			})
			continue
		}
		delete(s.retired, id)
		s.counters.ReclaimedRings++
		s.events.Log(now, observe.Event{
			Kind: "reclaim", Generation: id, Pages: summary.Retained,
			Note: "old region reclaimed after its last loan returned",
		})
	}
}

// closeRetired closes parked mappings at shutdown without unlinking files;
// backing regions remain available for explicit-path reads and archives.
func (s *Store) closeRetired() error {
	var result error
	for id, r := range s.retired {
		if err := r.mapping.Close(); err != nil {
			result = errors.Join(result, err)
		}
		delete(s.retired, id)
	}
	return result
}
