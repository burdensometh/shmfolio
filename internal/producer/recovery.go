package producer

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"

	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

// stateName is a small durable sidecar recording the geometry, sequence
// frontier and known gaps of the active generation. It lets a restarted writer
// adopt its existing ring instead of starting over, and it guarantees that an
// assigned sequence is never reissued even when the newest slot was torn by an
// interrupted write.
const stateName = ".writer.state"

const stateVersion = 1

type diskState struct {
	Version         int           `json:"version"`
	Generation      uint64        `json:"generation"`
	Layout          region.Layout `json:"layout"`
	GenerationStart uint64        `json:"generation_start"`
	NextSequence    uint64        `json:"next_sequence"`
	SyncedThrough   uint64        `json:"synced_through"`
	PrunedThrough   uint64        `json:"pruned_through"`
	Gaps            []Gap         `json:"gaps,omitempty"`
}

func readState(dir string) (diskState, bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, stateName))
	if errors.Is(err, os.ErrNotExist) {
		return diskState{}, false, nil
	}
	if err != nil {
		return diskState{}, false, err
	}
	var state diskState
	if err := json.Unmarshal(data, &state); err != nil {
		// A half-written or damaged sidecar must not keep the service down.
		// The ring itself carries every valid page and its sequence, so the
		// caller can rebuild the frontier by scanning it.
		return diskState{}, false, nil
	}
	if state.Version != stateVersion || state.Generation == 0 {
		return diskState{}, false, nil
	}
	return state, true, nil
}

// writeState replaces the sidecar atomically. durable forces the file and the
// directory entry to stable storage; a normal publish skips that because an
// interrupted process leaves the page cache intact for its successor.
func writeState(dir string, state diskState, durable bool) error {
	state.Version = stateVersion
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	temp := filepath.Join(dir, stateName+".tmp")
	file, err := os.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		return errors.Join(err, file.Close(), os.Remove(temp))
	}
	if durable {
		if err := file.Sync(); err != nil {
			return errors.Join(err, file.Close(), os.Remove(temp))
		}
	}
	if err := file.Close(); err != nil {
		return errors.Join(err, os.Remove(temp))
	}
	if err := os.Rename(temp, filepath.Join(dir, stateName)); err != nil {
		return errors.Join(err, os.Remove(temp))
	}
	if durable {
		return syncDir(dir)
	}
	return nil
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

func generationPath(dir string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("region-%020d.shm", gen))
}

func fileBytes(path string) (int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// chooseLayout picks a layout whose byte size matches an existing region file.
// The persisted layout wins when several candidates fit.
func chooseLayout(size int64, candidates ...region.Layout) (region.Layout, bool) {
	for _, layout := range candidates {
		if int64(layout.Bytes()) == size && layout.Validate(os.Getpagesize()) == nil {
			return layout, true
		}
	}
	return region.Layout{}, false
}

// inferLayout derives a layout from a region file size. It tries the slot
// widths a writer is likely to have used: the configured width, the OS page
// and the default. This lets recovery read a stale generation whose geometry
// was not the one just requested.
func inferLayout(size int64, pageBytes ...int) (region.Layout, bool) {
	osPage := os.Getpagesize()
	widths := append([]int{osPage}, pageBytes...)
	seen := make(map[int]bool, len(widths))
	for _, width := range widths {
		if width < osPage || width > region.MaxSlotBytes || width%osPage != 0 || seen[width] {
			continue
		}
		seen[width] = true
		if size%int64(width) != 0 {
			continue
		}
		slots := int(size / int64(width))
		layout := region.Layout{Slots: slots, SlotBytes: width}
		if layout.Validate(osPage) == nil {
			return layout, true
		}
	}
	return region.Layout{}, false
}

// recoveredSlot is one physical slot examined during startup.
type recoveredSlot struct {
	descriptor region.Descriptor
	sequence   uint64
	damaged    bool
	reason     string
}

// scanGeneration reads every slot of an adopted region. Valid pages become
// candidates for the logical directory; a slot whose bytes cannot be verified
// keeps the sequence it declares so that position is reported as a gap and is
// never reused.
func scanGeneration(mapping *region.Mapping, generation uint64) []recoveredSlot {
	layout := mapping.Layout()
	var slots []recoveredSlot
	for index := 0; index < layout.Slots; index++ {
		probe, err := mapping.Probe(index)
		if err != nil {
			continue
		}
		if probe.Publication != 0 {
			page, readErr := mapping.Read(index, probe.Publication, false)
			if readErr == nil && page.Descriptor.Generation == generation {
				slots = append(slots, recoveredSlot{descriptor: page.Descriptor, sequence: page.Descriptor.Sequence})
				continue
			}
			sequence := probe.Sequence
			if sequence == 0 {
				sequence = probe.Publication
			}
			if sequence != 0 {
				slots = append(slots, recoveredSlot{sequence: sequence, damaged: true, reason: "damaged"})
			}
			continue
		}
		// The publication word is zero: either the slot was never used or a
		// write cleared the word and was interrupted before committing. A
		// signed header for this generation reserves its sequence as torn.
		if probe.Signed && probe.Generation == generation && probe.Sequence != 0 {
			slots = append(slots, recoveredSlot{sequence: probe.Sequence, damaged: true, reason: "torn"})
		}
	}
	return slots
}

// maxGaps bounds the durable gap history. Ring-overwritten positions are also
// reported as `missing` by a normal borrow, so only a generous window of the
// most recent damage needs to survive on disk.
const maxGaps = 8192

func (s *Store) stateSnapshot() diskState {
	return diskState{
		Generation:      s.generation.ID,
		Layout:          s.generation.Layout,
		GenerationStart: s.generationStart,
		NextSequence:    s.next,
		SyncedThrough:   s.syncedThrough,
		PrunedThrough:   s.prunedThrough,
		Gaps:            boundGaps(slices.Clone(s.gaps)),
	}
}

// boundGaps keeps the newest spans when the history exceeds maxGaps.
func boundGaps(gaps []Gap) []Gap {
	if len(gaps) <= maxGaps {
		return gaps
	}
	return gaps[len(gaps)-maxGaps:]
}

func (s *Store) persistState(durable bool) error {
	return writeState(s.root.Dir(), s.stateSnapshot(), durable)
}

// Gap is a contiguous run of assigned sequences that could not be delivered
// because its bytes were damaged, torn by an interruption, or absent.
type Gap struct {
	First   uint64 `json:"first"`
	Through uint64 `json:"through"`
	Count   uint64 `json:"count"`
	Reason  string `json:"reason"`
}

type Recovery struct {
	Adopted         bool   `json:"adopted"`
	Generation      uint64 `json:"generation"`
	Recovered       int    `json:"recovered"`
	Damaged         int    `json:"damaged"`
	NextSequence    uint64 `json:"next_sequence"`
	SyncedThrough   uint64 `json:"synced_through"`
	GenerationStart uint64 `json:"generation_start"`
	Gaps            []Gap  `json:"gaps"`
}

// mergeGaps folds two gap lists into a sorted, non-overlapping list. Spans that
// overlap keep their earliest start and latest end.
func mergeGaps(lists ...[]Gap) []Gap {
	all := make([]Gap, 0)
	for _, list := range lists {
		all = append(all, list...)
	}
	slices.SortFunc(all, func(a, b Gap) int {
		switch {
		case a.First < b.First:
			return -1
		case a.First > b.First:
			return 1
		}
		return 0
	})
	out := make([]Gap, 0, len(all))
	for _, gap := range all {
		if n := len(out); n != 0 && gap.First <= out[n-1].Through {
			if gap.Through > out[n-1].Through {
				out[n-1].Through = gap.Through
			}
			out[n-1].Count = out[n-1].Through - out[n-1].First + 1
			continue
		}
		out = append(out, gap)
	}
	return out
}

// recoverGeneration adopts an existing region. It reopens the mapping, builds
// the logical directory of still-valid pages, and derives the frontier to
// continue from together with the positions that could not be recovered.
//
// Only a page whose publication word, header and payload checksum verify is
// retained. Every other assigned sequence inside the retained window is
// recorded as a gap so a new reader can tell exactly which positions are
// missing rather than silently reading past them.
func recoverGeneration(dir string, gen uint64, layout region.Layout, state diskState) (*region.Mapping, Generation, *pagepool.Directory, *Recovery, error) {
	mapping, err := region.OpenWritable(generationPath(dir, gen), layout)
	if err != nil {
		return nil, Generation{}, nil, nil, err
	}
	identity, err := mapping.Identity()
	if err != nil {
		return nil, Generation{}, nil, nil, errors.Join(err, mapping.Close())
	}
	generation := Generation{ID: gen, Path: mapping.Path(), Layout: layout, Identity: identity}
	found := scanGeneration(mapping, gen)
	slices.SortStableFunc(found, func(a, b recoveredSlot) int {
		switch {
		case a.sequence < b.sequence:
			return -1
		case a.sequence > b.sequence:
			return 1
		}
		return 0
	})

	directory := pagepool.New(layout.Slots)
	recovery := &Recovery{Adopted: true, Generation: gen, SyncedThrough: state.SyncedThrough}
	reasons := make(map[uint64]string)
	seen := make(map[uint64]struct{}, len(found))
	var newest uint64
	first := max(state.GenerationStart, state.PrunedThrough+1)
	for _, slot := range found {
		if slot.sequence == 0 {
			continue
		}
		if slot.sequence < first {
			// Sequence numbers are never reused, so a position below the start
			// of this generation cannot belong to it.
			continue
		}
		if slot.damaged {
			if _, ok := seen[slot.sequence]; !ok {
				reasons[slot.sequence] = slot.reason
				seen[slot.sequence] = struct{}{}
			}
			continue
		}
		if _, duplicate := seen[slot.sequence]; duplicate {
			// A second copy of an already recovered sequence cannot be trusted
			// as its own page; the first copy already represents the position.
			if _, held := directory.Get(slot.sequence); !held {
				reasons[slot.sequence] = "duplicated"
			}
			continue
		}
		if err := directory.Recover(slot.descriptor); err != nil {
			reasons[slot.sequence] = "damaged"
			continue
		}
		seen[slot.sequence] = struct{}{}
		newest = max(newest, slot.sequence)
		recovery.Recovered++
	}
	recovery.Damaged = len(reasons)

	next := max(state.NextSequence, newest+1)
	for sequence := range reasons {
		next = max(next, sequence+1)
	}
	if next < first {
		next = first
	}

	// Build the gap list. Three sources of absence are distinguished:
	//   - damaged, torn or duplicated pages, which keep their sequence and are
	//     real holes in the stream;
	//   - interior holes between retained pages, where an assignment was
	//     overwritten by the ring before recovery;
	//   - the tail between the newest retained page and the recorded frontier,
	//     which was assigned but never committed.
	// Positions older than the oldest retained page were simply overwritten by
	// the ring, so they are left to a normal borrow's `missing` accounting.
	// Positions pruned on purpose are excluded.
	var gaps []Gap
	damagedSequences := make([]uint64, 0, len(reasons))
	for sequence, reason := range reasons {
		if sequence < first || sequence <= state.PrunedThrough {
			continue
		}
		damagedSequences = append(damagedSequences, sequence)
		gaps = append(gaps, Gap{First: sequence, Through: sequence, Count: 1, Reason: reason})
	}
	slices.Sort(damagedSequences)

	// The retained window is dense except where a slot was damaged or a position
	// was overwritten; only the tail can be long. Record each uncovered run as
	// one or more spans without expanding it position by position.
	entries := directory.Entries()
	runs := make([][2]uint64, 0, len(entries))
	for i := 1; i < len(entries); i++ {
		runs = append(runs, [2]uint64{entries[i-1].Page.Sequence + 1, entries[i].Page.Sequence - 1})
	}
	if len(entries) != 0 {
		tail := max(entries[len(entries)-1].Page.Sequence+1, first)
		runs = append(runs, [2]uint64{tail, next - 1})
	}
	for _, run := range runs {
		low := max(run[0], first, state.PrunedThrough+1)
		high := run[1]
		if low > high {
			continue
		}
		gaps = append(gaps, missingSpans(low, high, damagedSequences)...)
	}
	gaps = mergeGaps(state.Gaps, gaps)

	recovery.NextSequence = next
	recovery.GenerationStart = first
	recovery.Gaps = gaps
	return mapping, generation, directory, recovery, nil
}

// missingSpans splits [low, high] around already-classified damaged sequences
// and returns the remaining runs as "missing" spans.
func missingSpans(low, high uint64, damaged []uint64) []Gap {
	var out []Gap
	cursor := low
	i := sort.Search(len(damaged), func(i int) bool { return damaged[i] >= cursor })
	for i < len(damaged) && damaged[i] <= high {
		d := damaged[i]
		if d > cursor {
			out = append(out, Gap{First: cursor, Through: d - 1, Count: d - cursor, Reason: "missing"})
		}
		cursor = d + 1
		i++
	}
	if cursor <= high {
		out = append(out, Gap{First: cursor, Through: high, Count: high - cursor + 1, Reason: "missing"})
	}
	return out
}
