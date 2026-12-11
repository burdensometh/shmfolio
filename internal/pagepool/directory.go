package pagepool

import (
	"errors"
	"fmt"
	"slices"

	"shmfolio/internal/region"
)

var ErrPinned = errors.New("all candidate slots are on loan")

type Entry struct {
	Page region.Descriptor `json:"page"`
	Pins int               `json:"pins"`
}

type Directory struct {
	slots      []Entry
	bySequence map[uint64]int
	order      []uint64
	hand       int
}

func New(slots int) *Directory {
	return &Directory{slots: make([]Entry, slots), bySequence: make(map[uint64]int, slots), order: make([]uint64, 0, slots)}
}

// Choose leaves allocation state untouched until the page is committed.
func (d *Directory) Choose() (int, error) {
	for i := 0; i < len(d.slots); i++ {
		n := (d.hand + i) % len(d.slots)
		if d.slots[n].Page.Sequence == 0 {
			return n, nil
		}
	}
	for _, seq := range d.order {
		n := d.bySequence[seq]
		if d.slots[n].Pins == 0 {
			return n, nil
		}
	}
	return 0, ErrPinned
}

// Reserve plans count slot indexes without mutating any directory state, so a
// multi-page group can decide up front whether every page has somewhere to
// land. It simulates the group committing page by page: empty slots are used
// first, then the oldest unpinned occupied slot is recycled; a slot recycled
// earlier in the same group re-enters the virtual order and can be recycled
// again. Pinned slots are always skipped, so their bytes stay stable for the
// whole group; the group returns ErrPinned only when every occupant is pinned.
func (d *Directory) Reserve(count int) ([]int, error) {
	if count <= 0 {
		return nil, fmt.Errorf("reservation must request at least one slot")
	}
	plan := make([]int, 0, count)
	occupied := make([]bool, len(d.slots))
	pins := make([]int, len(d.slots))
	for slot, entry := range d.slots {
		occupied[slot] = entry.Page.Sequence != 0
		pins[slot] = entry.Pins
	}
	// Active virtual occupants in eviction order, oldest first. A recycled
	// slot leaves the front of this list and re-enters at the back.
	order := make([]int, 0, len(d.slots)+count)
	for _, seq := range d.order {
		order = append(order, d.bySequence[seq])
	}
	hand := d.hand
	for page := 0; page < count; page++ {
		slot := -1
		// Match Directory.Choose: scan from the hand for an empty slot, then
		// take the oldest unpinned occupant.
		for i := 0; i < len(d.slots); i++ {
			n := (hand + i) % len(d.slots)
			if !occupied[n] {
				slot = n
				break
			}
		}
		if slot < 0 {
			// Match Directory.Choose: walk occupants oldest first, skipping
			// pinned slots, and recycle the first evictable one. Only when every
			// occupant is pinned does the group hit the hard barrier.
			for _, n := range order {
				if pins[n] != 0 {
					continue
				}
				slot = n
				break
			}
		}
		if slot < 0 {
			return nil, ErrPinned
		}
		plan = append(plan, slot)
		occupied[slot] = true
		if index := slices.Index(order, slot); index >= 0 {
			order = append(order[:index], order[index+1:]...)
		}
		order = append(order, slot)
		hand = (slot + 1) % len(d.slots)
	}
	return plan, nil
}

func (d *Directory) Install(page region.Descriptor) (region.Descriptor, error) {
	if page.Slot < 0 || page.Slot >= len(d.slots) || page.Sequence == 0 {
		return region.Descriptor{}, fmt.Errorf("invalid directory descriptor")
	}
	old := d.slots[page.Slot]
	if old.Pins != 0 {
		return region.Descriptor{}, fmt.Errorf("cannot replace slot %d with %d pins", page.Slot, old.Pins)
	}
	if len(d.order) != 0 && d.order[len(d.order)-1] >= page.Sequence {
		return region.Descriptor{}, fmt.Errorf("page %d does not advance directory", page.Sequence)
	}
	if old.Page.Sequence != 0 {
		d.removeOrder(old.Page.Sequence)
	}
	d.order = append(d.order, page.Sequence)
	d.bySequence[page.Sequence] = page.Slot
	d.slots[page.Slot] = Entry{Page: page}
	d.hand = (page.Slot + 1) % len(d.slots)
	return old.Page, nil
}

func (d *Directory) removeOrder(sequence uint64) {
	delete(d.bySequence, sequence)
	i, _ := slices.BinarySearch(d.order, sequence)
	d.order = slices.Delete(d.order, i, i+1)
}

func (d *Directory) Get(seq uint64) (Entry, bool) {
	i, ok := d.bySequence[seq]
	if !ok {
		return Entry{}, false
	}
	return d.slots[i], true
}

// EntryAt reports the entry currently occupying a physical slot. The entry is
// zero-valued for an empty slot.
func (d *Directory) EntryAt(slot int) (Entry, bool) {
	if slot < 0 || slot >= len(d.slots) {
		return Entry{}, false
	}
	return d.slots[slot], true
}

func (d *Directory) Loan(sequence uint64) (region.Descriptor, bool) {
	i, ok := d.bySequence[sequence]
	if !ok {
		return region.Descriptor{}, false
	}
	d.slots[i].Pins++
	return d.slots[i].Page, true
}

func (d *Directory) Return(sequence uint64) bool {
	i, ok := d.bySequence[sequence]
	if !ok || d.slots[i].Pins == 0 {
		return false
	}
	d.slots[i].Pins--
	return true
}

func (d *Directory) From(start uint64, limit int) []region.Descriptor {
	i, _ := slices.BinarySearch(d.order, start)
	n := min(len(d.order)-i, limit)
	pages := make([]region.Descriptor, 0, n)
	for _, seq := range d.order[i : i+n] {
		pages = append(pages, d.slots[d.bySequence[seq]].Page)
	}
	return pages
}

func (d *Directory) ForgetBefore(frontier uint64) []region.Descriptor {
	removed := make([]region.Descriptor, 0)
	keep := d.order[:0]
	for _, seq := range d.order {
		index := d.bySequence[seq]
		entry := d.slots[index]
		if seq >= frontier || entry.Pins != 0 {
			keep = append(keep, seq)
			continue
		}
		removed = append(removed, entry.Page)
		delete(d.bySequence, seq)
		d.slots[index] = Entry{}
	}
	d.order = keep
	return removed
}

type Summary struct {
	Capacity    int    `json:"capacity"`
	Retained    int    `json:"retained"`
	PinnedPages int    `json:"pinned_pages"`
	Pins        int    `json:"pins"`
	Oldest      uint64 `json:"oldest"`
	Newest      uint64 `json:"newest"`
}

func (d *Directory) Summary() Summary {
	out := Summary{Capacity: len(d.slots), Retained: len(d.order)}
	if len(d.order) != 0 {
		out.Oldest = d.order[0]
		out.Newest = d.order[len(d.order)-1]
	}
	for _, slot := range d.slots {
		if slot.Pins > 0 {
			out.PinnedPages++
			out.Pins += slot.Pins
		}
	}
	return out
}

func (d *Directory) Entries() []Entry {
	out := make([]Entry, 0, len(d.order))
	for _, seq := range d.order {
		out = append(out, d.slots[d.bySequence[seq]])
	}
	return out
}

func (d *Directory) Check() error {
	if len(d.bySequence) != len(d.order) || !slices.IsSorted(d.order) {
		return fmt.Errorf("directory order/index mismatch")
	}
	for slot, entry := range d.slots {
		seq := entry.Page.Sequence
		if seq == 0 {
			if entry.Pins != 0 {
				return fmt.Errorf("empty slot %d pinned", slot)
			}
			continue
		}
		index, ok := d.bySequence[seq]
		if !ok || index != slot || entry.Page.Slot != slot || entry.Pins < 0 {
			return fmt.Errorf("directory mismatch at %d", slot)
		}
	}
	return nil
}
