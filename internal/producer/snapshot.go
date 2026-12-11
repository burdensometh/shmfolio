package producer

import (
	"cmp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"shmfolio/internal/observe"
	"shmfolio/internal/region"
)

// DefaultSnapshotSegment is the segment width used when a segment request does
// not specify one. Segmentation only bounds how many frozen slots are verified
// per round trip; the view itself always covers the whole ring.
const DefaultSnapshotSegment = 16

// MaxSnapshotSegment bounds one segment so a single response stays within the
// control frame budget.
const MaxSnapshotSegment = region.MaxSlots

// snapshotEntry is the server-side fixed view. Its image is an independent copy
// of the active region captured under the store lock, so turnover by the writer
// (which takes the same lock for every publication) can never mutate it. The
// entry deliberately holds no directory pins and is not a subscriber session.
type snapshotEntry struct {
	ticket     string
	label      string
	opened     time.Time
	touched    time.Time
	expires    time.Time
	captured   time.Time
	instance   string
	generation Generation
	head       uint64
	image      []byte
}

func (e *snapshotEntry) info() SnapshotInfo {
	return SnapshotInfo{
		Ticket: e.ticket, Label: e.label, Instance: e.instance,
		Generation: e.generation.ID, Path: e.generation.Path, Layout: e.generation.Layout,
		TotalSlots: e.generation.Layout.Slots, Head: e.head,
		CapturedNS: e.captured.UnixNano(), ExpiresNS: e.expires.UnixNano(),
	}
}

func validSnapshotLabel(label string) bool {
	if len(label) > 80 || !utf8.ValidString(label) {
		return false
	}
	return strings.IndexFunc(label, func(r rune) bool { return r <= 32 || r == 127 }) < 0
}

// OpenSnapshot fixes a read-only view of every physical slot in the active
// generation at the current writer position. The writer keeps publishing
// normally afterwards: the view owns a private byte image and does not pin any
// directory slot, so slot replacement and rotation are unaffected. Opening a
// snapshot does not create a subscriber or consume session/loan quotas.
func (s *Store) OpenSnapshot() (SnapshotInfo, error) {
	return s.openSnapshot("")
}

// OpenSnapshotLabel is OpenSnapshot with an optional human-readable label that
// is echoed in status and segment responses.
func (s *Store) OpenSnapshotLabel(label string) (SnapshotInfo, error) {
	return s.openSnapshot(label)
}

func (s *Store) openSnapshot(label string) (SnapshotInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return SnapshotInfo{}, err
	}
	if label != "" && !validSnapshotLabel(label) {
		return SnapshotInfo{}, problem(Invalid, "snapshot label must have 1..80 visible bytes")
	}
	if len(s.snapshots) >= s.cfg.MaxSnapshots {
		return SnapshotInfo{}, problem(Limit, "inspection snapshot registry is full (%d)", s.cfg.MaxSnapshots)
	}
	// Copy while holding the store lock: every publication writes through
	// Publish on this same mutex, so the clone is one coherent ring instant.
	image := s.mapping.CopyBytes()
	if image == nil {
		return SnapshotInfo{}, problem(IO, "active region mapping is unavailable")
	}
	ticket, err := newToken()
	if err != nil {
		return SnapshotInfo{}, err
	}
	expires := now.Add(s.cfg.SnapshotTTL)
	entry := &snapshotEntry{
		ticket: ticket, label: label, opened: now, touched: now, expires: expires,
		captured: now, instance: s.instance, generation: s.generation, head: s.next, image: image,
	}
	s.snapshots[ticket] = entry
	s.counters.SnapshotsOpened++
	s.events.Log(now, observe.Event{
		Kind: "snapshot_open", Generation: s.generation.ID, Sequence: s.next,
		Pages: s.generation.Layout.Slots, Note: label,
	})
	return entry.info(), nil
}

// SnapshotSegment verifies the frozen slots [from, from+count) of one view and
// returns their metadata and checksum verdicts. Repeated segments against the
// same ticket always describe the same captured instant.
func (s *Store) SnapshotSegment(ticket string, from, count int) (SnapshotSegment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return SnapshotSegment{}, err
	}
	view := s.snapshots[ticket]
	if view == nil {
		return SnapshotSegment{}, problem(NoSnapshot, "inspection snapshot ticket expired or unknown")
	}
	total := view.generation.Layout.Slots
	slotBytes := view.generation.Layout.SlotBytes
	if from < 0 {
		return SnapshotSegment{}, problem(Invalid, "snapshot segment start must be >= 0")
	}
	if count < 0 {
		return SnapshotSegment{}, problem(Invalid, "snapshot segment count must be >= 0")
	}
	if count == 0 {
		count = DefaultSnapshotSegment
	}
	if count > MaxSnapshotSegment {
		return SnapshotSegment{}, problem(Invalid, "snapshot segment count accepts 1..%d", MaxSnapshotSegment)
	}
	if from > total {
		return SnapshotSegment{}, problem(Invalid, "snapshot segment start %d is outside %d slots", from, total)
	}
	end := min(from+count, total)

	view.touched = now
	view.expires = now.Add(s.cfg.SnapshotTTL)
	s.counters.SnapshotSegments++

	out := SnapshotSegment{
		Ticket: ticket, Label: view.label, Instance: view.instance,
		Generation: view.generation.ID, Path: view.generation.Path, Layout: view.generation.Layout,
		CapturedNS: view.captured.UnixNano(), ExpiresNS: view.expires.UnixNano(), Head: view.head,
		From: from, Count: count, Total: total, Slots: make([]SnapshotSlotResult, 0, end-from),
	}
	for slot := from; slot < end; slot++ {
		offset := int64(slot) * int64(slotBytes)
		raw := view.image[offset : offset+int64(slotBytes)]
		check := region.CheckSlot(raw)
		item := SnapshotSlotResult{Slot: slot, Offset: offset, State: check.State}
		if check.Sequence != 0 {
			item.Sequence = check.Sequence
		}
		if check.Header.Sequence != 0 {
			header := check.Header
			item.Metadata = &header
			item.Header = &header
			stored, actual, ok := check.ChecksumStored, check.ChecksumActual, check.ChecksumOK
			item.ChecksumStored = stored
			item.ChecksumActual = actual
			item.ChecksumOK = &ok
			item.Valid = ok
		}
		if check.Error != "" {
			item.Error = check.Error
		}
		out.Slots = append(out.Slots, item)
		switch check.State {
		case region.SlotPresent:
			out.Present++
			out.Checksum++
			out.Verified++
		case region.SlotEmpty:
			out.Empty++
		default:
			out.Invalid++
		}
	}
	out.Returned = len(out.Slots)
	out.Next = from + out.Returned
	out.Done = out.Next >= total
	s.counters.SnapshotSlots += uint64(out.Returned)
	return out, nil
}

// CloseSnapshot releases one inspection view: its frozen image is dropped and
// its ticket can no longer be used. It never touches directory pins, sessions
// or loans.
func (s *Store) CloseSnapshot(ticket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.locked()
	if err != nil {
		return err
	}
	view := s.snapshots[ticket]
	if view == nil {
		return problem(NoSnapshot, "inspection snapshot ticket expired, closed or unknown")
	}
	delete(s.snapshots, ticket)
	s.counters.SnapshotsClosed++
	s.events.Log(now, observe.Event{
		Kind: "snapshot_close", Generation: view.generation.ID, Sequence: view.head,
		Pages: view.generation.Layout.Slots, Note: view.label,
	})
	return nil
}

// SnapshotCount reports the number of live inspection views (test/ops helper).
func (s *Store) SnapshotCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.snapshots)
}

func (s *Store) snapshotStatusesLocked(now time.Time) []SnapshotStatus {
	out := make([]SnapshotStatus, 0, len(s.snapshots))
	for _, view := range s.snapshots {
		out = append(out, SnapshotStatus{
			Label: view.label, Generation: view.generation.ID,
			TotalSlots: view.generation.Layout.Slots, Head: view.head,
			ImageBytes: len(view.image), OpenedNS: view.opened.UnixNano(),
			LastSeenNS: view.touched.UnixNano(), ExpiresNS: view.expires.UnixNano(),
		})
	}
	// Stable order by open time then generation/head.
	slices.SortFunc(out, func(a, b SnapshotStatus) int {
		if n := cmp.Compare(a.OpenedNS, b.OpenedNS); n != 0 {
			return n
		}
		if n := cmp.Compare(a.Generation, b.Generation); n != 0 {
			return n
		}
		return cmp.Compare(a.Head, b.Head)
	})
	return out
}

// --- Alternative method names kept as thin aliases for callers that use the
// "view" / "inspection" vocabulary. Semantics are identical. ---

func (s *Store) CreateSnapshot() (SnapshotInfo, error) { return s.OpenSnapshot() }
func (s *Store) NewSnapshot() (SnapshotInfo, error)    { return s.OpenSnapshot() }
func (s *Store) OpenView() (SnapshotInfo, error)       { return s.OpenSnapshot() }
func (s *Store) OpenInspection() (SnapshotInfo, error) { return s.OpenSnapshot() }
func (s *Store) SnapshotView(ticket string, from, count int) (SnapshotSegment, error) {
	return s.SnapshotSegment(ticket, from, count)
}
func (s *Store) ReadSnapshot(ticket string, from, count int) (SnapshotSegment, error) {
	return s.SnapshotSegment(ticket, from, count)
}
func (s *Store) SnapshotPage(ticket string, from, count int) (SnapshotSegment, error) {
	return s.SnapshotSegment(ticket, from, count)
}
func (s *Store) ViewSegment(ticket string, from, count int) (SnapshotSegment, error) {
	return s.SnapshotSegment(ticket, from, count)
}
func (s *Store) CloseView(ticket string) error       { return s.CloseSnapshot(ticket) }
func (s *Store) ReleaseSnapshot(ticket string) error { return s.CloseSnapshot(ticket) }
func (s *Store) DeleteSnapshot(ticket string) error  { return s.CloseSnapshot(ticket) }
