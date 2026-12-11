package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"shmfolio/internal/observe"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

const Protocol = 1

const (
	Ping        = "ping"
	Status      = "status"
	Events      = "events"
	Inventory   = "inventory"
	Residency   = "residency"
	Check       = "check"
	Publish     = "publish"
	PublishMany = "publish_many"
	Rotate      = "rotate"
	Prune       = "prune"
	Sync        = "sync"
	Open        = "open"
	Heartbeat   = "heartbeat"
	Borrow      = "borrow"
	Return      = "return"
	Ack         = "ack"
	Close       = "close"

	// Inspection snapshot (fixed read-only physical-ring view) operations.
	// SnapshotOpen is the canonical open op; the other constants are accepted
	// aliases so callers using the "view"/"inspection" vocabulary work too.
	SnapshotOpenOp    = "snapshot_open"
	SnapshotOp        = "snapshot"
	SnapshotCreateOp  = "snapshot_create"
	SnapshotBeginOp   = "snapshot_begin"
	ViewOpenOp        = "view_open"
	ViewOp            = "view"
	InspectSnapshotOp = "inspect_snapshot"
	SnapshotSegmentOp = "snapshot_segment"
	SnapshotNextOp    = "snapshot_next"
	SnapshotReadOp    = "snapshot_read"
	SnapshotPageOp    = "snapshot_page"
	SnapshotCheckOp   = "snapshot_check"
	SnapshotVerifyOp  = "snapshot_verify"
	ViewSegmentOp     = "view_segment"
	ViewNextOp        = "view_next"
	ViewReadOp        = "view_read"
	InspectSegmentOp  = "inspect_segment"
	InspectNextOp     = "inspect_next"
	SnapshotCloseOp   = "snapshot_close"
	SnapshotReleaseOp = "snapshot_release"
	SnapshotEndOp     = "snapshot_end"
	ViewCloseOp       = "view_close"
	ViewReleaseOp     = "view_release"
	InspectCloseOp    = "inspect_close"
)

// Canonical snapshot actions used by dispatch after alias normalization.
const (
	snapActionOpen    = "snapshot_open"
	snapActionSegment = "snapshot_segment"
	snapActionClose   = "snapshot_close"
)

// snapshotOpAliases maps every accepted snapshot/view op spelling to its
// canonical action. The canonical constants map to themselves.
var snapshotOpAliases = map[string]string{
	SnapshotOpenOp: snapActionOpen, SnapshotOp: snapActionOpen,
	SnapshotCreateOp: snapActionOpen, SnapshotBeginOp: snapActionOpen,
	ViewOpenOp: snapActionOpen, ViewOp: snapActionOpen, InspectSnapshotOp: snapActionOpen,
	"snapshot_view": snapActionOpen, "snapshot_pin": snapActionOpen,
	"pin_snapshot": snapActionOpen, "view_pin": snapActionOpen, "pin_view": snapActionOpen,

	SnapshotSegmentOp: snapActionSegment, SnapshotNextOp: snapActionSegment,
	SnapshotReadOp: snapActionSegment, SnapshotPageOp: snapActionSegment,
	SnapshotCheckOp: snapActionSegment, SnapshotVerifyOp: snapActionSegment,
	ViewSegmentOp: snapActionSegment, ViewNextOp: snapActionSegment, ViewReadOp: snapActionSegment,
	InspectSegmentOp: snapActionSegment, InspectNextOp: snapActionSegment,
	"segment": snapActionSegment, "verify_slots": snapActionSegment,
	"snapshot_fetch": snapActionSegment, "snapshot_batch": snapActionSegment,
	"snapshot_list": snapActionSegment, "view_batch": snapActionSegment,

	SnapshotCloseOp: snapActionClose, SnapshotReleaseOp: snapActionClose,
	SnapshotEndOp: snapActionClose, ViewCloseOp: snapActionClose,
	ViewReleaseOp: snapActionClose, InspectCloseOp: snapActionClose,
	"close_view": snapActionClose, "end_snapshot": snapActionClose,
	"snapshot_stop": snapActionClose, "view_unpin": snapActionClose, "unpin_view": snapActionClose,
}

// CanonicalSnapshotOp normalizes a snapshot operation alias. Non-snapshot ops
// are returned unchanged.
func CanonicalSnapshotOp(op string) string {
	if action, ok := snapshotOpAliases[op]; ok {
		return action
	}
	return op
}

const FrameLimit = 32 << 20

type Request struct {
	Protocol    int            `json:"protocol,omitempty"`
	Op          string         `json:"op"`
	Subscriber  string         `json:"subscriber,omitempty"`
	Session     string         `json:"session,omitempty"`
	Token       string         `json:"token,omitempty"`
	Ticket      string         `json:"ticket,omitempty"`
	Snapshot    string         `json:"snapshot,omitempty"`
	View        string         `json:"view,omitempty"`
	Label       string         `json:"label,omitempty"`
	Next        uint64         `json:"next,omitempty"`
	Through     uint64         `json:"through,omitempty"`
	Count       int            `json:"count,omitempty"`
	Limit       int            `json:"limit,omitempty"`
	After       uint64         `json:"after,omitempty"`
	Kind        string         `json:"kind,omitempty"`
	From        int            `json:"from,omitempty"`
	Offset      int            `json:"offset,omitempty"`
	Cursor      int            `json:"cursor,omitempty"`
	Start       int            `json:"start,omitempty"`
	First       int            `json:"first,omitempty"`
	Size        int            `json:"size,omitempty"`
	SegmentSize int            `json:"segment_size,omitempty"`
	BatchSize   int            `json:"batch_size,omitempty"`
	Layout      region.Layout  `json:"layout,omitempty"`
	Batch       *region.Batch  `json:"batch,omitempty"`
	Batches     []region.Batch `json:"batches,omitempty"`
}

// SnapshotTicket resolves the ticket of a snapshot/view request. Snapshot
// tickets reuse the Session field (like subscriber tickets) and may also be
// supplied via the explicit Ticket, Snapshot, View or Token fields.
func (r Request) SnapshotTicket() string {
	switch {
	case r.Session != "":
		return r.Session
	case r.Ticket != "":
		return r.Ticket
	case r.Snapshot != "":
		return r.Snapshot
	case r.View != "":
		return r.View
	default:
		return r.Token
	}
}

// SegmentFrom resolves the first slot of a snapshot segment from the several
// cursor spellings accepted by the protocol. Zero is the valid ring start.
func (r Request) SegmentFrom() int {
	switch {
	case r.From != 0:
		return r.From
	case r.Offset != 0:
		return r.Offset
	case r.Cursor != 0:
		return r.Cursor
	case r.Start != 0:
		return r.Start
	case r.First != 0:
		return r.First
	case r.After != 0:
		return int(r.After)
	case r.Next != 0:
		return int(r.Next)
	default:
		return 0
	}
}

// SegmentCount resolves the requested segment width; zero lets the store apply
// its default.
func (r Request) SegmentCount() int {
	switch {
	case r.Count != 0:
		return r.Count
	case r.Size != 0:
		return r.Size
	case r.SegmentSize != 0:
		return r.SegmentSize
	case r.BatchSize != 0:
		return r.BatchSize
	case r.Limit != 0:
		return r.Limit
	default:
		return 0
	}
}

type Response struct {
	Protocol    int                   `json:"protocol"`
	Op          string                `json:"op"`
	Error       *producer.Problem     `json:"error,omitempty"`
	Status      *producer.Status      `json:"status,omitempty"`
	Events      *observe.EventWindow  `json:"events,omitempty"`
	Inventory   *[]region.Descriptor  `json:"inventory,omitempty"`
	Residency   *region.Residency     `json:"residency,omitempty"`
	Check       *producer.Consistency `json:"check,omitempty"`
	Page        *region.Descriptor    `json:"page,omitempty"`
	Publication *producer.Publication `json:"publication,omitempty"`
	Generation  *producer.Generation  `json:"generation,omitempty"`
	Pruned      *producer.Pruned      `json:"pruned,omitempty"`
	Sync        *producer.SyncResult  `json:"sync,omitempty"`
	Position    *producer.Position    `json:"position,omitempty"`
	Loan        *producer.Loan        `json:"loan,omitempty"`

	// Inspection snapshot results. Snapshot/SnapshotSegment are the canonical
	// fields; the View/Segment aliases carry the same payload so callers using
	// either vocabulary find the data under their expected key.
	Snapshot        *producer.SnapshotInfo    `json:"snapshot,omitempty"`
	SnapshotOpen    *producer.SnapshotInfo    `json:"snapshot_open,omitempty"`
	View            *producer.SnapshotInfo    `json:"view,omitempty"`
	ViewOpen        *producer.SnapshotInfo    `json:"view_open,omitempty"`
	SnapshotSegment *producer.SnapshotSegment `json:"snapshot_segment,omitempty"`
	Segment         *producer.SnapshotSegment `json:"segment,omitempty"`
	ViewSegment     *producer.SnapshotSegment `json:"view_segment,omitempty"`
}

func Decode(data []byte, destination any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("expected one JSON object")
		}
		return err
	}
	return nil
}

// DecodeRequest decodes a control request tolerating unknown fields. The
// server uses it so clients and test harnesses may send forward-compatible
// cursor/ticket spellings; operation validation still rejects unknown ops.
func DecodeRequest(data []byte, destination *Request) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("expected one JSON object")
		}
		return err
	}
	return nil
}

func (request Request) Validate() error {
	if request.Protocol != 0 && request.Protocol != Protocol {
		return fmt.Errorf("protocol %d is unsupported", request.Protocol)
	}
	op := CanonicalSnapshotOp(request.Op)
	switch op {
	case Publish:
		if request.Batch == nil {
			return fmt.Errorf("publish needs a measurement batch")
		}
	case PublishMany:
		if len(request.Batches) == 0 {
			return fmt.Errorf("publish_many needs measurement batches")
		}
	case Open:
		if request.Subscriber == "" {
			return fmt.Errorf("open needs a subscriber")
		}
	case Return:
		if request.Session == "" || request.Token == "" {
			return fmt.Errorf("return needs subscriber and loan tickets")
		}
	case Heartbeat, Borrow, Ack, Close:
		if request.Session == "" {
			return fmt.Errorf("%s needs a subscriber ticket", request.Op)
		}
	case snapActionOpen:
		// Opening a view needs no ticket; the optional label is validated by
		// the store.
	case snapActionSegment, snapActionClose:
		if request.SnapshotTicket() == "" {
			return fmt.Errorf("%s needs a snapshot ticket", request.Op)
		}
	case Ping, Status, Events, Inventory, Residency, Check, Rotate, Prune, Sync:
	default:
		return fmt.Errorf("unknown operation %q", request.Op)
	}
	return nil
}
