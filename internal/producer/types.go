package producer

import (
	"errors"
	"fmt"
	"time"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

type Code string

const (
	Invalid    Code = "invalid"
	Pinned     Code = "pinned"
	NoSession  Code = "session_missing"
	NoLoan     Code = "loan_missing"
	NoSnapshot Code = "snapshot_missing"
	Limit      Code = "limit"
	IO         Code = "io"
)

type Problem struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func (p *Problem) Error() string {
	return string(p.Code) + ": " + p.Message
}

func problem(code Code, format string, args ...any) error {
	return &Problem{Code: code, Message: fmt.Sprintf(format, args...)}
}

func AsProblem(err error) *Problem {
	var p *Problem
	if errors.As(err, &p) {
		return p
	}
	return &Problem{Code: IO, Message: err.Error()}
}

type Config struct {
	Root          string
	Layout        region.Layout
	LeaseTTL      time.Duration
	SessionTTL    time.Duration
	MaxSessions   int
	MaxLoans      int
	EventCapacity int
	SnapshotTTL   time.Duration
	MaxSnapshots  int
	Now           func() time.Time
	InstanceTag   string

	// Alternative spellings of the snapshot limits, normalized by New.
	ViewTTL        time.Duration
	MaxViews       int
	InspectionTTL  time.Duration
	MaxInspections int
}

func Defaults(root string) Config {
	return Config{
		Root: root, Layout: region.Layout{Slots: 16, SlotBytes: 4096},
		LeaseTTL: 30 * time.Second, SessionTTL: 2 * time.Minute,
		MaxSessions: 64, MaxLoans: 8, EventCapacity: 256,
		SnapshotTTL: 2 * time.Minute, MaxSnapshots: 16,
		Now: time.Now,
	}
}

type Generation struct {
	ID       uint64          `json:"id"`
	Path     string          `json:"path"`
	Layout   region.Layout   `json:"layout"`
	Identity region.Identity `json:"identity"`
}

type Position struct {
	Session    string `json:"session,omitempty"`
	Subscriber string `json:"subscriber"`
	Next       uint64 `json:"next"`
	Delivered  uint64 `json:"delivered"`
	Acked      uint64 `json:"acked"`
	Loans      int    `json:"loans"`
	ExpiresNS  int64  `json:"expires_ns"`
	OpenedNS   int64  `json:"opened_ns"`
	Missing    uint64 `json:"missing"`
}

type Loan struct {
	Token     string              `json:"token,omitempty"`
	Position  Position            `json:"position"`
	Pages     []region.Descriptor `json:"pages"`
	Missing   uint64              `json:"missing"`
	Latest    uint64              `json:"latest"`
	Oldest    uint64              `json:"oldest"`
	ExpiresNS int64               `json:"expires_ns,omitempty"`
}

type SessionView struct {
	Position
	PinnedPages int    `json:"pinned_pages"`
	OldestLoan  uint64 `json:"oldest_loan,omitempty"`
	NewestLoan  uint64 `json:"newest_loan,omitempty"`
	LastSeenNS  int64  `json:"last_seen_ns"`
}

type Status struct {
	Instance       string            `json:"instance"`
	StartedNS      int64             `json:"started_ns"`
	NowNS          int64             `json:"now_ns"`
	Generation     Generation        `json:"generation"`
	Pool           pagepool.Summary  `json:"pool"`
	NextSequence   uint64            `json:"next_sequence"`
	Sessions       []SessionView     `json:"sessions"`
	Snapshots      []SnapshotStatus  `json:"snapshots"`
	Counters       observe.Counters  `json:"counters"`
	PublishLatency observe.Latency   `json:"publish_latency"`
	BorrowLatency  observe.Latency   `json:"borrow_latency"`
	Channels       []observe.Channel `json:"channels"`
	Limits         Limits            `json:"limits"`
}

type Limits struct {
	LeaseTTLNS      int64 `json:"lease_ttl_ns"`
	SessionTTLNS    int64 `json:"session_ttl_ns"`
	Sessions        int   `json:"sessions"`
	LoansPerSession int   `json:"loans_per_session"`
	PagesPerLoan    int   `json:"pages_per_loan"`
	SnapshotTTLNS   int64 `json:"snapshot_ttl_ns"`
	Snapshots       int   `json:"snapshots"`
}

// SnapshotInfo is the fixed read-only inspection view returned when a snapshot
// is opened. The view owns an immutable copy of every physical slot captured at
// the opening instant; it neither pins directory slots nor consumes a subscriber
// session or loan quota.
type SnapshotInfo struct {
	Ticket     string        `json:"ticket"`
	Label      string        `json:"label,omitempty"`
	Instance   string        `json:"instance"`
	Generation uint64        `json:"generation"`
	Path       string        `json:"path"`
	Layout     region.Layout `json:"layout"`
	TotalSlots int           `json:"total_slots"`
	Head       uint64        `json:"head"`
	CapturedNS int64         `json:"captured_ns"`
	ExpiresNS  int64         `json:"expires_ns"`
}

// SnapshotSlotResult is the metadata and checksum verdict for one frozen slot.
type SnapshotSlotResult struct {
	Slot           int            `json:"slot"`
	Offset         int64          `json:"offset"`
	State          string         `json:"state"`
	Sequence       uint64         `json:"sequence,omitempty"`
	Metadata       *region.Header `json:"metadata,omitempty"`
	Header         *region.Header `json:"header,omitempty"`
	ChecksumStored uint32         `json:"checksum_stored,omitempty"`
	ChecksumActual uint32         `json:"checksum_actual,omitempty"`
	ChecksumOK     *bool          `json:"checksum_ok,omitempty"`
	Valid          bool           `json:"valid,omitempty"`
	Error          string         `json:"error,omitempty"`
}

// SnapshotSegment is one paginated slice of a fixed snapshot view. Every segment
// is verified against the same frozen image, so segments taken at different
// wall-clock times describe one and the same ring instant.
type SnapshotSegment struct {
	Ticket     string               `json:"ticket"`
	Label      string               `json:"label,omitempty"`
	Instance   string               `json:"instance"`
	Generation uint64               `json:"generation"`
	Path       string               `json:"path"`
	Layout     region.Layout        `json:"layout"`
	CapturedNS int64                `json:"captured_ns"`
	ExpiresNS  int64                `json:"expires_ns"`
	Head       uint64               `json:"head"`
	From       int                  `json:"from"`
	Count      int                  `json:"count"`
	Returned   int                  `json:"returned"`
	Next       int                  `json:"next"`
	Total      int                  `json:"total"`
	Done       bool                 `json:"done"`
	Present    int                  `json:"present"`
	Empty      int                  `json:"empty"`
	Invalid    int                  `json:"invalid"`
	Checksum   int                  `json:"checksum_valid"`
	Verified   int                  `json:"verified"`
	Slots      []SnapshotSlotResult `json:"slots"`
}

// SnapshotStatus is the non-secret registry view of an open inspection snapshot.
type SnapshotStatus struct {
	Label      string `json:"label,omitempty"`
	Generation uint64 `json:"generation"`
	TotalSlots int    `json:"total_slots"`
	Head       uint64 `json:"head"`
	ImageBytes int    `json:"image_bytes"`
	OpenedNS   int64  `json:"opened_ns"`
	LastSeenNS int64  `json:"last_seen_ns"`
	ExpiresNS  int64  `json:"expires_ns"`
}

type Publication struct {
	Pages   []region.Descriptor `json:"pages"`
	Failure *Problem            `json:"failure,omitempty"`
}

type Pruned struct {
	Before  uint64              `json:"before"`
	Removed []region.Descriptor `json:"removed"`
}

type SyncResult struct {
	Generation uint64 `json:"generation"`
	Through    uint64 `json:"through"`
}
