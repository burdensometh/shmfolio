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
	Invalid       Code = "invalid"
	Pinned        Code = "pinned"
	NoSession     Code = "session_missing"
	NoLoan        Code = "loan_missing"
	ActiveSession Code = "session_active"
	Limit         Code = "limit"
	IO            Code = "io"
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
	Now           func() time.Time
	InstanceTag   string
}

func Defaults(root string) Config {
	return Config{
		Root: root, Layout: region.Layout{Slots: 16, SlotBytes: 4096},
		LeaseTTL: 30 * time.Second, SessionTTL: 2 * time.Minute,
		MaxSessions: 64, MaxLoans: 8, EventCapacity: 256, Now: time.Now,
	}
}

type Generation struct {
	ID       uint64          `json:"id"`
	Path     string          `json:"path"`
	Layout   region.Layout   `json:"layout"`
	Identity region.Identity `json:"identity"`
}

type Position struct {
	Session    string          `json:"session,omitempty"`
	Subscriber string          `json:"subscriber"`
	Start      uint64          `json:"start"`
	Next       uint64          `json:"next"`
	Delivered  uint64          `json:"delivered"`
	Acked      uint64          `json:"acked"`
	Loans      int             `json:"loans"`
	ExpiresNS  int64           `json:"expires_ns"`
	OpenedNS   int64           `json:"opened_ns"`
	Missing    uint64          `json:"missing"`
	Gaps       []SequenceRange `json:"gaps"`
}

// SequenceRange is an inclusive published sequence interval.
type SequenceRange struct {
	From    uint64 `json:"from"`
	Through uint64 `json:"through"`
}

// GapReport describes the pages a subscription cannot recover from the ring.
type GapReport struct {
	Subscriber string          `json:"subscriber"`
	Head       uint64          `json:"head"`
	Acked      uint64          `json:"acked"`
	Ranges     []SequenceRange `json:"ranges"`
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

// SubscriptionView is the durable progress of one named subscriber, whether
// or not it currently has an active session.
type SubscriptionView struct {
	Name         string          `json:"name"`
	Start        uint64          `json:"start"`
	Acked        uint64          `json:"acked"`
	Delivered    uint64          `json:"delivered"`
	OpenedNS     int64           `json:"opened_ns"`
	Active       bool            `json:"active"`
	MissingTotal uint64          `json:"missing_total"`
	Gaps         []SequenceRange `json:"gaps"`
}

type Status struct {
	Instance       string             `json:"instance"`
	StartedNS      int64              `json:"started_ns"`
	NowNS          int64              `json:"now_ns"`
	Generation     Generation         `json:"generation"`
	Pool           pagepool.Summary   `json:"pool"`
	NextSequence   uint64             `json:"next_sequence"`
	Sessions       []SessionView      `json:"sessions"`
	Subscriptions  []SubscriptionView `json:"subscriptions"`
	Counters       observe.Counters   `json:"counters"`
	PublishLatency observe.Latency    `json:"publish_latency"`
	BorrowLatency  observe.Latency    `json:"borrow_latency"`
	Channels       []observe.Channel  `json:"channels"`
	Limits         Limits             `json:"limits"`
}

type Limits struct {
	LeaseTTLNS      int64 `json:"lease_ttl_ns"`
	SessionTTLNS    int64 `json:"session_ttl_ns"`
	Sessions        int   `json:"sessions"`
	LoansPerSession int   `json:"loans_per_session"`
	PagesPerLoan    int   `json:"pages_per_loan"`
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
