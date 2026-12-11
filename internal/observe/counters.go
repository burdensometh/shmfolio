package observe

import (
	"time"
)

var latencyBoundaries = [...]time.Duration{
	10 * time.Microsecond,
	50 * time.Microsecond,
	100 * time.Microsecond,
	500 * time.Microsecond,
	time.Millisecond,
	5 * time.Millisecond,
	20 * time.Millisecond,
	100 * time.Millisecond,
	time.Second,
}

type LatencyBucket struct {
	UpToNS int64  `json:"up_to_ns"`
	Count  uint64 `json:"count"`
}

type Latency struct {
	Count     uint64          `json:"count"`
	TotalNS   uint64          `json:"total_ns"`
	MaximumNS uint64          `json:"maximum_ns"`
	Buckets   []LatencyBucket `json:"buckets"`
	Above     uint64          `json:"above"`
}

type Histogram struct {
	count   uint64
	sum     uint64
	max     uint64
	buckets [len(latencyBoundaries)]uint64
	above   uint64
}

func (h *Histogram) Add(duration time.Duration) {
	ns := uint64(max(duration, 0))
	h.count++
	h.sum += ns
	h.max = max(h.max, ns)
	for i, upper := range latencyBoundaries {
		if duration <= upper {
			h.buckets[i]++
			return
		}
	}
	h.above++
}

func (h *Histogram) Snapshot() Latency {
	out := Latency{Count: h.count, TotalNS: h.sum, MaximumNS: h.max, Above: h.above,
		Buckets: make([]LatencyBucket, len(latencyBoundaries))}
	for i, upper := range latencyBoundaries {
		out.Buckets[i] = LatencyBucket{UpToNS: int64(upper), Count: h.buckets[i]}
	}
	return out
}

type Counters struct {
	Writes           uint64 `json:"writes"`
	Samples          uint64 `json:"samples"`
	PayloadBytes     uint64 `json:"payload_bytes"`
	Replaced         uint64 `json:"replaced"`
	Pruned           uint64 `json:"pruned"`
	Blocked          uint64 `json:"blocked"`
	Opened           uint64 `json:"opened"`
	Reconnected      uint64 `json:"reconnected"`
	ExpiredSessions  uint64 `json:"expired_sessions"`
	Closed           uint64 `json:"closed"`
	Loans            uint64 `json:"loans"`
	LoanPages        uint64 `json:"loan_pages"`
	Returns          uint64 `json:"returns"`
	ExpiredLoans     uint64 `json:"expired_loans"`
	EmptyReads       uint64 `json:"empty_reads"`
	MissingPages     uint64 `json:"missing_pages"`
	Acked            uint64 `json:"acked"`
	Rotations        uint64 `json:"rotations"`
	Syncs            uint64 `json:"syncs"`
	SnapshotsOpened  uint64 `json:"snapshots_opened"`
	SnapshotsClosed  uint64 `json:"snapshots_closed"`
	ExpiredSnapshots uint64 `json:"expired_snapshots"`
	SnapshotSegments uint64 `json:"snapshot_segments"`
	SnapshotSlots    uint64 `json:"snapshot_slots"`
}
