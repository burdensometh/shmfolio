package observe

import (
	"cmp"
	"slices"
)

type ReaderPoint struct {
	Name        string `json:"name"`
	OpenedNS    int64  `json:"opened_ns"`
	Next        uint64 `json:"next"`
	Acked       uint64 `json:"acked"`
	Missing     uint64 `json:"missing"`
	PinnedPages int    `json:"pinned_pages"`
}

type Point struct {
	Instance   string        `json:"instance"`
	Generation uint64        `json:"generation"`
	TimeNS     int64         `json:"time_ns"`
	Next       uint64        `json:"next"`
	Oldest     uint64        `json:"oldest"`
	Retained   int           `json:"retained"`
	Counters   Counters      `json:"counters"`
	Readers    []ReaderPoint `json:"readers"`
}

type ReaderDelta struct {
	Name             string `json:"name"`
	OpenedNS         int64  `json:"opened_ns"`
	State            string `json:"state"`
	DeliveredAdvance uint64 `json:"cursor_advance"`
	AckedAdvance     uint64 `json:"acked_advance"`
	MissingAdvance   uint64 `json:"missing_advance"`
	BehindHead       uint64 `json:"behind_head"`
	PinnedPages      int    `json:"pinned_pages"`
}

type Interval struct {
	StartNS           int64         `json:"start_ns"`
	EndNS             int64         `json:"end_ns"`
	ElapsedNS         int64         `json:"elapsed_ns"`
	WriterChanged     bool          `json:"writer_changed"`
	GenerationChanged bool          `json:"generation_changed"`
	FromGeneration    uint64        `json:"from_generation"`
	ToGeneration      uint64        `json:"to_generation"`
	Head              uint64        `json:"next"`
	Oldest            uint64        `json:"oldest"`
	Retained          int           `json:"retained"`
	Pages             uint64        `json:"published_pages"`
	Samples           uint64        `json:"published_samples"`
	PayloadBytes      uint64        `json:"payload_bytes"`
	Blocked           uint64        `json:"blocked"`
	Replaced          uint64        `json:"replaced"`
	Pruned            uint64        `json:"pruned"`
	ExpiredLoans      uint64        `json:"expired_loans"`
	MissingPages      uint64        `json:"missing_pages"`
	PagesPerSecond    float64       `json:"pages_per_second"`
	Readers           []ReaderDelta `json:"readers"`
}

type readerKey struct {
	name   string
	opened int64
}

func progress(now, before uint64) uint64 {
	if now < before {
		return 0
	}
	return now - before
}

func Compare(before, after Point) Interval {
	report := Interval{
		StartNS: before.TimeNS, EndNS: after.TimeNS, ElapsedNS: max(0, after.TimeNS-before.TimeNS),
		WriterChanged: before.Instance != after.Instance, GenerationChanged: before.Generation != after.Generation,
		FromGeneration: before.Generation, ToGeneration: after.Generation, Head: after.Next, Oldest: after.Oldest,
		Retained: after.Retained, Readers: make([]ReaderDelta, 0, len(after.Readers)),
	}
	if report.WriterChanged {
		for _, reader := range before.Readers {
			report.Readers = append(report.Readers, ReaderDelta{Name: reader.Name, OpenedNS: reader.OpenedNS, State: "closed"})
		}
		before = Point{}
	}
	report.Pages = progress(after.Counters.Writes, before.Counters.Writes)
	report.Samples = progress(after.Counters.Samples, before.Counters.Samples)
	report.PayloadBytes = progress(after.Counters.PayloadBytes, before.Counters.PayloadBytes)
	report.Blocked = progress(after.Counters.Blocked, before.Counters.Blocked)
	report.Replaced = progress(after.Counters.Replaced, before.Counters.Replaced)
	report.Pruned = progress(after.Counters.Pruned, before.Counters.Pruned)
	report.ExpiredLoans = progress(after.Counters.ExpiredLoans, before.Counters.ExpiredLoans)
	report.MissingPages = progress(after.Counters.MissingPages, before.Counters.MissingPages)
	if !report.WriterChanged && report.ElapsedNS > 0 {
		report.PagesPerSecond = float64(report.Pages) * 1e9 / float64(report.ElapsedNS)
	}
	remaining := make(map[readerKey]ReaderPoint, len(before.Readers))
	for _, reader := range before.Readers {
		remaining[readerKey{reader.Name, reader.OpenedNS}] = reader
	}
	for _, reader := range after.Readers {
		key := readerKey{reader.Name, reader.OpenedNS}
		delta := ReaderDelta{Name: reader.Name, OpenedNS: reader.OpenedNS, State: "new",
			BehindHead: progress(after.Next, reader.Next), PinnedPages: reader.PinnedPages}
		if original, ok := remaining[key]; ok {
			delta.State = "active"
			delta.DeliveredAdvance = progress(reader.Next, original.Next)
			delta.AckedAdvance = progress(reader.Acked, original.Acked)
			delta.MissingAdvance = progress(reader.Missing, original.Missing)
			delete(remaining, key)
		}
		report.Readers = append(report.Readers, delta)
	}
	for _, reader := range remaining {
		report.Readers = append(report.Readers, ReaderDelta{Name: reader.Name, OpenedNS: reader.OpenedNS, State: "closed"})
	}
	slices.SortFunc(report.Readers, func(a, b ReaderDelta) int {
		if n := cmp.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		return cmp.Compare(a.OpenedNS, b.OpenedNS)
	})
	return report
}
