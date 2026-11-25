package reader

import (
	"fmt"
	"slices"

	"shmfolio/internal/region"
)

// Receipt identifies the source instance separately from its region generation.
// A source may advance the generation without changing its sequence stream.
type Receipt struct {
	Source     string `json:"source"`
	Generation uint64 `json:"generation"`
	Sequence   uint64 `json:"sequence"`
	Checksum   uint32 `json:"checksum"`
}

func PageReceipt(source string, page region.Page) Receipt {
	return Receipt{
		Source: source, Generation: page.Descriptor.Generation,
		Sequence: page.Descriptor.Sequence, Checksum: page.Descriptor.Checksum,
	}
}

func ValidatePage(page region.Page) error {
	desc := page.Descriptor
	if desc.Format != region.Version || desc.Generation == 0 || desc.Sequence == 0 {
		return fmt.Errorf("page has an unsupported format or missing identity")
	}
	if len(page.Samples) != int(desc.Count) {
		return fmt.Errorf("page %d declares %d samples, got %d", desc.Sequence, desc.Count, len(page.Samples))
	}
	batch := region.Batch{Channel: desc.Channel, Samples: page.Samples}
	if err := batch.Validate(desc.Layout); err != nil {
		return err
	}
	if desc.PayloadBytes != uint32(len(desc.Channel)+len(page.Samples)*region.RecordBytes) {
		return fmt.Errorf("page %d payload geometry disagrees with its sample count", desc.Sequence)
	}
	low, high := bounds(page.Samples)
	if low != desc.MinSampleNS || high != desc.MaxSampleNS {
		return fmt.Errorf("page %d time bounds do not describe samples", desc.Sequence)
	}
	n, err := desc.Layout.Offset(desc.Slot)
	if err != nil || n != desc.Offset {
		return fmt.Errorf("page %d physical offset disagrees with its descriptor", desc.Sequence)
	}
	return nil
}

func bounds(samples []region.Sample) (int64, int64) {
	lo, hi := samples[0].TimeNS, samples[0].TimeNS
	for _, sample := range samples[1:] {
		lo = min(lo, sample.TimeNS)
		hi = max(hi, sample.TimeNS)
	}
	return lo, hi
}

type TimeRange struct {
	FromNS    int64 `json:"from_ns"`
	ThroughNS int64 `json:"through_ns"`
}

func (t TimeRange) Validate() error {
	if t.FromNS < 0 || t.ThroughNS < t.FromNS {
		return fmt.Errorf("invalid measurement time range")
	}
	return nil
}

func (t TimeRange) Overlaps(low, high int64) bool {
	return t.FromNS <= high && low <= t.ThroughNS
}

func (t TimeRange) Contains(ns int64) bool {
	return t.FromNS <= ns && ns <= t.ThroughNS
}

type Selection struct {
	Channel string
	Time    TimeRange
	Sensors []uint32
}

func (s Selection) Validate() error {
	if s.Channel != "" && !region.ValidChannel(s.Channel) {
		return fmt.Errorf("invalid selection channel")
	}
	return s.Time.Validate()
}

func (s Selection) Samples(page region.Page) []region.Sample {
	if s.Channel != "" && s.Channel != page.Descriptor.Channel {
		return nil
	}
	if !s.Time.Overlaps(page.Descriptor.MinSampleNS, page.Descriptor.MaxSampleNS) {
		return nil
	}
	out := make([]region.Sample, 0, len(page.Samples))
	for _, sample := range page.Samples {
		if s.Time.Contains(sample.TimeNS) && (len(s.Sensors) == 0 || slices.Contains(s.Sensors, sample.Sensor)) {
			out = append(out, sample)
		}
	}
	return out
}
