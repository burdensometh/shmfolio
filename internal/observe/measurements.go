package observe

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"shmfolio/internal/region"
)

type SampleKey struct {
	Channel string `json:"channel"`
	Sensor  uint32 `json:"sensor"`
}

type Series struct {
	SampleKey
	Count         uint64  `json:"count"`
	Flags         uint32  `json:"flags"`
	FirstSampleNS int64   `json:"first_sample_ns"`
	LastSampleNS  int64   `json:"last_sample_ns"`
	OutOfOrder    uint64  `json:"out_of_order"`
	SameTimestamp uint64  `json:"same_timestamp"`
	RangeMin      float64 `json:"min"`
	RangeMax      float64 `json:"max"`
	Mean          float64 `json:"mean"`
	Variance      float64 `json:"variance"`
	LargestGapNS  int64   `json:"largest_gap_ns"`
	newest        int64
	m2            float64
}

func (s *Series) append(sample region.Sample) {
	s.Flags |= sample.Flags
	if s.Count == 0 {
		s.FirstSampleNS = sample.TimeNS
		s.LastSampleNS = sample.TimeNS
		s.newest = sample.TimeNS
		s.RangeMin = sample.Reading
		s.RangeMax = sample.Reading
		s.Mean = sample.Reading
		s.Count = 1
		return
	}
	s.FirstSampleNS = min(s.FirstSampleNS, sample.TimeNS)
	s.LastSampleNS = max(s.LastSampleNS, sample.TimeNS)
	s.RangeMin = min(s.RangeMin, sample.Reading)
	s.RangeMax = max(s.RangeMax, sample.Reading)
	switch {
	case sample.TimeNS < s.newest:
		s.OutOfOrder++
	case sample.TimeNS == s.newest:
		s.SameTimestamp++
	default:
		s.LargestGapNS = max(s.LargestGapNS, sample.TimeNS-s.newest)
		s.newest = sample.TimeNS
	}
	s.Count++
	delta := sample.Reading - s.Mean
	s.Mean += delta / float64(s.Count)
	s.m2 += delta * (sample.Reading - s.Mean)
}

func (s Series) result() (Series, error) {
	if s.Count > 1 {
		s.Variance = max(0, s.m2/float64(s.Count-1))
	}
	if math.IsNaN(s.Mean) || math.IsInf(s.Mean, 0) ||
		math.IsNaN(s.Variance) || math.IsInf(s.Variance, 0) {
		return Series{}, fmt.Errorf("series %s/%d exceeds finite summary range", s.Channel, s.Sensor)
	}
	return s, nil
}

type sampleBucket struct {
	series SampleKey
	start  int64
}

type Bucket struct {
	StartNS int64  `json:"start_ns"`
	Series  Series `json:"series"`
}

type MeasurementSummary struct {
	Pages           uint64   `json:"pages"`
	MatchedPages    uint64   `json:"matched_pages"`
	SelectedSamples uint64   `json:"selected_samples"`
	Series          []Series `json:"series"`
	Buckets         []Bucket `json:"buckets,omitempty"`
}

type MeasurementBook struct {
	series     map[SampleKey]*Series
	buckets    map[sampleBucket]*Series
	width      int64
	maxSeries  int
	maxBuckets int
	summary    MeasurementSummary
}

func NewMeasurementBook(width int64, maxSeries, maxBuckets int) (*MeasurementBook, error) {
	if width < 0 || maxSeries < 1 || maxBuckets < 1 {
		return nil, fmt.Errorf("invalid measurement aggregation settings")
	}
	return &MeasurementBook{series: make(map[SampleKey]*Series), buckets: make(map[sampleBucket]*Series),
		width: width, maxSeries: maxSeries, maxBuckets: maxBuckets}, nil
}

// Add accepts one selected page at a time. Limits are checked before updating
// either the whole-series totals or bucket counts.
func (b *MeasurementBook) Add(channel string, samples []region.Sample) error {
	if !region.ValidChannel(channel) {
		return fmt.Errorf("invalid measurement channel")
	}
	series := make(map[SampleKey]struct{})
	buckets := make(map[sampleBucket]struct{})
	for _, sample := range samples {
		if sample.TimeNS < 0 || math.IsNaN(sample.Reading) || math.IsInf(sample.Reading, 0) {
			return fmt.Errorf("invalid sample for %s", channel)
		}
		key := SampleKey{Channel: channel, Sensor: sample.Sensor}
		if b.series[key] == nil {
			series[key] = struct{}{}
		}
		if b.width > 0 {
			bucket := b.bucket(key, sample.TimeNS)
			if b.buckets[bucket] == nil {
				buckets[bucket] = struct{}{}
			}
		}
	}
	if len(b.series)+len(series) > b.maxSeries || len(b.buckets)+len(buckets) > b.maxBuckets {
		return fmt.Errorf("measurement summary exceeds its series or bucket budget")
	}
	b.summary.Pages++
	if len(samples) == 0 {
		return nil
	}
	b.summary.MatchedPages++
	b.summary.SelectedSamples += uint64(len(samples))
	for _, sample := range samples {
		key := SampleKey{Channel: channel, Sensor: sample.Sensor}
		addSample(b.series, key, key, sample)
		if b.width > 0 {
			addSample(b.buckets, b.bucket(key, sample.TimeNS), key, sample)
		}
	}
	return nil
}

func addSample[T comparable](index map[T]*Series, indexKey T, key SampleKey, sample region.Sample) {
	series := index[indexKey]
	if series == nil {
		series = &Series{SampleKey: key}
		index[indexKey] = series
	}
	series.append(sample)
}

func (b *MeasurementBook) bucket(series SampleKey, ns int64) sampleBucket {
	return sampleBucket{series: series, start: ns - ns%b.width}
}

func (b *MeasurementBook) Summary() (MeasurementSummary, error) {
	out := b.summary
	out.Series = make([]Series, 0, len(b.series))
	out.Buckets = make([]Bucket, 0, len(b.buckets))
	for _, record := range b.series {
		value, err := record.result()
		if err != nil {
			return MeasurementSummary{}, err
		}
		out.Series = append(out.Series, value)
	}
	for key, record := range b.buckets {
		value, err := record.result()
		if err != nil {
			return MeasurementSummary{}, err
		}
		out.Buckets = append(out.Buckets, Bucket{StartNS: key.start, Series: value})
	}
	slices.SortFunc(out.Series, func(a, b Series) int {
		return compareSeries(a.SampleKey, b.SampleKey)
	})
	slices.SortFunc(out.Buckets, func(a, b Bucket) int {
		if n := cmp.Compare(a.StartNS, b.StartNS); n != 0 {
			return n
		}
		return compareSeries(a.Series.SampleKey, b.Series.SampleKey)
	})
	return out, nil
}

func compareSeries(a, b SampleKey) int {
	if n := cmp.Compare(a.Channel, b.Channel); n != 0 {
		return n
	}
	return cmp.Compare(a.Sensor, b.Sensor)
}
