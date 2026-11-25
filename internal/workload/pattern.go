package workload

import (
	"hash/fnv"

	"shmfolio/internal/region"
)

type Pattern struct {
	Channel string
	First   int64
	Samples int
}

func (p Pattern) Page(number int) region.Batch {
	samples := make([]region.Sample, p.Samples)
	start := p.First + int64(number)*int64(p.Samples)
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(p.Channel))
	seed := hash.Sum32()
	for i := range samples {
		n := start + int64(i)
		samples[i] = region.Sample{
			TimeNS:  n * 1009,
			Sensor:  uint32(n%127) + 1,
			Reading: float64((uint64(n)^uint64(seed))%160000) / 64,
			Flags:   uint32(n % 4),
		}
	}
	return region.Batch{Channel: p.Channel, Samples: samples}
}
