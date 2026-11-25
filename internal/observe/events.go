package observe

import (
	"slices"
	"time"
)

type Event struct {
	ID         uint64 `json:"id"`
	AtNS       int64  `json:"at_ns"`
	Kind       string `json:"kind"`
	Generation uint64 `json:"generation,omitempty"`
	Sequence   uint64 `json:"sequence,omitempty"`
	Channel    string `json:"channel,omitempty"`
	Subscriber string `json:"subscriber,omitempty"`
	Pages      int    `json:"pages,omitempty"`
	Note       string `json:"note,omitempty"`
}

type EventWindow struct {
	Earliest uint64  `json:"earliest"`
	Latest   uint64  `json:"latest"`
	Next     uint64  `json:"next"`
	Expired  bool    `json:"expired"`
	Events   []Event `json:"events"`
}

type Journal struct {
	buf  []Event
	seen uint64
}

func NewJournal(capacity int) Journal {
	return Journal{buf: make([]Event, capacity)}
}

func (j *Journal) Log(at time.Time, event Event) {
	j.seen++
	event.AtNS = at.UnixNano()
	event.ID = j.seen
	j.buf[(event.ID-1)%uint64(len(j.buf))] = event
}

func (j *Journal) After(after uint64, limit int, kind string) EventWindow {
	out := EventWindow{Latest: j.seen, Next: after, Events: []Event{}}
	if j.seen == 0 || after >= j.seen {
		return out
	}
	out.Earliest = j.seen - min(j.seen, uint64(len(j.buf))) + 1
	start := max(after+1, out.Earliest)
	out.Expired = after+1 < out.Earliest
	for id := start; id <= j.seen; id++ {
		event := j.buf[(id-1)%uint64(len(j.buf))]
		out.Next = id
		if kind != "" && kind != event.Kind {
			continue
		}
		out.Events = append(out.Events, event)
		if len(out.Events) == limit {
			break
		}
	}
	return out
}

type Channel struct {
	Name             string `json:"name"`
	PublishedPages   uint64 `json:"published_pages"`
	PublishedSamples uint64 `json:"published_samples"`
	PayloadBytes     uint64 `json:"payload_bytes"`
	Evictions        uint64 `json:"evictions"`
	LastSequence     uint64 `json:"last_sequence"`
	MinSampleNS      int64  `json:"min_sample_ns"`
	MaxSampleNS      int64  `json:"max_sample_ns"`
}

type Channels struct {
	byName map[string]Channel
}

func NewChannels() Channels {
	return Channels{byName: make(map[string]Channel)}
}

func (c *Channels) Record(name string, seq uint64, count, bytes uint32, minNS, maxNS int64) {
	v := c.byName[name]
	v.Name = name
	if v.PublishedPages == 0 {
		v.MinSampleNS = minNS
		v.MaxSampleNS = maxNS
	}
	v.PublishedPages++
	v.PublishedSamples += uint64(count)
	v.PayloadBytes += uint64(bytes)
	v.LastSequence = seq
	v.MinSampleNS = min(v.MinSampleNS, minNS)
	v.MaxSampleNS = max(v.MaxSampleNS, maxNS)
	c.byName[name] = v
}

func (c *Channels) Evict(name string) {
	v, ok := c.byName[name]
	if ok {
		v.Evictions++
		c.byName[name] = v
	}
}

func (c *Channels) Snapshot() []Channel {
	out := make([]Channel, 0, len(c.byName))
	for _, v := range c.byName {
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b Channel) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		default:
			return 0
		}
	})
	return out
}
