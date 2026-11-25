package region

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	Version         = 1
	HeaderBytes     = 80
	RecordBytes     = 24
	MaxChannelBytes = 32
	MaxSlots        = 8192
	MaxSlotBytes    = 1 << 20
	MaxRegionBytes  = 1 << 30
)

var (
	ErrEmpty     = errors.New("empty physical slot")
	ErrChanged   = errors.New("physical slot changed")
	ErrMalformed = errors.New("invalid measurement page")
)

type Layout struct {
	Slots     int `json:"slots"`
	SlotBytes int `json:"slot_bytes"`
}

func (l Layout) Validate(osPage int) error {
	if l.Slots < 1 || l.Slots > MaxSlots {
		return fmt.Errorf("slots must be between 1 and %d", MaxSlots)
	}
	if l.SlotBytes < osPage || l.SlotBytes > MaxSlotBytes || l.SlotBytes%osPage != 0 {
		return fmt.Errorf("slot width must be a multiple of %d through %d bytes", osPage, MaxSlotBytes)
	}
	if int64(l.Slots)*int64(l.SlotBytes) > MaxRegionBytes {
		return fmt.Errorf("region exceeds %d bytes", MaxRegionBytes)
	}
	return nil
}

func (l Layout) Bytes() int {
	return l.Slots * l.SlotBytes
}

func (l Layout) Offset(slot int) (int64, error) {
	if slot < 0 || slot >= l.Slots {
		return 0, fmt.Errorf("slot %d outside 0..%d", slot, l.Slots-1)
	}
	return int64(slot) * int64(l.SlotBytes), nil
}

func (l Layout) MaxRecords(channel string) int {
	remaining := l.SlotBytes - HeaderBytes - len(channel)
	if remaining < 0 {
		return 0
	}
	return remaining / RecordBytes
}

type Sample struct {
	TimeNS  int64   `json:"time_ns"`
	Reading float64 `json:"reading"`
	Sensor  uint32  `json:"sensor"`
	Flags   uint32  `json:"flags,omitempty"`
}

type Batch struct {
	Channel string   `json:"channel"`
	Samples []Sample `json:"samples"`
}

func ValidChannel(channel string) bool {
	return channel != "" && len(channel) <= MaxChannelBytes &&
		utf8.ValidString(channel) && strings.IndexFunc(channel, func(r rune) bool {
		return r <= ' ' || r == 127
	}) < 0
}

func (b Batch) Validate(l Layout) error {
	if !ValidChannel(b.Channel) {
		return fmt.Errorf("channel must contain 1..%d bytes without spaces or controls", MaxChannelBytes)
	}
	if len(b.Samples) == 0 || len(b.Samples) > l.MaxRecords(b.Channel) {
		return fmt.Errorf("page for %q accepts 1..%d samples", b.Channel, l.MaxRecords(b.Channel))
	}
	for i, sample := range b.Samples {
		if sample.TimeNS < 0 || math.IsNaN(sample.Reading) || math.IsInf(sample.Reading, 0) {
			return fmt.Errorf("invalid sample %d", i)
		}
	}
	return nil
}

type Header struct {
	Format       uint16 `json:"format"`
	Generation   uint64 `json:"generation"`
	Sequence     uint64 `json:"sequence"`
	Count        uint32 `json:"count"`
	PayloadBytes uint32 `json:"payload_bytes"`
	Checksum     uint32 `json:"checksum"`
	Channel      string `json:"channel"`
	CommittedNS  int64  `json:"committed_ns"`
	MinSampleNS  int64  `json:"min_sample_ns"`
	MaxSampleNS  int64  `json:"max_sample_ns"`
}

type Descriptor struct {
	Header
	Slot   int    `json:"slot"`
	Offset int64  `json:"offset"`
	Path   string `json:"path"`
	Layout Layout `json:"layout"`
}

type Page struct {
	Descriptor Descriptor `json:"descriptor"`
	Samples    []Sample   `json:"samples"`
}

func (h Header) CommittedAt() time.Time {
	return time.Unix(0, h.CommittedNS)
}

type Identity struct {
	Device    uint64 `json:"device"`
	Inode     uint64 `json:"inode"`
	FileBytes int64  `json:"file_bytes"`
}

type Residency struct {
	FileBytes     int   `json:"file_bytes"`
	OSPageBytes   int   `json:"os_page_bytes"`
	ResidentPages int   `json:"resident_pages"`
	Slots         []int `json:"resident_pages_by_slot"`
}
