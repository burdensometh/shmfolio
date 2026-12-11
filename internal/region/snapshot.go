package region

import (
	"encoding/binary"
	"fmt"
)

// Frozen slot observation states. A snapshot view verifies immutable copies of
// the physical slots captured at one instant; these states describe a copy, so
// they can never race the writer.
const (
	SlotEmpty   = "empty"
	SlotPresent = "present"
	SlotInvalid = "invalid"
)

// SlotCheck is the structured result of inspecting one frozen slot image:
// the parsed header metadata together with the Castagnoli checksum comparison.
type SlotCheck struct {
	State          string `json:"state"`
	Sequence       uint64 `json:"sequence"`
	Header         Header `json:"header"`
	ChannelBytes   int    `json:"channel_bytes"`
	ChecksumStored uint32 `json:"checksum_stored"`
	ChecksumActual uint32 `json:"checksum_actual"`
	ChecksumOK     bool   `json:"checksum_ok"`
	Error          string `json:"error,omitempty"`
}

// CheckSlot verifies a frozen slot image. The image is owned by the caller and
// is not shared memory, so the publication word is read directly; there is no
// publication fencing retry because the bytes cannot change during the check.
// Malformed or checksum-failing images are reported as SlotInvalid with the
// parsed metadata retained when the header was structurally readable.
func CheckSlot(data []byte) SlotCheck {
	if len(data) < HeaderBytes {
		return SlotCheck{State: SlotInvalid, Error: ErrMalformed.Error() + ": short slot"}
	}
	start := binary.LittleEndian.Uint64(data[:8])
	if start == 0 {
		return SlotCheck{State: SlotEmpty}
	}
	check := SlotCheck{Sequence: start}
	header, channelBytes, err := parseHeader(data, start)
	if err != nil {
		check.State = SlotInvalid
		check.Error = err.Error()
		return check
	}
	check.Header = header
	check.ChannelBytes = channelBytes
	check.ChecksumStored = header.Checksum
	payload := data[HeaderBytes : HeaderBytes+int(header.PayloadBytes)]
	check.ChecksumActual = checksum(data[:HeaderBytes], payload)
	channel := string(payload[:channelBytes])
	header.Channel = channel
	check.Header = header
	check.ChecksumOK = header.Checksum == check.ChecksumActual && ValidChannel(channel)
	if check.ChecksumOK {
		check.State = SlotPresent
		return check
	}
	check.State = SlotInvalid
	check.Error = fmt.Errorf("%w: page %d checksum or channel", ErrMalformed, start).Error()
	return check
}

// CopyBytes returns an independent copy of the mapping's whole region image.
// The producer store holds its write lock across capture, which serializes the
// single writer with this copy, so the clone is a coherent point-in-time view.
func (m *Mapping) CopyBytes() []byte {
	if m.bytes == nil {
		return nil
	}
	return append(make([]byte, 0, len(m.bytes)), m.bytes...)
}
