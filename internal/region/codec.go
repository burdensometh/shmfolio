package region

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"runtime"
	"sync/atomic"
	"unsafe"
)

const signature uint64 = 0x314f494c4f464853

var pageCRC = crc32.MakeTable(crc32.Castagnoli)

// A slot starts on an OS-page-aligned address. Its publication word is
// independent of the data checksum. Borrowers hold a server-side pin.
func publicationWord(buf []byte) *uint64 {
	return (*uint64)(unsafe.Pointer(&buf[0]))
}

func loadPublication(buf []byte) uint64 {
	return atomic.LoadUint64(publicationWord(buf))
}

func Write(slot []byte, gen, seq uint64, committed int64, b Batch) (Header, error) {
	layout := Layout{SlotBytes: len(slot)}
	if err := b.Validate(layout); err != nil {
		return Header{}, err
	}
	if gen == 0 || seq == 0 {
		return Header{}, fmt.Errorf("%w: missing region identity", ErrMalformed)
	}
	atomic.StoreUint64(publicationWord(slot), 0)

	header := Header{
		Format:       Version,
		Generation:   gen,
		Sequence:     seq,
		Count:        uint32(len(b.Samples)),
		PayloadBytes: uint32(len(b.Channel) + len(b.Samples)*RecordBytes),
		Channel:      b.Channel,
		CommittedNS:  committed,
		MinSampleNS:  b.Samples[0].TimeNS,
		MaxSampleNS:  b.Samples[0].TimeNS,
	}
	payload := slot[HeaderBytes : HeaderBytes+int(header.PayloadBytes)]
	copy(payload, b.Channel)
	position := len(b.Channel)
	for _, sample := range b.Samples {
		record := payload[position : position+RecordBytes]
		binary.LittleEndian.PutUint64(record[0:8], uint64(sample.TimeNS))
		binary.LittleEndian.PutUint64(record[8:16], math.Float64bits(sample.Reading))
		binary.LittleEndian.PutUint32(record[16:20], sample.Sensor)
		binary.LittleEndian.PutUint32(record[20:24], sample.Flags)
		header.MinSampleNS = min(header.MinSampleNS, sample.TimeNS)
		header.MaxSampleNS = max(header.MaxSampleNS, sample.TimeNS)
		position += RecordBytes
	}
	order := binary.LittleEndian
	order.PutUint64(slot[8:16], signature)
	order.PutUint16(slot[16:18], Version)
	order.PutUint16(slot[18:20], uint16(len(b.Channel)))
	order.PutUint32(slot[20:24], header.Count)
	order.PutUint64(slot[24:32], gen)
	order.PutUint64(slot[32:40], seq)
	order.PutUint32(slot[40:44], header.PayloadBytes)
	order.PutUint64(slot[48:56], uint64(committed))
	order.PutUint64(slot[56:64], uint64(header.MinSampleNS))
	order.PutUint64(slot[64:72], uint64(header.MaxSampleNS))
	clear(slot[72:HeaderBytes])
	header.Checksum = checksum(slot[:HeaderBytes], payload)
	order.PutUint32(slot[44:48], header.Checksum)
	atomic.StoreUint64(publicationWord(slot), seq)
	return header, nil
}

func checksum(header, payload []byte) uint32 {
	crc := crc32.Update(0, pageCRC, header[8:44])
	crc = crc32.Update(crc, pageCRC, header[48:HeaderBytes])
	return crc32.Update(crc, pageCRC, payload)
}

// Probe reports the raw publication word and the identity fields a slot
// declares, even when the page as a whole does not validate. Recovery uses it
// so a damaged or half-written position still reserves its sequence instead of
// being silently reused.
type Probe struct {
	Publication uint64
	Sequence    uint64
	Generation  uint64
	Signed      bool
}

func Inspect(slot []byte) Probe {
	if len(slot) < HeaderBytes {
		return Probe{}
	}
	out := Probe{Publication: loadPublication(slot)}
	if binary.LittleEndian.Uint64(slot[8:16]) == signature {
		out.Signed = true
		out.Sequence = binary.LittleEndian.Uint64(slot[32:40])
		out.Generation = binary.LittleEndian.Uint64(slot[24:32])
	}
	return out
}

func parseHeader(buf []byte, expected uint64) (Header, int, error) {
	order := binary.LittleEndian
	if len(buf) < HeaderBytes || order.Uint64(buf[8:16]) != signature {
		return Header{}, 0, fmt.Errorf("%w: signature", ErrMalformed)
	}
	h := Header{
		Format:       order.Uint16(buf[16:18]),
		Count:        order.Uint32(buf[20:24]),
		Generation:   order.Uint64(buf[24:32]),
		Sequence:     order.Uint64(buf[32:40]),
		PayloadBytes: order.Uint32(buf[40:44]),
		Checksum:     order.Uint32(buf[44:48]),
		CommittedNS:  int64(order.Uint64(buf[48:56])),
		MinSampleNS:  int64(order.Uint64(buf[56:64])),
		MaxSampleNS:  int64(order.Uint64(buf[64:72])),
	}
	channelBytes := int(order.Uint16(buf[18:20]))
	if h.Sequence != expected {
		return Header{}, 0, ErrChanged
	}
	if h.Format != Version || h.Generation == 0 || h.Count == 0 ||
		channelBytes == 0 || channelBytes > MaxChannelBytes ||
		uint64(h.PayloadBytes) != uint64(h.Count)*RecordBytes+uint64(channelBytes) ||
		uint64(h.PayloadBytes) > uint64(len(buf)-HeaderBytes) ||
		h.MinSampleNS < 0 || h.MinSampleNS > h.MaxSampleNS {
		return Header{}, 0, fmt.Errorf("%w: header fields", ErrMalformed)
	}
	return h, channelBytes, nil
}

func Read(slot []byte, expected uint64, withSamples bool) (Header, []Sample, error) {
	if len(slot) < HeaderBytes {
		return Header{}, nil, fmt.Errorf("%w: short slot", ErrMalformed)
	}
	start := loadPublication(slot)
	if start == 0 {
		return Header{}, nil, ErrEmpty
	}
	if expected != 0 && start != expected {
		return Header{}, nil, ErrChanged
	}
	h, channelBytes, err := parseHeader(slot, start)
	if err != nil {
		if loadPublication(slot) != start {
			return Header{}, nil, ErrChanged
		}
		return Header{}, nil, err
	}
	payload := slot[HeaderBytes : HeaderBytes+int(h.PayloadBytes)]
	actual := checksum(slot[:HeaderBytes], payload)
	h.Channel = string(payload[:channelBytes])
	var samples []Sample
	if withSamples {
		samples = decodeSamples(payload[channelBytes:], int(h.Count))
	}
	runtime.KeepAlive(slot)
	if loadPublication(slot) != start {
		return Header{}, nil, ErrChanged
	}
	if h.Checksum != actual || !ValidChannel(h.Channel) {
		return Header{}, nil, fmt.Errorf("%w: page %d checksum or channel", ErrMalformed, start)
	}
	return h, samples, nil
}

func decodeSamples(data []byte, count int) []Sample {
	order := binary.LittleEndian
	samples := make([]Sample, count)
	for i := range samples {
		record := data[i*RecordBytes : (i+1)*RecordBytes]
		samples[i] = Sample{
			TimeNS:  int64(order.Uint64(record[0:8])),
			Reading: math.Float64frombits(order.Uint64(record[8:16])),
			Sensor:  order.Uint32(record[16:20]),
			Flags:   order.Uint32(record[20:24]),
		}
	}
	return samples
}
