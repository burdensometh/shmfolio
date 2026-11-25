package archive

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

const (
	version         = 1
	headerBytes     = 32
	footerBytes     = 16
	maxJSON         = 2 << 20
	fileHeaderBytes = 16
	frameMagic      = 0x50464c53
	footerMagic     = 0x444e4546
	fileMagic       = 0x31484352414c4653
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var ErrIncomplete = errors.New("incomplete capture frame")
var ErrCorrupt = errors.New("invalid capture frame")

type Record struct {
	CapturedNS int64          `json:"captured_ns"`
	Receipt    reader.Receipt `json:"receipt"`
	Page       region.Page    `json:"page"`
}

func (r Record) Validate() error {
	if r.Receipt.Source == "" || len(r.Receipt.Source) > 128 || r.CapturedNS < r.Page.Descriptor.CommittedNS {
		return fmt.Errorf("missing capture identity or time")
	}
	if r.Receipt != reader.PageReceipt(r.Receipt.Source, r.Page) {
		return fmt.Errorf("receipt does not match page %d", r.Page.Descriptor.Sequence)
	}
	return reader.ValidatePage(r.Page)
}

func makeFileHeader() [fileHeaderBytes]byte {
	var out [fileHeaderBytes]byte
	binary.LittleEndian.PutUint64(out[:8], fileMagic)
	binary.LittleEndian.PutUint32(out[8:12], version)
	binary.LittleEndian.PutUint32(out[12:16], crc32.Checksum(out[:12], crcTable))
	return out
}

func checkFileHeader(input io.ReaderAt) error {
	var raw [fileHeaderBytes]byte
	if _, err := input.ReadAt(raw[:], 0); err != nil {
		return fmt.Errorf("%w: archive header", ErrIncomplete)
	}
	if raw != makeFileHeader() {
		return fmt.Errorf("%w: archive header", ErrCorrupt)
	}
	return nil
}

func encode(record Record) ([]byte, error) {
	if err := record.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if len(data) > maxJSON {
		return nil, fmt.Errorf("capture frame exceeds %d bytes", maxJSON)
	}
	out := make([]byte, headerBytes+len(data)+footerBytes)
	order := binary.LittleEndian
	order.PutUint32(out[:4], frameMagic)
	order.PutUint32(out[4:8], uint32(len(data)))
	order.PutUint32(out[8:12], crc32.Checksum(data, crcTable))
	order.PutUint64(out[16:24], record.Receipt.Sequence)
	order.PutUint64(out[24:32], record.Receipt.Generation)
	order.PutUint32(out[12:16], headerChecksum(out[:headerBytes]))
	copy(out[headerBytes:], data)
	footer := out[len(out)-footerBytes:]
	order.PutUint32(footer[:4], footerMagic)
	order.PutUint32(footer[4:8], uint32(len(out)))
	order.PutUint64(footer[8:], record.Receipt.Sequence)
	return out, nil
}

func headerChecksum(data []byte) uint32 {
	crc := crc32.Update(0, crcTable, data[:12])
	return crc32.Update(crc, crcTable, data[16:headerBytes])
}

func readFrame(input io.ReaderAt, offset, size int64) (Record, int64, error) {
	if offset == size {
		return Record{}, offset, io.EOF
	}
	if offset < fileHeaderBytes || offset > size {
		return Record{}, offset, fmt.Errorf("%w: offset %d", ErrCorrupt, offset)
	}
	var header [headerBytes]byte
	if err := readSpan(input, header[:], offset); err != nil {
		return Record{}, offset, err
	}
	order := binary.LittleEndian
	n := int(order.Uint32(header[4:8]))
	if order.Uint32(header[:4]) != frameMagic || order.Uint32(header[12:16]) != headerChecksum(header[:]) ||
		n < 2 || n > maxJSON {
		return Record{}, offset, fmt.Errorf("%w: header at %d", ErrCorrupt, offset)
	}
	frameBytes := int64(headerBytes + n + footerBytes)
	if frameBytes > size-offset {
		return Record{}, offset, fmt.Errorf("%w: expected %d bytes at %d", ErrIncomplete, frameBytes, offset)
	}
	content := make([]byte, n+footerBytes)
	if err := readSpan(input, content, offset+headerBytes); err != nil {
		return Record{}, offset, err
	}
	seq, gen := order.Uint64(header[16:24]), order.Uint64(header[24:32])
	payload, footer := content[:n], content[n:]
	if order.Uint32(header[8:12]) != crc32.Checksum(payload, crcTable) ||
		order.Uint32(footer[:4]) != footerMagic || int64(order.Uint32(footer[4:8])) != frameBytes ||
		seq != order.Uint64(footer[8:]) {
		return Record{}, offset, fmt.Errorf("%w: payload or footer at %d", ErrCorrupt, offset)
	}
	var record Record
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&record); err != nil {
		return Record{}, offset, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if record.Receipt.Sequence != seq || record.Receipt.Generation != gen {
		return Record{}, offset, fmt.Errorf("%w: identity at %d", ErrCorrupt, offset)
	}
	if err := record.Validate(); err != nil {
		return Record{}, offset, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return record, offset + frameBytes, nil
}

func readSpan(input io.ReaderAt, data []byte, offset int64) error {
	if _, err := input.ReadAt(data, offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: at %d", ErrIncomplete, offset)
		}
		return err
	}
	return nil
}
