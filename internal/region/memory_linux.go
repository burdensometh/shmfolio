package region

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"unsafe"
)

type MemoryBreakdown struct {
	AddressStart      uint64 `json:"address_start"`
	AddressEnd        uint64 `json:"address_end"`
	Segments          int    `json:"segments"`
	MappedBytes       uint64 `json:"mapped_bytes"`
	ResidentBytes     uint64 `json:"resident_bytes"`
	ProportionalBytes uint64 `json:"proportional_bytes"`
	SharedCleanBytes  uint64 `json:"shared_clean_bytes"`
	SharedDirtyBytes  uint64 `json:"shared_dirty_bytes"`
	PrivateCleanBytes uint64 `json:"private_clean_bytes"`
	PrivateDirtyBytes uint64 `json:"private_dirty_bytes"`
	ReferencedBytes   uint64 `json:"referenced_bytes"`
	SwapBytes         uint64 `json:"swap_bytes"`
}

func (m *Mapping) ProcessMemory() (MemoryBreakdown, error) {
	if len(m.bytes) == 0 {
		return MemoryBreakdown{}, os.ErrClosed
	}
	start := uint64(uintptr(unsafe.Pointer(&m.bytes[0])))
	end := start + uint64(len(m.bytes))
	file, err := os.Open("/proc/self/smaps")
	if err != nil {
		return MemoryBreakdown{}, err
	}
	defer file.Close()
	result, err := parseMemory(file, start, end)
	runtime.KeepAlive(m)
	return result, err
}

func parseMemory(input io.Reader, start, end uint64) (MemoryBreakdown, error) {
	out := MemoryBreakdown{AddressStart: start, AddressEnd: end}
	reader := bufio.NewScanner(input)
	reader.Buffer(make([]byte, 4096), 1<<20)
	var active bool
	for reader.Scan() {
		line := reader.Text()
		low, high, header := segmentBounds(line)
		if header {
			if low >= end {
				break
			}
			active = low < end && high > start
			if active {
				if low < start || high > end {
					return out, fmt.Errorf("kernel merged the mapping with an adjacent region")
				}
				out.MappedBytes += high - low
				out.Segments++
			}
			continue
		}
		if !active {
			continue
		}
		if err := out.addMetric(line); err != nil {
			return out, err
		}
	}
	if err := reader.Err(); err != nil {
		return out, err
	}
	if out.MappedBytes != end-start {
		return out, fmt.Errorf("kernel memory map omitted part of the current region")
	}
	return out, nil
}

func segmentBounds(line string) (uint64, uint64, bool) {
	field, _, ok := strings.Cut(line, " ")
	if !ok {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(field, "-")
	if !ok || b == "" {
		return 0, 0, false
	}
	low, err := strconv.ParseUint(a, 16, 64)
	if err != nil {
		return 0, 0, false
	}
	high, err := strconv.ParseUint(b, 16, 64)
	return low, high, err == nil && high > low
}

func (m *MemoryBreakdown) addMetric(line string) error {
	key, value, ok := strings.Cut(line, ":")
	if !ok {
		return nil
	}
	var target *uint64
	switch key {
	case "Rss":
		target = &m.ResidentBytes
	case "Pss":
		target = &m.ProportionalBytes
	case "Shared_Clean":
		target = &m.SharedCleanBytes
	case "Shared_Dirty":
		target = &m.SharedDirtyBytes
	case "Private_Clean":
		target = &m.PrivateCleanBytes
	case "Private_Dirty":
		target = &m.PrivateDirtyBytes
	case "Referenced":
		target = &m.ReferencedBytes
	case "Swap":
		target = &m.SwapBytes
	default:
		return nil
	}
	fields := strings.Fields(value)
	if len(fields) != 2 || fields[1] != "kB" {
		return fmt.Errorf("unexpected Linux memory field %q: %s", key, value)
	}
	n, err := strconv.ParseUint(fields[0], 10, 54)
	if err != nil {
		return err
	}
	*target += n * 1024
	return nil
}
