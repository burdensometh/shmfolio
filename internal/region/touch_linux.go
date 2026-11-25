package region

import (
	"fmt"
	"os"
	"sync/atomic"
	"unsafe"
)

// Touch faults physical pages into the observer and returns the number of
// system pages visited. It reads aligned words without changing file contents.
func (m *Mapping) Touch(first, count int) (int, error) {
	if first < 0 || first >= m.layout.Slots || count < 0 || count > m.layout.Slots-first {
		return 0, fmt.Errorf("invalid slot range")
	}
	if m.bytes == nil {
		return 0, os.ErrClosed
	}
	pages := 0
	osPage := os.Getpagesize()
	for index := first; index < first+count; index++ {
		slot, err := m.slot(index)
		if err != nil {
			return pages, err
		}
		for offset := 0; offset < len(slot); offset += osPage {
			_ = atomic.LoadUint32((*uint32)(unsafe.Pointer(&slot[offset])))
			pages++
		}
	}
	return pages, nil
}
