package region

import (
	"os"
	"syscall"
)

// fallocate mode bits from linux/falloc.h. The syscall package exposes
// Fallocate but not these constants.
const (
	fallocKeepSize  = 0x01
	fallocPunchHole = 0x02
)

// ReleaseSlot discards the physical pages backing one slot by punching a
// hole in the backing file. The file size and the mapping length stay
// unchanged, the slot reads back as zeros, and a later write faults in
// fresh storage. Only release slots no borrower can still observe.
func (m *Mapping) ReleaseSlot(index int) error {
	offset, err := m.layout.Offset(index)
	if err != nil {
		return err
	}
	if m.file == nil {
		return os.ErrClosed
	}
	return syscall.Fallocate(int(m.file.Fd()), fallocKeepSize|fallocPunchHole,
		offset, int64(m.layout.SlotBytes))
}
