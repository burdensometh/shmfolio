package observe

import (
	"errors"

	"shmfolio/internal/region"
)

type SlotObservation struct {
	Slot   int            `json:"slot"`
	Offset int64          `json:"offset"`
	State  string         `json:"state"`
	Header *region.Header `json:"header,omitempty"`
	Error  string         `json:"error,omitempty"`
}

type Physical struct {
	Path     string            `json:"path"`
	Identity region.Identity   `json:"identity"`
	Layout   region.Layout     `json:"layout"`
	Slots    []SlotObservation `json:"slots"`
}

func Inspect(mapping *region.Mapping, from, count int) (Physical, error) {
	layout := mapping.Layout()
	id, err := mapping.Identity()
	if err != nil {
		return Physical{}, err
	}
	out := Physical{Path: mapping.Path(), Identity: id, Layout: layout, Slots: []SlotObservation{}}
	for slot := from; slot < layout.Slots && slot-from < count; slot++ {
		offset, err := layout.Offset(slot)
		if err != nil {
			return Physical{}, err
		}
		record := SlotObservation{Slot: slot, Offset: offset}
		page, err := mapping.Read(slot, 0, false)
		switch {
		case err == nil:
			record.State = "present"
			record.Header = &page.Descriptor.Header
		case errors.Is(err, region.ErrEmpty):
			record.State = "empty"
		case errors.Is(err, region.ErrChanged):
			record.State = "changed"
		default:
			record.State = "invalid"
			record.Error = err.Error()
		}
		out.Slots = append(out.Slots, record)
	}
	return out, nil
}
