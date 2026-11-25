package main

import (
	"context"
	"encoding/json"
	"fmt"

	"shmfolio/internal/control"
	"shmfolio/internal/region"
)

type memoryObservation struct {
	Generation     uint64                 `json:"generation"`
	Path           string                 `json:"path"`
	Identity       region.Identity        `json:"identity"`
	Before         region.Residency       `json:"residency_before"`
	After          region.Residency       `json:"residency_after"`
	ProcessBefore  region.MemoryBreakdown `json:"process_before"`
	ProcessAfter   region.MemoryBreakdown `json:"process_after"`
	TouchedSlots   int                    `json:"touched_slots"`
	TouchedOSPages int                    `json:"touched_os_pages"`
}

func (a application) memory(ctx context.Context, args []string) error {
	flags := a.flags("memory")
	var e endpoint
	e.add(flags)
	first := flags.Int("from", 0, "first slot to touch")
	count := flags.Int("touch", 0, "number of slots to fault into the observer")
	if err := parse(flags, args); err != nil {
		return err
	}
	status, err := e.client().Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		return err
	}
	if status.Status == nil {
		return fmt.Errorf("status response omitted region geometry")
	}
	active := status.Status.Generation
	if *first < 0 || *first >= active.Layout.Slots || *count < 0 || *count > active.Layout.Slots-*first {
		return fmt.Errorf("invalid observer slot range")
	}
	mapping, err := region.Open(active.Path, active.Layout)
	if err != nil {
		return err
	}
	defer mapping.Close()
	return observeMemory(json.NewEncoder(a.stdout), mapping, active.ID, *first, *count)
}

func observeMemory(out *json.Encoder, mapping *region.Mapping, generation uint64, first, count int) error {
	report := memoryObservation{Generation: generation, Path: mapping.Path(), TouchedSlots: count}
	var err error
	report.Identity, err = mapping.Identity()
	if err != nil {
		return err
	}
	report.Before, err = mapping.Residency()
	if err != nil {
		return err
	}
	report.ProcessBefore, err = mapping.ProcessMemory()
	if err != nil {
		return err
	}
	report.TouchedOSPages, err = mapping.Touch(first, count)
	if err != nil {
		return err
	}
	report.After, err = mapping.Residency()
	if err != nil {
		return err
	}
	report.ProcessAfter, err = mapping.ProcessMemory()
	if err != nil {
		return err
	}
	return out.Encode(report)
}
