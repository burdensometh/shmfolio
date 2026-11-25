package main

import (
	"context"
	"encoding/json"
	"time"

	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

func (a application) audit(ctx context.Context, args []string) error {
	flags := a.flags("audit")
	var e endpoint
	e.add(flags)
	var options reader.AuditOptions
	flags.Uint64Var(&options.First, "from", 1, "first included sequence")
	flags.Uint64Var(&options.Through, "through", ^uint64(0), "last included sequence")
	flags.IntVar(&options.Limit, "limit", region.MaxSlots, "maximum checked descriptors per pass")
	flags.BoolVar(&options.Samples, "samples", false, "decode and verify sample metadata in addition to headers")
	flags.IntVar(&options.Attempts, "attempts", 3, "maximum independent observation passes")
	flags.DurationVar(&options.RetryDelay, "retry", 50*time.Millisecond, "delay after an inconclusive pass")
	if err := parse(flags, args); err != nil {
		return err
	}
	out := json.NewEncoder(a.stdout)
	return reader.Audit(ctx, e.client(), options, func(value reader.AuditReport) error {
		return out.Encode(value)
	})
}
