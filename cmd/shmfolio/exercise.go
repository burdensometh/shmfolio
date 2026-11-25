package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"shmfolio/internal/workload"
)

func (a application) exercise(ctx context.Context, args []string) error {
	flags := a.flags("exercise")
	var e endpoint
	e.add(flags)
	limit := flags.Duration("duration", 10*time.Second, "maximum scenario duration")
	var plan workload.Plan
	flags.IntVar(&plan.Writers, "writers", 2, "concurrent writers")
	flags.IntVar(&plan.Readers, "readers", 2, "concurrent mmap readers")
	flags.IntVar(&plan.PagesPerWriter, "pages", 100, "pages per writer")
	flags.IntVar(&plan.SamplesPerPage, "samples", 6, "samples per page")
	flags.IntVar(&plan.BorrowPages, "count", 4, "pages per loan")
	flags.DurationVar(&plan.Poll, "poll", 5*time.Millisecond, "empty read polling interval")
	flags.DurationVar(&plan.Hold, "hold", 0, "delay before returning a loan")
	flags.DurationVar(&plan.Retry, "retry", 2*time.Millisecond, "delay after a pin blocks publication")
	flags.DurationVar(&plan.Drain, "drain", 2*time.Second, "how long readers can finish after the last write")
	flags.StringVar(&plan.Prefix, "prefix", "exercise", "measurement and subscriber name prefix")
	if err := parse(flags, args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *limit)
	defer cancel()
	out, err := workload.Run(ctx, e.client(), plan)
	return errors.Join(err, json.NewEncoder(a.stdout).Encode(out))
}
