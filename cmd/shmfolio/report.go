package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/observe"
	"shmfolio/internal/producer"
)

func (a application) report(ctx context.Context, args []string) error {
	flags := a.flags("report")
	var e endpoint
	e.add(flags)
	interval := flags.Duration("interval", time.Second, "time between observations")
	n := flags.Int("intervals", 1, "number of intervals to report (zero runs continuously)")
	base := flags.Bool("initial", false, "also emit the initial point")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *interval <= 0 || *n < 0 {
		return fmt.Errorf("invalid reporting interval or count")
	}
	client := e.client()
	sample, err := reportPoint(ctx, client)
	if err != nil {
		return err
	}
	out := json.NewEncoder(a.stdout)
	if *base {
		if err := out.Encode(sample); err != nil {
			return err
		}
	}
	for i := 0; *n == 0 || i < *n; i++ {
		if err := wait(ctx, *interval); err != nil {
			return err
		}
		now, err := reportPoint(ctx, client)
		if err != nil {
			return err
		}
		if err := out.Encode(observe.Compare(sample, now)); err != nil {
			return err
		}
		sample = now
	}
	return nil
}

func reportPoint(ctx context.Context, client control.Client) (observe.Point, error) {
	r, err := client.Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		return observe.Point{}, err
	}
	if r.Status == nil {
		return observe.Point{}, fmt.Errorf("status response omitted observation data")
	}
	return point(*r.Status), nil
}

func point(status producer.Status) observe.Point {
	out := observe.Point{
		Instance: status.Instance, Generation: status.Generation.ID, TimeNS: status.NowNS,
		Next: status.NextSequence, Oldest: status.Pool.Oldest, Retained: status.Pool.Retained,
		Counters: status.Counters, Readers: make([]observe.ReaderPoint, 0, len(status.Sessions)),
	}
	for _, view := range status.Sessions {
		out.Readers = append(out.Readers, observe.ReaderPoint{
			Name: view.Subscriber, OpenedNS: view.OpenedNS, Next: view.Next, Acked: view.Acked,
			Missing: view.Missing, PinnedPages: view.PinnedPages,
		})
	}
	return out
}
