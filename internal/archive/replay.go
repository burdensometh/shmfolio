package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

type ReplayPlan struct {
	Source          string
	FromSequence    uint64
	ThroughSequence uint64
	Selection       reader.Selection
	Limit           int
	Interval        time.Duration
	RetryDelay      time.Duration
	RetryFor        time.Duration
}

func (p ReplayPlan) Validate() error {
	if p.Limit < 0 || p.Interval < 0 || p.RetryDelay <= 0 || p.RetryFor < 0 ||
		p.ThroughSequence < p.FromSequence {
		return fmt.Errorf("invalid replay range or time setting")
	}
	return p.Selection.Validate()
}

type Replayed struct {
	Receipt         reader.Receipt    `json:"original"`
	Published       region.Descriptor `json:"published"`
	SelectedSamples int               `json:"selected_samples"`
}

type ReplayResult struct {
	Examined         int    `json:"examined"`
	Matched          int    `json:"matched"`
	Published        int    `json:"published"`
	PublishedSamples uint64 `json:"published_samples"`
	CapacityWaits    int    `json:"capacity_waits"`
	LastOffset       int64  `json:"last_offset"`
}

func Replay(ctx context.Context, input *Scanner, client control.Client, plan ReplayPlan, progress func(Replayed) error) (ReplayResult, error) {
	var out ReplayResult
	if err := plan.Validate(); err != nil {
		return out, err
	}
	status, err := client.Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		return out, err
	}
	if status.Status == nil {
		return out, fmt.Errorf("target omitted ring geometry")
	}
	layout := status.Status.Generation.Layout
	for plan.Limit == 0 || out.Matched < plan.Limit {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		record, err := input.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out.Examined++
		out.LastOffset = input.Offset()
		samples := plan.match(record)
		if len(samples) == 0 {
			continue
		}
		channel := record.Page.Descriptor.Channel
		room := layout.MaxRecords(channel)
		if room < 1 {
			return out, fmt.Errorf("target slot cannot hold a sample for %s", channel)
		}
		out.Matched++
		for len(samples) > 0 {
			n := min(room, len(samples))
			batch := region.Batch{Channel: channel, Samples: samples[:n]}
			page, err := publishWithWait(ctx, client, batch, plan, &out)
			if err != nil {
				return out, err
			}
			out.Published++
			out.PublishedSamples += uint64(n)
			if progress != nil {
				if err := progress(Replayed{Receipt: record.Receipt, Published: page, SelectedSamples: n}); err != nil {
					return out, err
				}
			}
			samples = samples[n:]
		}
		if plan.Interval > 0 {
			if err := wait(ctx, plan.Interval); err != nil {
				return out, err
			}
		}
	}
	return out, nil
}

func (p ReplayPlan) match(record Record) []region.Sample {
	r := record.Receipt
	if p.Source != "" && p.Source != r.Source {
		return nil
	}
	if r.Sequence < p.FromSequence || r.Sequence > p.ThroughSequence {
		return nil
	}
	return p.Selection.Samples(record.Page)
}

func publishWithWait(ctx context.Context, client control.Client, batch region.Batch, plan ReplayPlan, result *ReplayResult) (region.Descriptor, error) {
	deadline := time.Now().Add(plan.RetryFor)
	for {
		response, err := client.Call(ctx, control.Request{Op: control.Publish, Batch: &batch})
		if err == nil {
			if response.Page == nil {
				return region.Descriptor{}, fmt.Errorf("target omitted the published page")
			}
			return *response.Page, nil
		}
		var problem *producer.Problem
		if !errors.As(err, &problem) || problem.Code != producer.Pinned || time.Now().After(deadline) {
			return region.Descriptor{}, err
		}
		result.CapacityWaits++
		if err := wait(ctx, min(plan.RetryDelay, time.Until(deadline))); err != nil {
			return region.Descriptor{}, err
		}
	}
}
