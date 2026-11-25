package workload

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

type Plan struct {
	Writers        int
	Readers        int
	PagesPerWriter int
	SamplesPerPage int
	BorrowPages    int
	Poll           time.Duration
	Hold           time.Duration
	Retry          time.Duration
	Drain          time.Duration
	Prefix         string
}

type WriterStats struct {
	Name          string `json:"name"`
	Pages         int    `json:"pages"`
	Blocked       int    `json:"blocked"`
	FirstSequence uint64 `json:"first_sequence"`
	LastSequence  uint64 `json:"last_sequence"`
	ElapsedNS     int64  `json:"elapsed_ns"`
}

type ReaderStats struct {
	Name         string `json:"name"`
	Pages        int    `json:"pages"`
	Samples      int    `json:"samples"`
	Missing      uint64 `json:"missing"`
	Borrows      int    `json:"borrows"`
	LastSequence uint64 `json:"last_sequence"`
	Drained      bool   `json:"drained"`
}

type Summary struct {
	StartSequence uint64        `json:"start_sequence"`
	EndSequence   uint64        `json:"end_sequence"`
	Generation    uint64        `json:"generation"`
	ElapsedNS     int64         `json:"elapsed_ns"`
	Writers       []WriterStats `json:"writers"`
	Readers       []ReaderStats `json:"readers"`
}

func (p Plan) Validate() error {
	if p.Writers < 1 || p.Writers > 32 || p.Readers < 1 || p.Readers > 64 ||
		p.PagesPerWriter < 1 || p.PagesPerWriter > 1000000 ||
		p.SamplesPerPage < 1 || p.SamplesPerPage > 4096 ||
		p.BorrowPages < 1 || p.BorrowPages > producer.MaxBorrowPages ||
		p.Poll <= 0 || p.Retry <= 0 || p.Drain <= 0 || p.Hold < 0 || len(p.Prefix) > 22 ||
		!region.ValidChannel(p.Prefix) {
		return fmt.Errorf("invalid workload geometry or timing")
	}
	return nil
}

func Run(ctx context.Context, client control.Client, plan Plan) (Summary, error) {
	if err := plan.Validate(); err != nil {
		return Summary{}, err
	}
	response, err := client.Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		return Summary{}, err
	}
	if response.Status == nil {
		return Summary{}, fmt.Errorf("missing workload start position")
	}
	status := response.Status
	if plan.Hold >= time.Duration(status.Limits.LeaseTTLNS) {
		return Summary{}, fmt.Errorf("hold must be shorter than the page lease")
	}
	if plan.Readers+len(status.Sessions) > status.Limits.Sessions {
		return Summary{}, fmt.Errorf("workload exceeds available subscriber slots")
	}
	started := time.Now()
	out := Summary{StartSequence: status.NextSequence, Generation: status.Generation.ID,
		Writers: make([]WriterStats, plan.Writers), Readers: make([]ReaderStats, plan.Readers)}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	inputs := make([]*reader.Subscriber, 0, plan.Readers)
	for i := 0; i < plan.Readers; i++ {
		name := fmt.Sprintf("%s-r%02d", plan.Prefix, i)
		sub, err := reader.Open(ctx, client, name, "", out.StartSequence)
		if err != nil {
			for _, prior := range inputs {
				_ = closeSubscriber(ctx, prior)
			}
			return out, err
		}
		inputs = append(inputs, sub)
	}
	var workers sync.WaitGroup
	end := make(chan uint64, plan.Readers)
	for i, sub := range inputs {
		workers.Add(1)
		go func() {
			defer workers.Done()
			out.Readers[i] = ReaderStats{Name: sub.Position().Subscriber}
			err := consume(ctx, sub, plan, &out.Readers[i], end)
			if err := errors.Join(err, closeSubscriber(ctx, sub)); err != nil {
				cancel(err)
			}
		}()
	}
	var publishers sync.WaitGroup
	for i := range plan.Writers {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			name := fmt.Sprintf("%s-w%02d", plan.Prefix, i)
			pattern := Pattern{Channel: name, Samples: plan.SamplesPerPage, First: int64(i+1) * 1000000000}
			stats, err := produce(ctx, client, plan, pattern)
			out.Writers[i] = stats
			if err != nil {
				cancel(err)
			}
		}()
	}
	publishers.Wait()
	var last uint64
	for _, worker := range out.Writers {
		last = max(last, worker.LastSequence)
	}
	for range inputs {
		end <- last
	}
	workers.Wait()
	out.EndSequence = last
	out.ElapsedNS = time.Since(started).Nanoseconds()
	return out, context.Cause(ctx)
}

func produce(ctx context.Context, client control.Client, plan Plan, pattern Pattern) (out WriterStats, result error) {
	out.Name = pattern.Channel
	started := time.Now()
	defer func() { out.ElapsedNS = time.Since(started).Nanoseconds() }()
	stream, err := client.Dial(ctx)
	if err != nil {
		return out, err
	}
	defer stream.Close()
	for i := 0; i < plan.PagesPerWriter; i++ {
		batch := pattern.Page(i)
		for {
			response, err := stream.Call(ctx, control.Request{Op: control.Publish, Batch: &batch})
			if err != nil {
				var problem *producer.Problem
				if !errors.As(err, &problem) || problem.Code != producer.Pinned {
					return out, err
				}
				out.Blocked++
				if err := pause(ctx, plan.Retry); err != nil {
					return out, err
				}
				continue
			}
			if response.Page == nil {
				return out, fmt.Errorf("missing publish descriptor")
			}
			out.Pages++
			if out.FirstSequence == 0 {
				out.FirstSequence = response.Page.Sequence
			}
			out.LastSequence = response.Page.Sequence
			break
		}
	}
	return out, nil
}

func consume(ctx context.Context, sub *reader.Subscriber, plan Plan, stats *ReaderStats, end <-chan uint64) error {
	var goal uint64
	var drain time.Time
	var goalSet bool
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !goalSet {
			select {
			case goal = <-end:
				goalSet = true
				drain = time.Now().Add(plan.Drain)
			default:
			}
		}
		if goalSet && sub.Position().Next > goal {
			stats.Drained = true
			return nil
		}
		if goalSet && time.Now().After(drain) {
			return fmt.Errorf("reader %s timed out before sequence %d", stats.Name, goal)
		}
		loan, err := sub.Borrow(ctx, plan.BorrowPages)
		if err != nil {
			return err
		}
		stats.Missing += loan.Missing
		if len(loan.Pages) == 0 {
			if err := pause(ctx, plan.Poll); err != nil {
				return err
			}
			continue
		}
		stats.Borrows++
		delivery, err := sub.Read(loan)
		if err == nil {
			err = account(stats, delivery)
		}
		if err == nil && plan.Hold > 0 {
			err = pause(ctx, plan.Hold)
		}
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		releaseErr := sub.Return(clean, loan.Token)
		cancel()
		if err := errors.Join(err, releaseErr); err != nil {
			return err
		}
	}
}

func account(stats *ReaderStats, delivery reader.Delivery) error {
	order := make([]uint64, 0, len(delivery.Pages))
	for _, page := range delivery.Pages {
		if len(page.Samples) != int(page.Descriptor.Count) || page.Descriptor.Sequence <= stats.LastSequence {
			return fmt.Errorf("reader %s received inconsistent page %d", stats.Name, page.Descriptor.Sequence)
		}
		order = append(order, page.Descriptor.Sequence)
		stats.Samples += len(page.Samples)
	}
	if !slices.IsSorted(order) {
		return fmt.Errorf("reader %s received out-of-order pages", stats.Name)
	}
	stats.LastSequence = order[len(order)-1]
	stats.Pages += len(order)
	return nil
}

func closeSubscriber(ctx context.Context, sub *reader.Subscriber) error {
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	return sub.Close(deadline)
}

func pause(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
