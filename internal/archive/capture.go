package archive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/reader"
)

type CaptureOptions struct {
	Subscriber  string
	Start       uint64
	BorrowPages int
	Pages       int
	Poll        time.Duration
	Sync        bool
	Live        bool
}

type CaptureResult struct {
	WriterInstance string `json:"writer_instance"`
	Appended       int    `json:"appended"`
	Duplicate      int    `json:"duplicate"`
	Missing        uint64 `json:"missing"`
	StartSequence  uint64 `json:"start_sequence"`
	Next           uint64 `json:"next"`
	Bytes          int64  `json:"bytes"`
	Truncated      int64  `json:"truncated_bytes"`
}

func Capture(ctx context.Context, client control.Client, out *Writer, options CaptureOptions) (result CaptureResult, resultErr error) {
	if options.BorrowPages < 1 || options.BorrowPages > producer.MaxBorrowPages ||
		options.Pages < 0 || options.Poll <= 0 || options.Subscriber == "" {
		return result, fmt.Errorf("invalid capture options")
	}
	status, err := client.Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		return result, err
	}
	if status.Status == nil {
		return result, fmt.Errorf("missing source status")
	}
	instance := status.Status.Instance
	result.WriterInstance = instance
	state := out.State()
	result.Truncated = state.Truncated
	start := options.Start
	if prev := state.Tail[instance]; prev.Sequence != 0 && start == 0 {
		start = prev.Sequence + 1
	}
	// With a fresh output, finite capture starts at the current retention edge.
	if start == 0 && !options.Live {
		start = status.Status.Pool.Oldest
	}
	sub, err := reader.Open(ctx, client, options.Subscriber, "", start)
	if err != nil {
		return result, err
	}
	result.StartSequence = sub.Position().Next
	defer func() {
		deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		resultErr = errors.Join(resultErr, sub.Close(deadline))
		result.Next = sub.Position().Next
		result.Bytes = out.State().Bytes
	}()
	for options.Pages == 0 || result.Appended < options.Pages {
		width := options.BorrowPages
		if options.Pages > 0 {
			width = min(width, options.Pages-result.Appended)
		}
		loan, err := sub.Borrow(ctx, width)
		if err != nil {
			return result, err
		}
		result.Missing += loan.Missing
		if len(loan.Pages) == 0 {
			if !options.Live {
				break
			}
			if err := wait(ctx, options.Poll); err != nil {
				return result, err
			}
			continue
		}
		if err := appendLoan(ctx, out, sub, loan, options.Sync, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

func appendLoan(ctx context.Context, out *Writer, sub *reader.Subscriber, loan producer.Loan, sync bool, result *CaptureResult) (finalErr error) {
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		finalErr = errors.Join(finalErr, sub.Return(clean, loan.Token))
	}()
	delivery, err := sub.Read(loan)
	if err != nil {
		return err
	}
	for _, page := range delivery.Pages {
		record := Record{
			CapturedNS: time.Now().UnixNano(),
			Receipt:    reader.PageReceipt(result.WriterInstance, page), Page: page,
		}
		persisted, err := out.Append(record, sync)
		if err != nil {
			return err
		}
		if persisted.Duplicate {
			result.Duplicate++
		} else {
			result.Appended++
		}
	}
	return sub.Ack(ctx, delivery.Pages[len(delivery.Pages)-1].Descriptor.Sequence)
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
