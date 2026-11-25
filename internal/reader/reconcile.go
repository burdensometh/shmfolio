package reader

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

type AuditOptions struct {
	First      uint64
	Through    uint64
	Limit      int
	Samples    bool
	Attempts   int
	RetryDelay time.Duration
}

type CheckedPage struct {
	Expected region.Descriptor `json:"expected"`
	Outcome  string            `json:"outcome"`
	Samples  int               `json:"samples,omitempty"`
	Error    string            `json:"error,omitempty"`
}

type AuditReport struct {
	Attempt        int           `json:"attempt"`
	WriterInstance string        `json:"writer_instance"`
	Generation     uint64        `json:"generation"`
	InitialHead    uint64        `json:"initial_head"`
	FinalHead      uint64        `json:"final_head"`
	Comparable     bool          `json:"comparable"`
	WouldRead      int           `json:"would_read"`
	Verified       int           `json:"verified"`
	Departed       int           `json:"departed"`
	Unstable       int           `json:"unstable"`
	Invalid        int           `json:"invalid"`
	Checked        []CheckedPage `json:"checked"`
}

func (o AuditOptions) validate() error {
	if o.First == 0 || o.Through < o.First || o.Limit < 1 || o.Limit > region.MaxSlots ||
		o.Attempts < 1 || o.Attempts > 20 || o.RetryDelay < 0 {
		return fmt.Errorf("invalid audit extent or retry budget")
	}
	return nil
}

func Audit(ctx context.Context, client control.Client, options AuditOptions, report func(AuditReport) error) error {
	if err := options.validate(); err != nil {
		return err
	}
	cache := NewCache(2)
	defer cache.Close()
	for n := 1; n <= options.Attempts; n++ {
		out, err := auditOnce(ctx, client, cache, options)
		if err != nil {
			return err
		}
		out.Attempt = n
		if err := report(out); err != nil {
			return err
		}
		if out.Comparable && out.Invalid == 0 && out.Unstable == 0 {
			return nil
		}
		if n == options.Attempts {
			return fmt.Errorf("audit did not get a clean, comparable view within %d attempts", n)
		}
		if err := pauseAudit(ctx, options.RetryDelay); err != nil {
			return err
		}
	}
	return nil
}

func auditOnce(ctx context.Context, client control.Client, cache *Cache, options AuditOptions) (AuditReport, error) {
	initial, err := auditStatus(ctx, client)
	if err != nil {
		return AuditReport{}, err
	}
	want, err := auditInventory(ctx, client)
	if err != nil {
		return AuditReport{}, err
	}
	out := AuditReport{
		WriterInstance: initial.Instance, Generation: initial.Generation.ID, InitialHead: initial.NextSequence,
		Checked: make([]CheckedPage, 0, min(options.Limit, len(want))),
	}
	if !slices.IsSortedFunc(want, bySequence) {
		return out, fmt.Errorf("logical inventory was not in sequence order")
	}
	for _, entry := range want {
		if entry.Sequence < options.First || entry.Sequence > options.Through {
			continue
		}
		if out.WouldRead == options.Limit {
			break
		}
		if err := ctx.Err(); err != nil {
			return out, err
		}
		out.WouldRead++
		out.Checked = append(out.Checked, checkPage(cache, entry, options.Samples))
	}
	got, err := auditInventory(ctx, client)
	if err != nil {
		return out, err
	}
	final, err := auditStatus(ctx, client)
	if err != nil {
		return out, err
	}
	out.FinalHead = final.NextSequence
	out.Comparable = initial.Instance == final.Instance && initial.Generation.ID == final.Generation.ID &&
		initial.NextSequence == final.NextSequence && slices.Equal(want, got)
	out.reconcile(got)
	return out, nil
}

func bySequence(a, b region.Descriptor) int {
	if a.Sequence < b.Sequence {
		return -1
	}
	if a.Sequence > b.Sequence {
		return 1
	}
	return 0
}

func checkPage(cache *Cache, desc region.Descriptor, samples bool) CheckedPage {
	out := CheckedPage{Expected: desc, Outcome: "verified"}
	result, err := cache.Read(desc, samples)
	if err == nil && samples {
		err = ValidatePage(result)
	}
	switch {
	case err == nil:
		out.Samples = len(result.Samples)
	case errors.Is(err, region.ErrChanged), errors.Is(err, region.ErrEmpty), errors.Is(err, fs.ErrNotExist):
		out.Outcome = "unstable"
		out.Error = err.Error()
	default:
		out.Outcome = "invalid"
		out.Error = err.Error()
	}
	return out
}

func (out *AuditReport) reconcile(latest []region.Descriptor) {
	for i := range out.Checked {
		item := &out.Checked[i]
		if item.Outcome == "verified" {
			out.Verified++
			continue
		}
		_, found := slices.BinarySearchFunc(latest, item.Expected, compareDescriptor)
		if !found || item.Expected.Generation != out.Generation {
			item.Outcome = "departed"
			out.Departed++
			continue
		}
		if item.Outcome == "unstable" {
			out.Unstable++
		} else {
			out.Invalid++
		}
	}
}

func compareDescriptor(a, b region.Descriptor) int {
	if n := bySequence(a, b); n != 0 {
		return n
	}
	if a.Generation < b.Generation {
		return -1
	}
	if a.Generation > b.Generation {
		return 1
	}
	return 0
}

func auditStatus(ctx context.Context, client control.Client) (producer.Status, error) {
	r, err := client.Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		return producer.Status{}, err
	}
	if r.Status == nil {
		return producer.Status{}, fmt.Errorf("status response omitted data")
	}
	return *r.Status, nil
}

func auditInventory(ctx context.Context, client control.Client) ([]region.Descriptor, error) {
	r, err := client.Call(ctx, control.Request{Op: control.Inventory})
	if err != nil {
		return nil, err
	}
	if r.Inventory == nil {
		return nil, fmt.Errorf("inventory response omitted data")
	}
	return *r.Inventory, nil
}

func pauseAudit(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
