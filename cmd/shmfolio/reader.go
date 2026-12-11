package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/observe"
	"shmfolio/internal/producer"
	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

type readingOptions struct {
	endpoint
	subscriber string
	session    string
	start      uint64
	slots      int
	ack        bool
	detach     bool
}

func (o *readingOptions) add(flags *flag.FlagSet) {
	o.endpoint.add(flags)
	flags.StringVar(&o.subscriber, "subscriber", "local-console", "subscriber name")
	flags.StringVar(&o.session, "session", "", "resume an existing ticket")
	flags.Uint64Var(&o.start, "next", 0, "start at sequence (zero follows current head)")
	flags.IntVar(&o.slots, "count", 1, "maximum pages per loan")
	flags.BoolVar(&o.ack, "ack", false, "acknowledge the last successfully read page")
	flags.BoolVar(&o.detach, "detach", false, "leave subscriber registered after reading")
}

func (o readingOptions) close(ctx context.Context, s *reader.Subscriber) error {
	if o.detach {
		return s.Detach()
	}
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	return s.Close(closing)
}

func (a application) capture(ctx context.Context, args []string) (result error) {
	flags := a.flags("capture")
	var o readingOptions
	o.add(flags)
	hold := flags.Duration("hold", 0, "retain loan for this time after the first read")
	repeat := flags.Bool("reread", false, "read from the same mapping again before returning")
	if err := parse(flags, args); err != nil {
		return err
	}
	s, err := reader.Open(ctx, o.client(), o.subscriber, o.session, o.start)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, o.close(ctx, s)) }()
	loan, err := s.Borrow(ctx, o.slots)
	if err != nil {
		return err
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		result = errors.Join(result, s.Return(clean, loan.Token))
	}()
	out := json.NewEncoder(a.stdout)
	if err := readDelivery(out, s, loan); err != nil {
		return err
	}
	if *hold > 0 {
		if err := wait(ctx, *hold); err != nil {
			return err
		}
	}
	if *repeat && len(loan.Pages) > 0 {
		if err := readDelivery(out, s, loan); err != nil {
			return err
		}
	}
	if o.ack && len(loan.Pages) > 0 {
		return s.Ack(ctx, loan.Pages[len(loan.Pages)-1].Sequence)
	}
	return nil
}

func readDelivery(out *json.Encoder, s *reader.Subscriber, loan producer.Loan) error {
	delivery, err := s.Read(loan)
	if err != nil {
		return err
	}
	return out.Encode(delivery)
}

func (a application) follow(ctx context.Context, args []string) (result error) {
	flags := a.flags("follow")
	var o readingOptions
	o.add(flags)
	interval := flags.Duration("interval", 100*time.Millisecond, "idle poll interval")
	maxDeliveries := flags.Int("deliveries", 0, "stop after this many nonempty deliveries")
	duration := flags.Duration("duration", 0, "stop following after this time")
	if err := parse(flags, args); err != nil {
		return err
	}
	parent := ctx
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	s, err := reader.Open(ctx, o.client(), o.subscriber, o.session, o.start)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, o.close(ctx, s)) }()
	out := json.NewEncoder(a.stdout)
	err = s.Follow(ctx, reader.FollowOptions{Count: o.slots, Interval: *interval, MaxDeliveries: *maxDeliveries, Ack: o.ack},
		func(delivery reader.Delivery) error { return out.Encode(delivery) })
	if errors.Is(err, context.DeadlineExceeded) && parent.Err() == nil && ctx.Err() != nil {
		return nil
	}
	return err
}

func (a application) page(args []string) error {
	flags := a.flags("page")
	input := flags.String("descriptor", "-", "page descriptor JSON or -")
	headerOnly := flags.Bool("header", false, "validate physical header without returning samples")
	if err := parse(flags, args); err != nil {
		return err
	}
	in, closeInput, err := inputArg(a.stdin, *input)
	if err != nil {
		return err
	}
	defer closeInput()
	raw, err := readLimit(in, 1<<20)
	if err != nil {
		return err
	}
	var desc region.Descriptor
	if err := control.Decode(raw, &desc); err != nil {
		return err
	}
	cache := reader.NewCache(1)
	defer cache.Close()
	page, err := cache.Read(desc, !*headerOnly)
	if err != nil {
		return err
	}
	return json.NewEncoder(a.stdout).Encode(page)
}

func (a application) inspect(ctx context.Context, args []string) error {
	// `inspect snapshot ...` / `inspect view ...` routes to the fixed-view
	// segmented command family.
	if len(args) > 0 && (args[0] == "snapshot" || args[0] == "view") {
		return a.snapshotCmd(ctx, args[1:])
	}
	flags := a.flags("inspect")
	var e endpoint
	e.add(flags)
	path := flags.String("path", "", "region path (the writer's current region by default)")
	layout := layoutFlags(flags, 16)
	first := flags.Int("from", 0, "first physical slot")
	count := flags.Int("count", 0, "number of slots, zero reads remaining slots")
	snapshot := flags.Bool("snapshot", false, "inspect one fixed server-side snapshot view in segments")
	viewAlias := flags.Bool("view", false, "alias for -snapshot")
	segment := flags.Int("segment", 0, "segment width for -snapshot (default 16)")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *snapshot || *viewAlias {
		width := *segment
		if width == 0 {
			width = 16
		}
		report, err := reader.WalkSnapshot(ctx, e.client(), reader.WalkOptions{
			From: *first, Count: *count, SegmentSize: width,
		})
		if err != nil {
			return err
		}
		return json.NewEncoder(a.stdout).Encode(report)
	}
	if *path == "" {
		response, err := e.client().Call(ctx, control.Request{Op: control.Status})
		if err != nil {
			return err
		}
		if response.Status == nil {
			return fmt.Errorf("status response omitted region information")
		}
		*path = response.Status.Generation.Path
		*layout = response.Status.Generation.Layout
	}
	if *first < 0 || *first >= layout.Slots || *count < 0 {
		return fmt.Errorf("invalid slot interval")
	}
	if *count == 0 {
		*count = layout.Slots - *first
	}
	mapping, err := region.Open(*path, *layout)
	if err != nil {
		return err
	}
	defer mapping.Close()
	physical, err := observe.Inspect(mapping, *first, *count)
	if err != nil {
		return err
	}
	return json.NewEncoder(a.stdout).Encode(physical)
}
