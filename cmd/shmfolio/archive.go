package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"shmfolio/internal/archive"
	"shmfolio/internal/observe"
	"shmfolio/internal/reader"
)

func (a application) archive(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(a.stderr, "archive record | list | summarize | replay")
		return nil
	}
	switch args[0] {
	case "record":
		return a.recordArchive(ctx, args[1:])
	case "list":
		return a.listArchive(args[1:])
	case "summarize":
		return a.summarizeArchive(args[1:])
	case "replay":
		return a.replayArchive(ctx, args[1:])
	default:
		return fmt.Errorf("unknown archive operation %q", args[0])
	}
}

func (a application) recordArchive(ctx context.Context, args []string) (result error) {
	flags := a.flags("archive record")
	var e endpoint
	e.add(flags)
	path := flags.String("output", "capture.sfa", "capture archive")
	subscriber := flags.String("subscriber", "archive", "subscriber name")
	start := flags.Uint64("next", 0, "first source sequence, defaults to archive continuation")
	pages := flags.Int("pages", 0, "maximum pages to record")
	borrow := flags.Int("count", 4, "maximum pages per loan")
	poll := flags.Duration("poll", 100*time.Millisecond, "interval while following an empty source")
	duration := flags.Duration("duration", 0, "time limit")
	live := flags.Bool("live", false, "stay subscribed after reaching the current head")
	sync := flags.Bool("sync", true, "sync each captured page before acknowledging")
	recover := flags.Bool("recover-tail", false, "discard the final incomplete frame before appending")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *duration < 0 {
		return fmt.Errorf("invalid duration")
	}
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	out, err := archive.OpenWriter(*path, *recover)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, out.Close()) }()
	observation, err := archive.Capture(ctx, e.client(), out, archive.CaptureOptions{
		Subscriber: *subscriber, Start: *start, BorrowPages: *borrow, Pages: *pages, Poll: *poll, Sync: *sync, Live: *live,
	})
	if *duration > 0 && errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
		err = nil
	}
	return errors.Join(err, json.NewEncoder(a.stdout).Encode(observation))
}

type archiveQuery struct {
	path      string
	source    string
	from      uint64
	through   uint64
	channel   string
	timeRange reader.TimeRange
	sensors   string
	limit     int
}

func (q *archiveQuery) add(flags *flag.FlagSet) {
	flags.StringVar(&q.path, "input", "capture.sfa", "input archive")
	flags.StringVar(&q.source, "source", "", "exact writer instance ID")
	flags.Uint64Var(&q.from, "from", 1, "first included source sequence")
	flags.Uint64Var(&q.through, "through", ^uint64(0), "last included source sequence")
	flags.StringVar(&q.channel, "channel", "", "measurement channel filter")
	flags.Int64Var(&q.timeRange.FromNS, "from-ns", 0, "first included measurement timestamp")
	flags.Int64Var(&q.timeRange.ThroughNS, "through-ns", 1<<63-1, "last included measurement timestamp")
	flags.StringVar(&q.sensors, "sensors", "", "comma-separated sensor IDs")
	flags.IntVar(&q.limit, "limit", 0, "maximum matching frames")
}

func (q archiveQuery) selection() (reader.Selection, error) {
	s := reader.Selection{Channel: q.channel, Time: q.timeRange}
	if q.from > q.through || q.limit < 0 {
		return s, fmt.Errorf("invalid archive sequence or frame count")
	}
	if q.sensors != "" {
		for _, raw := range strings.Split(q.sensors, ",") {
			id, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 32)
			if err != nil {
				return s, fmt.Errorf("sensor ID %q: %w", raw, err)
			}
			s.Sensors = append(s.Sensors, uint32(id))
		}
	}
	return s, s.Validate()
}

func (q archiveQuery) allows(record archive.Record) bool {
	return (q.source == "" || q.source == record.Receipt.Source) &&
		q.from <= record.Receipt.Sequence && record.Receipt.Sequence <= q.through
}

func (a application) listArchive(args []string) error {
	flags := a.flags("archive list")
	var q archiveQuery
	q.add(flags)
	samples := flags.Bool("samples", false, "include matching measurement samples")
	if err := parse(flags, args); err != nil {
		return err
	}
	selectSamples, err := q.selection()
	if err != nil {
		return err
	}
	input, err := archive.Open(q.path)
	if err != nil {
		return err
	}
	defer input.Close()
	out := json.NewEncoder(a.stdout)
	type listed struct {
		Offset     int64          `json:"offset"`
		CapturedNS int64          `json:"captured_ns"`
		Receipt    reader.Receipt `json:"receipt"`
		Count      int            `json:"selected_samples"`
		Samples    any            `json:"samples,omitempty"`
	}
	for n := 0; q.limit == 0 || n < q.limit; {
		pos := input.Offset()
		frame, err := input.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if !q.allows(frame) {
			continue
		}
		selected := selectSamples.Samples(frame.Page)
		if len(selected) == 0 {
			continue
		}
		entry := listed{Offset: pos, CapturedNS: frame.CapturedNS, Receipt: frame.Receipt, Count: len(selected)}
		if *samples {
			entry.Samples = selected
		}
		if err := out.Encode(entry); err != nil {
			return err
		}
		n++
	}
	return nil
}

func (a application) summarizeArchive(args []string) error {
	flags := a.flags("archive summarize")
	var q archiveQuery
	q.add(flags)
	width := flags.Duration("bucket", 0, "measurement time bucket size")
	series := flags.Int("max-series", 4096, "aggregate series memory bound")
	buckets := flags.Int("max-buckets", 16384, "aggregate bucket memory bound")
	if err := parse(flags, args); err != nil {
		return err
	}
	selectSamples, err := q.selection()
	if err != nil {
		return err
	}
	input, err := archive.Open(q.path)
	if err != nil {
		return err
	}
	defer input.Close()
	book, err := observe.NewMeasurementBook(int64(*width), *series, *buckets)
	if err != nil {
		return err
	}
	for n := 0; q.limit == 0 || n < q.limit; {
		frame, err := input.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if !q.allows(frame) {
			continue
		}
		selected := selectSamples.Samples(frame.Page)
		if err := book.Add(frame.Page.Descriptor.Channel, selected); err != nil {
			return err
		}
		if len(selected) > 0 {
			n++
		}
	}
	summary, err := book.Summary()
	if err != nil {
		return err
	}
	return json.NewEncoder(a.stdout).Encode(summary)
}

func (a application) replayArchive(ctx context.Context, args []string) error {
	flags := a.flags("archive replay")
	var q archiveQuery
	q.add(flags)
	var e endpoint
	e.add(flags)
	interval := flags.Duration("interval", 0, "wait between original pages")
	retry := flags.Duration("retry", 10*time.Millisecond, "retry interval during page pressure")
	retryFor := flags.Duration("retry-for", 2*time.Second, "retry budget when all slots are borrowed")
	if err := parse(flags, args); err != nil {
		return err
	}
	selectSamples, err := q.selection()
	if err != nil {
		return err
	}
	input, err := archive.Open(q.path)
	if err != nil {
		return err
	}
	defer input.Close()
	out := json.NewEncoder(a.stdout)
	result, err := archive.Replay(ctx, input, e.client(), archive.ReplayPlan{
		Source: q.source, FromSequence: q.from, ThroughSequence: q.through, Selection: selectSamples,
		Limit: q.limit, Interval: *interval, RetryDelay: *retry, RetryFor: *retryFor,
	}, func(replayed archive.Replayed) error { return out.Encode(replayed) })
	return errors.Join(err, out.Encode(result))
}
