package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
	"shmfolio/internal/workload"
)

func (a application) emit(ctx context.Context, args []string) error {
	flags := a.flags("emit")
	var e endpoint
	e.add(flags)
	channel := flags.String("channel", "temperature", "measurement channel")
	pages := flags.Int("pages", 1, "pages to publish")
	samples := flags.Int("samples", 4, "samples in each page")
	first := flags.Int64("first", 1000, "base sample index")
	interval := flags.Duration("interval", 0, "time between page publications")
	multi := flags.Bool("multi", false, "submit pages in one request")
	if err := parse(flags, args); err != nil {
		return err
	}
	if !region.ValidChannel(*channel) || *pages < 1 || *pages > 1000000 || *samples < 1 ||
		*samples > 16384 || *first < 0 || *first > 1<<50 || *interval < 0 {
		return fmt.Errorf("invalid synthetic workload")
	}
	if *multi && (*pages > producer.MaxPublishPages || *pages**samples > 120000 || *interval != 0) {
		return fmt.Errorf("invalid multi-page request width or interval")
	}
	cfg := workload.Pattern{Channel: *channel, Samples: *samples, First: *first}
	encoder := json.NewEncoder(a.stdout)
	client := e.client()
	if *multi {
		batches := make([]region.Batch, *pages)
		for i := range batches {
			batches[i] = cfg.Page(i)
		}
		response, err := client.Call(ctx, control.Request{Op: control.PublishMany, Batches: batches})
		if err != nil {
			return err
		}
		if err := encoder.Encode(response); err != nil {
			return err
		}
		if response.Publication == nil {
			return fmt.Errorf("publish response omitted the committed pages")
		}
		if response.Publication.Failure != nil {
			return response.Publication.Failure
		}
		return nil
	}
	stream, err := client.Dial(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	for i := 0; i < *pages; i++ {
		batch := cfg.Page(i)
		response, callErr := stream.Call(ctx, control.Request{Op: control.Publish, Batch: &batch})
		if response.Protocol != 0 {
			if err := encoder.Encode(response); err != nil {
				return err
			}
		}
		if callErr != nil {
			return callErr
		}
		if *interval > 0 && i+1 < *pages {
			if err := wait(ctx, *interval); err != nil {
				return err
			}
		}
	}
	return nil
}

type IngestResult struct {
	Line  int                `json:"line"`
	Page  *region.Descriptor `json:"page,omitempty"`
	Error string             `json:"error,omitempty"`
}

func (a application) ingest(ctx context.Context, args []string) error {
	flags := a.flags("ingest")
	var e endpoint
	e.add(flags)
	source := flags.String("input", "-", "newline-delimited batch JSON or -")
	keepGoing := flags.Bool("continue", false, "continue after input or publication error")
	if err := parse(flags, args); err != nil {
		return err
	}
	input, closeInput, err := inputArg(a.stdin, *source)
	if err != nil {
		return err
	}
	defer closeInput()
	stream, err := e.client().Dial(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	encoder := json.NewEncoder(a.stdout)
	var invalid, line int
	for scanner.Scan() {
		line++
		if len(bytes.TrimSpace(scanner.Bytes())) == 0 {
			continue
		}
		entry := IngestResult{Line: line}
		var batch region.Batch
		err := control.Decode(scanner.Bytes(), &batch)
		if err == nil {
			var response control.Response
			response, err = stream.Call(ctx, control.Request{Op: control.Publish, Batch: &batch})
			entry.Page = response.Page
		}
		if err != nil {
			entry.Error = err.Error()
			invalid++
		}
		if err := encoder.Encode(entry); err != nil {
			return err
		}
		if err != nil {
			var problem *producer.Problem
			if !*keepGoing || ctx.Err() != nil || (entry.Page != nil && !errors.As(err, &problem)) {
				return fmt.Errorf("input line %d: %w", line, err)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if invalid != 0 {
		return fmt.Errorf("%d input lines failed", invalid)
	}
	return nil
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
