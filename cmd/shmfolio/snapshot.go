package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/reader"
)

const snapshotUsage = `snapshot   Pin one read-only view of the physical ring and verify slots in segments

Usage:
  shmfolio snapshot [-socket PATH] [-segment N] [-from SLOT] [-count N] [-pretty] [-strict]
      Open a fixed snapshot, walk the slot range in segments and print one report.
      The view is released when the walk finishes (use -keep to leave it alive).
  shmfolio snapshot open [-socket PATH] [-label TEXT]
      Create a snapshot and print its ticket and fixed layout.
  shmfolio snapshot segment -session TICKET [-from SLOT] [-count N]
      Verify one segment of an existing snapshot ticket.
  shmfolio snapshot close -session TICKET
      Release a snapshot and its frozen image.

The snapshot is a private frozen image: the writer keeps advancing, ordinary
subscriber sessions and their loan quotas are untouched, and close (or the
snapshot TTL) frees the view resources.
`

func (a application) snapshotCmd(ctx context.Context, args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			fmt.Fprint(a.stderr, snapshotUsage)
			return nil
		case "open":
			return a.snapshotOpen(ctx, args[1:])
		case "segment":
			return a.snapshotSegment(ctx, args[1:])
		case "close":
			return a.snapshotClose(ctx, args[1:])
		}
		if !strings.HasPrefix(args[0], "-") {
			return fmt.Errorf("unknown snapshot subcommand %q (open|segment|close)", args[0])
		}
	}
	return a.snapshotWalk(ctx, args)
}

func (a application) snapshotWalk(ctx context.Context, args []string) error {
	flags := a.flags("snapshot")
	var e endpoint
	e.add(flags)
	segment := flags.Int("segment", 16, "slots verified per segment request")
	batch := flags.Int("batch", 0, "alias for -segment")
	size := flags.Int("size", 0, "alias for -segment")
	from := flags.Int("from", 0, "first physical slot (zero-based)")
	count := flags.Int("count", 0, "number of slots, zero reads through the last slot")
	keep := flags.Bool("keep", false, "leave the snapshot open after the walk")
	pretty := flags.Bool("pretty", false, "indent the JSON report")
	strict := flags.Bool("strict", false, "exit non-zero when any frozen slot is invalid")
	if err := parse(flags, args); err != nil {
		return err
	}
	width := *segment
	if *batch > 0 {
		width = *batch
	}
	if *size > 0 {
		width = *size
	}
	if *from < 0 || *count < 0 || width < 1 {
		return fmt.Errorf("invalid snapshot segment range")
	}
	client := e.client()
	if *keep {
		view, err := reader.OpenSnapshot(ctx, client, "")
		if err != nil {
			return err
		}
		out := json.NewEncoder(a.stdout)
		if *pretty {
			out.SetIndent("", "  ")
		}
		return out.Encode(view.Info)
	}
	report, err := reader.WalkSnapshot(ctx, client, reader.WalkOptions{
		From: *from, Count: *count, SegmentSize: width,
	})
	if err != nil {
		return err
	}
	out := json.NewEncoder(a.stdout)
	if *pretty {
		out.SetIndent("", "  ")
	}
	if err := out.Encode(report); err != nil {
		return err
	}
	if *strict && report.Invalid != 0 {
		return fmt.Errorf("snapshot verification found %d invalid slot(s)", report.Invalid)
	}
	return nil
}

func (a application) snapshotOpen(ctx context.Context, args []string) error {
	flags := a.flags("snapshot open")
	var e endpoint
	e.add(flags)
	label := flags.String("label", "", "optional inspector label (not a subscriber name)")
	pretty := flags.Bool("pretty", false, "indent the JSON result")
	if err := parse(flags, args); err != nil {
		return err
	}
	view, err := reader.OpenSnapshot(ctx, e.client(), *label)
	if err != nil {
		return err
	}
	out := json.NewEncoder(a.stdout)
	if *pretty {
		out.SetIndent("", "  ")
	}
	return out.Encode(view.Info)
}

func (a application) snapshotSegment(ctx context.Context, args []string) error {
	flags := a.flags("snapshot segment")
	var e endpoint
	e.add(flags)
	ticket := flags.String("session", "", "snapshot ticket from 'snapshot open'")
	from := flags.Int("from", 0, "first physical slot (zero-based)")
	count := flags.Int("count", producer.DefaultSnapshotSegment, "number of slots in this segment")
	batch := flags.Int("batch", 0, "alias for -count")
	size := flags.Int("size", 0, "alias for -count")
	pretty := flags.Bool("pretty", false, "indent the JSON result")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *ticket == "" {
		return fmt.Errorf("snapshot segment needs -session TICKET")
	}
	width := *count
	if *batch > 0 {
		width = *batch
	}
	if *size > 0 {
		width = *size
	}
	segment, err := reader.SnapshotSegment(ctx, e.client(), *ticket, *from, width)
	if err != nil {
		return err
	}
	out := json.NewEncoder(a.stdout)
	if *pretty {
		out.SetIndent("", "  ")
	}
	return out.Encode(segment)
}

func (a application) snapshotClose(ctx context.Context, args []string) error {
	flags := a.flags("snapshot close")
	var e endpoint
	e.add(flags)
	ticket := flags.String("session", "", "snapshot ticket from 'snapshot open'")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *ticket == "" {
		return fmt.Errorf("snapshot close needs -session TICKET")
	}
	client := e.client()
	response, err := client.Call(ctx, control.Request{Op: control.SnapshotCloseOp, Session: *ticket})
	if err != nil {
		return err
	}
	return json.NewEncoder(a.stdout).Encode(map[string]any{
		"closed":   true,
		"ticket":   *ticket,
		"op":       response.Op,
		"protocol": response.Protocol,
	})
}
