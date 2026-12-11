package reader

import (
	"context"
	"fmt"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
)

// Snapshot is a client handle to one fixed server-side inspection view.
type Snapshot struct {
	client control.Client
	Info   producer.SnapshotInfo
}

// OpenSnapshot creates a fixed read-only physical-ring view. The snapshot is
// independent of subscriber sessions and loan quotas; close it when the
// segmented inspection is finished to release the frozen image.
func OpenSnapshot(ctx context.Context, client control.Client, label string) (*Snapshot, error) {
	response, err := client.Call(ctx, control.Request{Op: control.SnapshotOpenOp, Label: label})
	if err != nil {
		return nil, err
	}
	info := response.Snapshot
	if info == nil {
		info = response.View
	}
	if info == nil {
		return nil, fmt.Errorf("snapshot response omitted the view")
	}
	if info.Ticket == "" {
		return nil, fmt.Errorf("snapshot response omitted the ticket")
	}
	return &Snapshot{client: client, Info: *info}, nil
}

// Segment fetches one segment of the frozen view starting at slot from.
func (s *Snapshot) Segment(ctx context.Context, from, count int) (producer.SnapshotSegment, error) {
	response, err := s.client.Call(ctx, control.Request{
		Op: control.SnapshotSegmentOp, Session: s.Info.Ticket, From: from, Count: count,
	})
	if err != nil {
		return producer.SnapshotSegment{}, err
	}
	segment := response.SnapshotSegment
	if segment == nil {
		segment = response.Segment
	}
	if segment == nil {
		return producer.SnapshotSegment{}, fmt.Errorf("snapshot segment response omitted data")
	}
	return *segment, nil
}

// SnapshotSegment fetches one segment for an existing ticket without opening a
// handle. It supports the stateless `snapshot segment` CLI subcommand.
func SnapshotSegment(ctx context.Context, client control.Client, ticket string, from, count int) (producer.SnapshotSegment, error) {
	s := &Snapshot{client: client, Info: producer.SnapshotInfo{Ticket: ticket}}
	return s.Segment(ctx, from, count)
}

// Close releases the server-side snapshot resources. It is safe to call once.
func (s *Snapshot) Close(ctx context.Context) error {
	_, err := s.client.Call(ctx, control.Request{
		Op: control.SnapshotCloseOp, Session: s.Info.Ticket,
	})
	return err
}

// WalkOptions controls a full segmented inspection of one fixed view.
type WalkOptions struct {
	From        int // first physical slot (zero-based)
	Count       int // number of slots to inspect; zero means through the last slot
	SegmentSize int // slots per control round trip; zero uses the store default
	Label       string
}

// SnapshotReport is the aggregated result of walking every requested segment of
// a single frozen view.
type SnapshotReport struct {
	Snapshot      producer.SnapshotInfo      `json:"snapshot"`
	Segments      []producer.SnapshotSegment `json:"segments"`
	CheckedSlots  int                        `json:"checked_slots"`
	Present       int                        `json:"present"`
	Empty         int                        `json:"empty"`
	Invalid       int                        `json:"invalid"`
	ChecksumValid int                        `json:"checksum_valid"`
	Clean         bool                       `json:"clean"`
}

// WalkSnapshot opens one view, verifies the requested slot range in segments,
// aggregates the verdicts and closes the view even when a segment fails. The
// returned report describes one consistent ring instant regardless of writer
// turnover during the walk.
func WalkSnapshot(ctx context.Context, client control.Client, options WalkOptions) (SnapshotReport, error) {
	if options.From < 0 || options.Count < 0 || options.SegmentSize < 0 {
		return SnapshotReport{}, fmt.Errorf("invalid snapshot walk range")
	}
	view, err := OpenSnapshot(ctx, client, options.Label)
	if err != nil {
		return SnapshotReport{}, err
	}
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	defer func() { _ = view.Close(closeCtx) }()

	total := view.Info.TotalSlots
	end := total
	if options.Count > 0 {
		end = min(options.From+options.Count, total)
	}
	if options.From > total {
		return SnapshotReport{}, fmt.Errorf("snapshot start %d is outside %d slots", options.From, total)
	}
	width := options.SegmentSize
	if width <= 0 {
		width = producer.DefaultSnapshotSegment
	}
	report := SnapshotReport{Snapshot: view.Info, Segments: make([]producer.SnapshotSegment, 0)}
	for from := options.From; from < end; {
		count := min(width, end-from)
		segment, err := view.Segment(ctx, from, count)
		if err != nil {
			return report, err
		}
		report.Segments = append(report.Segments, segment)
		report.CheckedSlots += segment.Returned
		report.Present += segment.Present
		report.Empty += segment.Empty
		report.Invalid += segment.Invalid
		report.ChecksumValid += segment.Checksum
		from = segment.Next
		if segment.Returned == 0 {
			break
		}
	}
	report.Clean = report.Invalid == 0
	return report, nil
}
