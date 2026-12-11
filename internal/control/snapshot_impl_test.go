package control

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

func s161NewSnapshotStore(t *testing.T, slots int) *producer.Store {
	t.Helper()
	cfg := producer.Defaults(t.TempDir())
	cfg.Layout = region.Layout{Slots: slots, SlotBytes: 4096}
	cfg.SnapshotTTL = time.Minute
	cfg.MaxSnapshots = 4
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestS161DispatchSnapshotLifecycleAndAliases(t *testing.T) {
	store := s161NewSnapshotStore(t, 4)
	batch := region.Batch{Channel: "temp", Samples: []region.Sample{{TimeNS: 1, Reading: 1.0, Sensor: 1}}}
	if _, err := store.Publish(batch); err != nil {
		t.Fatal(err)
	}

	// Canonical open op.
	open := dispatch(store, Request{Op: SnapshotOpenOp, Label: "qa"})
	if open.Error != nil {
		t.Fatalf("open error: %+v", open.Error)
	}
	if open.Snapshot == nil || open.Snapshot.Ticket == "" {
		t.Fatalf("open response missing snapshot: %+v", open)
	}
	ticket := open.Snapshot.Ticket
	if open.View == nil || open.View.Ticket != ticket || open.SnapshotOpen == nil || open.ViewOpen == nil {
		t.Fatal("alias open payloads not populated")
	}
	if open.Op != SnapshotOpenOp {
		t.Fatalf("response must echo requested op, got %q", open.Op)
	}

	// Segment through an alias spelling with offset cursor.
	segReq := Request{Op: ViewNextOp, Session: ticket, Offset: 0, Count: 2}
	if err := segReq.Validate(); err != nil {
		t.Fatalf("alias segment validation: %v", err)
	}
	seg := dispatch(store, segReq)
	if seg.Error != nil {
		t.Fatalf("segment error: %+v", seg.Error)
	}
	if seg.SnapshotSegment == nil || seg.Segment == nil || seg.ViewSegment == nil {
		t.Fatalf("segment payloads missing: %+v", seg)
	}
	segment := seg.SnapshotSegment
	if segment.Ticket != ticket || segment.Total != 4 || segment.Returned != 2 {
		t.Fatalf("bad segment: %+v", segment)
	}
	if segment.Slots[0].State != region.SlotPresent || segment.Slots[0].Metadata == nil ||
		segment.Slots[0].Metadata.Channel != "temp" || segment.Slots[0].ChecksumOK == nil || !*segment.Slots[0].ChecksumOK {
		t.Fatalf("first slot not verified: %+v", segment.Slots[0])
	}

	// A second segment after writer turnover still matches the frozen identity.
	for n := int64(2); n <= 9; n++ {
		b := region.Batch{Channel: "temp", Samples: []region.Sample{{TimeNS: n, Reading: float64(n), Sensor: 1}}}
		if _, err := store.Publish(b); err != nil {
			t.Fatalf("publish during snapshot: %v", err)
		}
	}
	again := dispatch(store, Request{Op: SnapshotSegmentOp, Ticket: ticket, From: 0, Count: 1})
	if again.Error != nil {
		t.Fatalf("re-segment error: %+v", again.Error)
	}
	if again.SnapshotSegment.Slots[0].Sequence != 1 {
		t.Fatalf("view mixed times after turnover: %+v", again.SnapshotSegment.Slots[0])
	}

	// Validation requires a ticket for segment/close.
	if err := (Request{Op: SnapshotSegmentOp}).Validate(); err == nil {
		t.Fatal("segment without ticket must fail validation")
	}
	if err := (Request{Op: SnapshotCloseOp}).Validate(); err == nil {
		t.Fatal("close without ticket must fail validation")
	}

	// Close via alias; further segment reports snapshot_missing.
	closed := dispatch(store, Request{Op: ViewCloseOp, Session: ticket})
	if closed.Error != nil {
		t.Fatalf("close error: %+v", closed.Error)
	}
	missing := dispatch(store, Request{Op: SnapshotSegmentOp, Session: ticket, Count: 1})
	if missing.Error == nil || missing.Error.Code != producer.NoSnapshot {
		t.Fatalf("expected snapshot_missing, got %+v", missing.Error)
	}
}

func TestS161DecodeRequestToleratesForwardFields(t *testing.T) {
	var req Request
	raw := []byte(`{"op":"snapshot_segment","session":"tok","offset":2,"count":3,"future_field":true}`)
	if err := DecodeRequest(raw, &req); err != nil {
		t.Fatalf("lenient decode: %v", err)
	}
	if req.Op != SnapshotSegmentOp || req.SnapshotTicket() != "tok" || req.SegmentFrom() != 2 || req.SegmentCount() != 3 {
		t.Fatalf("decoded request wrong: %+v", req)
	}
	// The strict decoder used by `call -json` still rejects unknown fields.
	var strict Request
	if err := Decode(raw, &strict); err == nil {
		t.Fatal("strict Decode must reject unknown fields")
	}
}

func TestS161SnapshotOverUnixSocket(t *testing.T) {
	store := s161NewSnapshotStore(t, 4)
	socket := filepath.Join(t.TempDir(), "ctl.sock")
	cfg := ServerDefaults(socket)
	ready := make(chan struct{})
	cfg.Ready = func(string) { close(ready) }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveErr := make(chan error, 1)
	go func() { serveErr <- Serve(ctx, store, cfg) }()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not become ready")
	}
	client := Client{Path: socket, Timeout: 5 * time.Second}
	ping, err := client.Call(ctx, Request{Op: Ping})
	if err != nil || ping.Protocol != Protocol {
		t.Fatalf("ping: %+v %v", ping, err)
	}
	open, err := client.Call(ctx, Request{Op: SnapshotOp})
	if err != nil {
		t.Fatalf("socket snapshot open: %v", err)
	}
	if open.Snapshot == nil || open.Snapshot.Ticket == "" {
		t.Fatalf("socket open response: %+v", open)
	}
	seg, err := client.Call(ctx, Request{Op: SnapshotSegmentOp, Session: open.Snapshot.Ticket, From: 0, Count: 4})
	if err != nil {
		t.Fatalf("socket segment: %v", err)
	}
	if seg.SnapshotSegment == nil || seg.SnapshotSegment.Total != 4 || seg.SnapshotSegment.Returned != 4 {
		t.Fatalf("socket segment response: %+v", seg.SnapshotSegment)
	}
	closeResp, err := client.Call(ctx, Request{Op: SnapshotCloseOp, Session: open.Snapshot.Ticket})
	if err != nil {
		t.Fatalf("socket close: %v", err)
	}
	if closeResp.Error != nil {
		t.Fatalf("socket close error: %+v", closeResp.Error)
	}
	cancel()
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("Serve returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop after cancel")
	}
}

func TestS161SnapshotAliasSpellings(t *testing.T) {
	for op, want := range map[string]string{
		"snapshot_view":  snapActionOpen,
		"pin_view":       snapActionOpen,
		"snapshot_fetch": snapActionSegment,
		"snapshot_batch": snapActionSegment,
		"view_unpin":     snapActionClose,
		"unknown_op":     "unknown_op",
	} {
		if got := CanonicalSnapshotOp(op); got != want {
			t.Fatalf("CanonicalSnapshotOp(%q)=%q want %q", op, got, want)
		}
	}
	store := s161NewSnapshotStore(t, 3)
	// Open through an alternate op spelling; Subscriber doubles as the label.
	open := dispatch(store, Request{Op: "snapshot_view", Subscriber: "alias-label"})
	if open.Error != nil || open.View == nil {
		t.Fatalf("alias open failed: %+v", open)
	}
	if open.View.Label != "alias-label" {
		t.Fatalf("label fallback wrong: %+v", open.View)
	}
	ticket := open.View.Ticket
	// Segment through alternate ticket/cursor/width field names.
	seg := dispatch(store, Request{Op: "snapshot_fetch", Snapshot: ticket, Start: 0, Limit: 2})
	if seg.Error != nil || seg.SnapshotSegment == nil || seg.SnapshotSegment.Returned != 2 {
		t.Fatalf("alias segment failed: %+v", seg)
	}
	// Close through yet another spelling with the ticket in the View field.
	closed := dispatch(store, Request{Op: "view_unpin", View: ticket})
	if closed.Error != nil {
		t.Fatalf("alias close failed: %+v", closed.Error)
	}
	if again := dispatch(store, Request{Op: "snapshot_list", Ticket: ticket, Count: 1}); again.Error == nil ||
		again.Error.Code != producer.NoSnapshot {
		t.Fatalf("ticket should be released: %+v", again.Error)
	}
}
