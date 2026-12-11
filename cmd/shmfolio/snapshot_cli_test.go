package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/reader"
	"shmfolio/internal/region"
)

type s161CLIHarness struct {
	root   string
	socket string
	cancel context.CancelFunc
	done   chan error
	errOut *bytes.Buffer
}

func s161StartCLIServer(t *testing.T) *s161CLIHarness {
	t.Helper()
	root := t.TempDir()
	h := &s161CLIHarness{root: root, socket: filepath.Join(root, "ctl.sock"), errOut: &bytes.Buffer{}}
	serveApp := application{stdin: strings.NewReader(""), stdout: io.Discard, stderr: h.errOut}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.done = make(chan error, 1)
	go func() {
		h.done <- serveApp.run(ctx, []string{"serve", "-root", root, "-socket", h.socket, "-slots", "4", "-snapshot-ttl", "2m"})
	}()
	client := control.Client{Path: h.socket, Timeout: time.Second}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := client.Call(context.Background(), control.Request{Op: control.Ping}); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Cleanup(func() {
		h.cancel()
		select {
		case err := <-h.done:
			if err != nil {
				t.Errorf("serve shutdown: %v\nstderr: %s", err, h.errOut.String())
			}
		case <-time.After(5 * time.Second):
			t.Error("serve did not stop")
		}
	})
	return h
}

func (h *s161CLIHarness) callCLI(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	var stdout bytes.Buffer
	app := application{stdin: strings.NewReader(""), stdout: &stdout, stderr: io.Discard}
	err := app.run(context.Background(), args)
	return stdout.Bytes(), err
}

func (h *s161CLIHarness) publish(t *testing.T, n int64) {
	t.Helper()
	client := control.Client{Path: h.socket, Timeout: 5 * time.Second}
	for i := int64(1); i <= n; i++ {
		batch := region.Batch{Channel: "temperature", Samples: []region.Sample{{TimeNS: i * 1000, Reading: float64(i), Sensor: 7}}}
		resp, err := client.Call(context.Background(), control.Request{Op: control.Publish, Batch: &batch})
		if err != nil || resp.Page == nil {
			t.Fatalf("publish %d failed: %v resp=%+v", i, err, resp)
		}
	}
}

func TestS161CLISnapshotWalkAndSubcommands(t *testing.T) {
	h := s161StartCLIServer(t)
	h.publish(t, 3)

	// One-shot segmented walk: 4 slots, segment width 2 => 2 segments.
	out, err := h.callCLI(t, "snapshot", "-socket", h.socket, "-segment", "2", "-pretty")
	if err != nil {
		t.Fatalf("snapshot walk: %v\n%s", err, out)
	}
	var report reader.SnapshotReport
	if err := json.Unmarshal(out, &report); err != nil {
		t.Fatalf("decode walk report: %v\n%s", err, out)
	}
	if report.Snapshot.TotalSlots != 4 || report.CheckedSlots != 4 {
		t.Fatalf("walk extent wrong: %+v", report.Snapshot)
	}
	if len(report.Segments) != 2 || report.Invalid != 0 || !report.Clean || report.ChecksumValid != 3 || report.Empty != 1 {
		t.Fatalf("walk tallies wrong: segments=%d present=%d empty=%d invalid=%d checksum=%d clean=%v",
			len(report.Segments), report.Present, report.Empty, report.Invalid, report.ChecksumValid, report.Clean)
	}
	for _, seg := range report.Segments {
		for _, slot := range seg.Slots {
			if slot.State == region.SlotPresent && (slot.ChecksumOK == nil || !*slot.ChecksumOK) {
				t.Fatalf("slot %d checksum not ok: %+v", slot.Slot, slot)
			}
		}
	}

	// Stateful open -> segment -> churn -> segment stays fixed -> close.
	openOut, err := h.callCLI(t, "snapshot", "open", "-socket", h.socket, "-label", "cli-qa")
	if err != nil {
		t.Fatalf("snapshot open: %v\n%s", err, openOut)
	}
	var info producer.SnapshotInfo
	if err := json.Unmarshal(openOut, &info); err != nil {
		t.Fatalf("decode open: %v\n%s", err, openOut)
	}
	if info.Ticket == "" || info.Label != "cli-qa" || info.Head != 4 {
		t.Fatalf("open info wrong: %+v", info)
	}
	segOut, err := h.callCLI(t, "snapshot", "segment", "-socket", h.socket, "-session", info.Ticket, "-from", "0", "-count", "2")
	if err != nil {
		t.Fatalf("snapshot segment: %v\n%s", err, segOut)
	}
	var first producer.SnapshotSegment
	if err := json.Unmarshal(segOut, &first); err != nil {
		t.Fatalf("decode segment: %v", err)
	}
	firstSeq := first.Slots[0].Sequence

	h.publish(t, 12) // heavy turnover while ticket is alive

	segOut2, err := h.callCLI(t, "snapshot", "segment", "-socket", h.socket, "-session", info.Ticket, "-from", "0", "-count", "2")
	if err != nil {
		t.Fatalf("re-segment after churn: %v\n%s", err, segOut2)
	}
	var second producer.SnapshotSegment
	if err := json.Unmarshal(segOut2, &second); err != nil {
		t.Fatalf("decode second segment: %v", err)
	}
	if second.Slots[0].Sequence != firstSeq {
		t.Fatalf("view mixed times across CLI segment calls: %d vs %d", firstSeq, second.Slots[0].Sequence)
	}
	if !*second.Slots[0].ChecksumOK {
		t.Fatal("frozen slot checksum failed after churn")
	}

	closeOut, err := h.callCLI(t, "snapshot", "close", "-socket", h.socket, "-session", info.Ticket)
	if err != nil {
		t.Fatalf("snapshot close: %v\n%s", err, closeOut)
	}
	var closed map[string]any
	if err := json.Unmarshal(closeOut, &closed); err != nil || closed["closed"] != true {
		t.Fatalf("close output wrong: %v %s", err, closeOut)
	}
	// Ticket released: segment now fails.
	if _, err := h.callCLI(t, "snapshot", "segment", "-socket", h.socket, "-session", info.Ticket); err == nil {
		t.Fatal("segment on closed ticket must fail")
	}

	// The legacy inspect command gains the fixed-view mode.
	inspOut, err := h.callCLI(t, "inspect", "-socket", h.socket, "-snapshot", "-segment", "3")
	if err != nil {
		t.Fatalf("inspect -snapshot: %v\n%s", err, inspOut)
	}
	var inspReport reader.SnapshotReport
	if err := json.Unmarshal(inspOut, &inspReport); err != nil {
		t.Fatalf("decode inspect snapshot: %v\n%s", err, inspOut)
	}
	if inspReport.Snapshot.TotalSlots != 4 || inspReport.Invalid != 0 {
		t.Fatalf("inspect snapshot report wrong: %+v", inspReport)
	}

	// Status shows the writer advanced and lists no leftover snapshots.
	statusOut, err := h.callCLI(t, "call", "-socket", h.socket, "-op", "status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	var statusResp struct {
		Status struct {
			NextSequence uint64                    `json:"next_sequence"`
			Sessions     []map[string]any          `json:"sessions"`
			Snapshots    []producer.SnapshotStatus `json:"snapshots"`
			Counters     struct {
				SnapshotsOpened int `json:"snapshots_opened"`
				SnapshotsClosed int `json:"snapshots_closed"`
			} `json:"counters"`
		} `json:"status"`
	}
	if err := json.Unmarshal(statusOut, &statusResp); err != nil {
		t.Fatalf("decode status: %v\n%s", err, statusOut)
	}
	if statusResp.Status.NextSequence != 16 { // 3 seed pages + 12 churn pages
		t.Fatalf("writer head=%d want 16", statusResp.Status.NextSequence)
	}
	if len(statusResp.Status.Sessions) != 0 {
		t.Fatalf("snapshot flow must not register subscribers: %d sessions", len(statusResp.Status.Sessions))
	}
	if len(statusResp.Status.Snapshots) != 0 {
		t.Fatalf("all snapshots should be released, got %d", len(statusResp.Status.Snapshots))
	}
	if statusResp.Status.Counters.SnapshotsOpened < 3 || statusResp.Status.Counters.SnapshotsClosed < 3 {
		t.Fatalf("snapshot counters wrong: %+v", statusResp.Status.Counters)
	}
}

func TestS161SnapshotCLIRejectsMissingTicket(t *testing.T) {
	h := s161StartCLIServer(t)
	if _, err := h.callCLI(t, "snapshot", "segment", "-socket", h.socket); err == nil {
		t.Fatal("segment without -session must fail")
	}
	if _, err := h.callCLI(t, "snapshot", "close", "-socket", h.socket); err == nil {
		t.Fatal("close without -session must fail")
	}
	if _, err := h.callCLI(t, "snapshot", "bogus", "-socket", h.socket); err == nil {
		t.Fatal("unknown snapshot subcommand must fail")
	}
}
