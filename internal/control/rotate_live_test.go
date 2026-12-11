package control

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

// TestLiveRotateOverSocket exercises the full control protocol path for the
// live-rotation narrative: a borrowed old page blocks nothing, rotate switches
// geometry, new publications continue the sequence, status advertises the
// retired ring, check spans generations, and returning the loan reclaims the
// old backing file.
func TestLiveRotateOverSocket(t *testing.T) {
	root := t.TempDir()
	cfg := producer.Defaults(root)
	cfg.Layout = region.Layout{Slots: 2, SlotBytes: os.Getpagesize()}
	cfg.LeaseTTL = time.Minute
	cfg.SessionTTL = time.Hour
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(root, "control.sock")
	serverCfg := ServerDefaults(socketPath)

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = Serve(ctx, store, serverCfg)
	}()
	t.Cleanup(func() {
		cancel()
		<-serveDone
		_ = store.Close()
	})

	client := Client{Path: socketPath, Timeout: 5 * time.Second}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := client.Call(ctx, Request{Op: Ping}); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	call := func(req Request) Response {
		t.Helper()
		resp, err := client.Call(ctx, req)
		if err != nil {
			t.Fatalf("op %s failed: %v", req.Op, err)
		}
		if resp.Error != nil {
			t.Fatalf("op %s returned protocol error: %+v", req.Op, resp.Error)
		}
		return resp
	}

	publish := func(reading float64) *region.Descriptor {
		resp := call(Request{Op: Publish, Batch: &region.Batch{
			Channel: "temperature",
			Samples: []region.Sample{{TimeNS: int64(reading * 1000), Reading: reading, Sensor: 1}},
		}})
		if resp.Page == nil {
			t.Fatal("publish omitted descriptor")
		}
		return resp.Page
	}

	first := publish(1)
	oldPath := first.Path

	opened := call(Request{Op: Open, Subscriber: "socket-reader", Next: 1})
	session := opened.Position.Session
	loaned := call(Request{Op: Borrow, Session: session, Count: 1})
	if loaned.Loan == nil || len(loaned.Loan.Pages) != 1 || loaned.Loan.Token == "" {
		t.Fatalf("bad loan response: %+v", loaned.Loan)
	}
	loanToken := loaned.Loan.Token

	rotated := call(Request{Op: Rotate, Layout: region.Layout{Slots: 8, SlotBytes: 8192}})
	if rotated.Generation == nil || rotated.Generation.ID != first.Generation+1 ||
		rotated.Generation.Layout.Slots != 8 {
		t.Fatalf("bad rotate response: %+v", rotated.Generation)
	}

	status := call(Request{Op: Status})
	if status.Status == nil || len(status.Status.Retired) != 1 {
		t.Fatalf("status should list one retired ring: %+v", status.Status)
	}
	if status.Status.Generation.Layout.Slots != 8 {
		t.Fatalf("status active layout did not switch: %+v", status.Status.Generation.Layout)
	}

	second := publish(2)
	if second.Sequence != first.Sequence+1 || second.Generation != rotated.Generation.ID ||
		second.Layout.Slots != 8 || second.Layout.SlotBytes != 8192 {
		t.Fatalf("post-rotate publication wrong: %+v", second)
	}

	checked := call(Request{Op: Check})
	if checked.Check == nil || checked.Check.Pins != 1 || checked.Check.RetiredGenerations != 1 {
		t.Fatalf("check with retired pin wrong: %+v", checked.Check)
	}

	// The old descriptor is readable through the independent file mapping path
	// exactly as the CLI `page`/`capture` commands do.
	oldMapping, err := region.Open(oldPath, first.Layout)
	if err != nil {
		t.Fatal(err)
	}
	page, err := oldMapping.Read(first.Slot, first.Sequence, true)
	_ = oldMapping.Close()
	if err != nil || len(page.Samples) != 1 || page.Samples[0].Reading != 1 {
		t.Fatalf("old page not readable after rotate: %+v %v", page, err)
	}

	returned := call(Request{Op: Return, Session: session, Token: loanToken})
	if returned.Position == nil || returned.Position.Loans != 0 {
		t.Fatalf("return response wrong: %+v", returned.Position)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("old region file was not reclaimed: %v", err)
	}

	checked = call(Request{Op: Check})
	if checked.Check == nil || checked.Check.Pins != 0 || checked.Check.RetiredGenerations != 0 {
		t.Fatalf("check after return wrong: %+v", checked.Check)
	}

	// A fresh subscriber opening after the switch can borrow the new ring.
	late := call(Request{Op: Open, Subscriber: "late-reader", Next: second.Sequence})
	lateLoan := call(Request{Op: Borrow, Session: late.Position.Session, Count: 1})
	if len(lateLoan.Loan.Pages) != 1 || lateLoan.Loan.Pages[0].Sequence != second.Sequence {
		t.Fatalf("late reader could not follow post-switch data: %+v", lateLoan.Loan.Pages)
	}
}
