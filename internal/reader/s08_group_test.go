package reader

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

func s08GroupTestBatch(seq int64) region.Batch {
	return region.Batch{Channel: "temperature", Samples: []region.Sample{
		{TimeNS: seq * 1_000_000_000, Reading: float64(seq), Sensor: 7},
	}}
}

func s08StartGroupTestServer(t *testing.T) (control.Client, *producer.Store) {
	t.Helper()
	root := t.TempDir()
	cfg := producer.Defaults(root)
	cfg.Layout.Slots = 16
	cfg.LeaseTTL = 30 * time.Second
	cfg.SessionTTL = time.Minute
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	socket := filepath.Join(root, "control.sock")
	serverCfg := control.ServerDefaults(socket)
	serverCfg.SweepInterval = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = control.Serve(ctx, store, serverCfg) }()

	client := control.Client{Path: socket, Timeout: 5 * time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		callCtx, cancelCall := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := client.Call(callCtx, control.Request{Op: control.Ping})
		cancelCall()
		if err == nil {
			return client, store
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("control server did not become ready")
	return control.Client{}, nil
}

func s08SequencesOf(delivery Delivery) []uint64 {
	out := make([]uint64, 0, len(delivery.Pages))
	for _, page := range delivery.Pages {
		out = append(out, page.Descriptor.Sequence)
	}
	return out
}

// TestGroupOverSocketSplitsAndFailsOver drives the full wire + mmap path:
// two group members split pages, one exits with unacked pages, the survivor
// takes them over, and an independent subscription reads the whole batch.
func TestS08GroupOverSocketSplitsAndFailsOver(t *testing.T) {
	client, store := s08StartGroupTestServer(t)
	ctx := context.Background()
	for i := 1; i <= 4; i++ {
		if _, err := store.Publish(s08GroupTestBatch(int64(i))); err != nil {
			t.Fatal(err)
		}
	}

	memberA, err := JoinGroup(ctx, client, "samplers", "member-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	memberB, err := JoinGroup(ctx, client, "samplers", "member-b", 1)
	if err != nil {
		t.Fatal(err)
	}

	loanA, err := memberA.Borrow(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	loanB, err := memberB.Borrow(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	deliveryA, err := memberA.Read(loanA)
	if err != nil {
		t.Fatalf("read A pages: %v", err)
	}
	deliveryB, err := memberB.Read(loanB)
	if err != nil {
		t.Fatalf("read B pages: %v", err)
	}
	s08AssertSeqs(t, s08SequencesOf(deliveryA), []uint64{1, 2})
	s08AssertSeqs(t, s08SequencesOf(deliveryB), []uint64{3, 4})
	// Decoded samples really come from the mapped pages.
	if deliveryA.Pages[0].Samples[0].Reading != 1 || deliveryB.Pages[1].Samples[0].Reading != 4 {
		t.Fatalf("sample values wrong: %+v %+v", deliveryA.Pages[0].Samples, deliveryB.Pages[1].Samples)
	}

	// B confirms and releases its batch.
	if err := memberB.Ack(ctx, 4); err != nil {
		t.Fatal(err)
	}
	if err := memberB.Return(ctx, loanB.Token); err != nil {
		t.Fatal(err)
	}
	// A exits abruptly from the protocol's perspective via close: its two
	// unacked pages must become available for takeover.
	if err := memberA.Close(ctx); err != nil {
		t.Fatal(err)
	}

	takeoverLoan, err := memberB.Borrow(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	takeover, err := memberB.Read(takeoverLoan)
	if err != nil {
		t.Fatalf("read takeover pages: %v", err)
	}
	s08AssertSeqs(t, s08SequencesOf(takeover), []uint64{1, 2})
	if err := memberB.Ack(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := memberB.Return(ctx, takeoverLoan.Token); err != nil {
		t.Fatal(err)
	}
	if err := memberB.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// A separately opened independent subscription still reads all four.
	solo, err := Open(ctx, client, "independent-reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = solo.Close(ctx) }()
	loanSolo, err := solo.Borrow(ctx, 8)
	if err != nil {
		t.Fatal(err)
	}
	deliverySolo, err := solo.Read(loanSolo)
	if err != nil {
		t.Fatal(err)
	}
	s08AssertSeqs(t, s08SequencesOf(deliverySolo), []uint64{1, 2, 3, 4})
	for _, page := range deliverySolo.Pages {
		if err := ValidatePage(page); err != nil {
			t.Fatalf("page %d invalid: %v", page.Descriptor.Sequence, err)
		}
	}

	status, err := client.Call(ctx, control.Request{Op: control.Status})
	if err != nil {
		t.Fatal(err)
	}
	if status.Status == nil || len(status.Status.Groups) != 1 {
		t.Fatalf("status missing group: %+v", status.Status)
	}
	group := status.Status.Groups[0]
	if group.Name != "samplers" || group.AckedPages != 4 || group.RedeliveredPages != 2 {
		t.Fatalf("unexpected group status: %+v", group)
	}
}

// TestGroupJoinViaOpenField confirms the open op with a group field is an
// equivalent join path for raw protocol clients.
func TestS08GroupJoinViaOpenField(t *testing.T) {
	client, store := s08StartGroupTestServer(t)
	ctx := context.Background()
	if _, err := store.Publish(s08GroupTestBatch(1)); err != nil {
		t.Fatal(err)
	}
	resp, err := client.Call(ctx, control.Request{Op: control.Open, Subscriber: "raw-member", Group: "raw-group", Next: 1})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Position == nil || resp.Position.Session == "" || resp.Position.Group != "raw-group" {
		t.Fatalf("open+group position: %+v", resp.Position)
	}
	if resp.Group == nil || resp.Group.Name != "raw-group" || len(resp.Group.Members) != 1 {
		t.Fatalf("open+group view: %+v", resp.Group)
	}
	loanResp, err := client.Call(ctx, control.Request{Op: control.Borrow, Session: resp.Position.Session, Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	if loanResp.Loan == nil || len(loanResp.Loan.Pages) != 1 || loanResp.Loan.Pages[0].Sequence != 1 {
		t.Fatalf("group borrow via member ticket: %+v", loanResp.Loan)
	}
}

func s08AssertSeqs(t *testing.T, got, want []uint64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("sequences = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sequences = %v, want %v", got, want)
		}
	}
}
