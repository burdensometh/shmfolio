package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

func queueSocketStore(t *testing.T, slots int) (*producer.Store, string) {
	t.Helper()
	root := t.TempDir()
	cfg := producer.Defaults(root)
	cfg.Layout.Slots = slots
	cfg.LeaseTTL = 60 * time.Second
	cfg.SessionTTL = 5 * time.Minute
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatalf("producer.New: %v", err)
	}
	sock := filepath.Join(t.TempDir(), "control.sock")
	return store, sock
}

func startQueueServer(t *testing.T, store *producer.Store, sock string) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cfg := control.ServerDefaults(sock)
	serveErr := make(chan error, 1)
	go func() { serveErr <- control.Serve(ctx, store, cfg) }()
	client := control.Client{Path: sock, Timeout: 5 * time.Second}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := client.Call(ctx, control.Request{Op: control.Ping}); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-serveErr:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not stop")
		}
		_ = store.Close()
	})
	return cancel
}

func socketBatch(channel string) *region.Batch {
	return &region.Batch{Channel: channel, Samples: []region.Sample{{TimeNS: 1, Reading: 1, Sensor: 1}}}
}

func waitSocketQueueDepth(t *testing.T, store *producer.Store, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if store.QueueDepth() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("socket queue depth = %d, want %d", store.QueueDepth(), want)
}

// TestSocketWriterQueueFIFO drives the real Unix socket path: concurrent
// publish requests queue server-side and their sequences follow enqueue order.
func TestSocketWriterQueueFIFO(t *testing.T) {
	store, sock := queueSocketStore(t, 2)
	startQueueServer(t, store, sock)

	if _, err := store.Publish(region.Batch{Channel: "t", Samples: []region.Sample{{TimeNS: 1, Reading: 1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(region.Batch{Channel: "t", Samples: []region.Sample{{TimeNS: 2, Reading: 2}}}); err != nil {
		t.Fatal(err)
	}
	pin := func(name string, seq uint64) string {
		pos, err := store.Open(name, "", seq)
		if err != nil {
			t.Fatal(err)
		}
		loan, err := store.Borrow(pos.Session, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(loan.Pages) != 1 || loan.Pages[0].Sequence != seq {
			t.Fatalf("pin %s got %+v", name, loan.Pages)
		}
		return pos.Session
	}
	sessionA := pin("socket-a", 1)
	sessionB := pin("socket-b", 2)

	client := control.Client{Path: sock, Timeout: 30 * time.Second}
	const writers = 4
	type callResult struct {
		op  control.Response
		err error
	}
	results := make([]callResult, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := control.Request{Op: control.Publish, Batch: socketBatch(fmtChannel(i))}
			resp, err := client.Call(context.Background(), req)
			results[i] = callResult{op: resp, err: err}
		}()
		waitSocketQueueDepth(t, store, i+1)
	}

	if err := store.CloseSession(sessionA); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	for i := 0; i < writers; i++ {
		if results[i].err != nil {
			t.Fatalf("socket writer %d: %v", i, results[i].err)
		}
		if results[i].op.Page == nil {
			t.Fatalf("socket writer %d missing page: %+v", i, results[i].op)
		}
		wantSeq := uint64(3 + i)
		if results[i].op.Page.Sequence != wantSeq {
			t.Fatalf("socket writer %d sequence %d, want %d", i, results[i].op.Page.Sequence, wantSeq)
		}
		if results[i].op.Page.Channel != fmtChannel(i) {
			t.Fatalf("socket writer %d channel %q", i, results[i].op.Page.Channel)
		}
	}
	if err := store.CloseSession(sessionB); err != nil {
		t.Fatal(err)
	}
}

func fmtChannel(i int) string {
	return "sw" + string(rune('a'+i)) + "x"
}

// TestSocketDisconnectCancelsQueuedWriter verifies the connection-close watcher
// cancels a publish parked in the FIFO queue when its client disappears.
func TestSocketDisconnectCancelsQueuedWriter(t *testing.T) {
	store, sock := queueSocketStore(t, 1)
	startQueueServer(t, store, sock)

	if _, err := store.Publish(region.Batch{Channel: "t", Samples: []region.Sample{{TimeNS: 1, Reading: 1}}}); err != nil {
		t.Fatal(err)
	}
	pos, err := store.Open("holder", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Borrow(pos.Session, 1); err != nil {
		t.Fatal(err)
	}

	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	encoder := json.NewEncoder(conn)
	req := control.Request{Op: control.Publish, Batch: socketBatch("gone")}
	if err := encoder.Encode(req); err != nil {
		t.Fatal(err)
	}
	waitSocketQueueDepth(t, store, 1)

	// Client vanishes without reading a response; the server watcher must
	// cancel the queued waiter and remove it from the FIFO queue.
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if store.QueueDepth() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("disconnected writer remains queued (depth %d)", store.QueueDepth())
}
