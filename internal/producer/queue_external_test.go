package producer_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

// These tests exercise the FIFO writer queue introduced for the bounded ring:
// queued publishers wait outside the store mutex, admission follows enqueue
// order, cancellation removes a waiter without blocking successors, and pinned
// reader pages are never recycled.

func queueTestStore(t *testing.T, slots int) *producer.Store {
	t.Helper()
	cfg := producer.Defaults(t.TempDir())
	cfg.Layout.Slots = slots
	cfg.LeaseTTL = 60 * time.Second
	cfg.SessionTTL = 5 * time.Minute
	cfg.EventCapacity = 1024
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatalf("New store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func queueBatch(channel string, marker int64) region.Batch {
	return region.Batch{
		Channel: channel,
		Samples: []region.Sample{{TimeNS: marker*1_000_000 + 1, Reading: float64(marker), Sensor: 42}},
	}
}

func waitQueueDepth(t *testing.T, store *producer.Store, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if store.QueueDepth() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("queue depth never reached %d (current %d)", want, store.QueueDepth())
}

func mustPublishOnce(t *testing.T, store *producer.Store, channel string, marker int64) region.Descriptor {
	t.Helper()
	page, err := store.Publish(queueBatch(channel, marker))
	if err != nil {
		t.Fatalf("Publish(%s): %v", channel, err)
	}
	return page
}

// pinSequence opens a subscriber starting exactly at seq and borrows one page,
// leaving the loan outstanding (the caller returns or closes the session).
func pinSequence(t *testing.T, store *producer.Store, name string, seq uint64) (string, producer.Loan) {
	t.Helper()
	pos, err := store.Open(name, "", seq)
	if err != nil {
		t.Fatalf("Open(%s): %v", name, err)
	}
	loan, err := store.Borrow(pos.Session, 1)
	if err != nil {
		t.Fatalf("Borrow(%s): %v", name, err)
	}
	if len(loan.Pages) != 1 || loan.Pages[0].Sequence != seq {
		t.Fatalf("Borrow(%s) returned %+v, want sequence %d", name, loan.Pages, seq)
	}
	return pos.Session, loan
}

type queuedResult struct {
	index int
	page  region.Descriptor
	err   error
}

// TestWriterQueueFIFOOrder enqueues writers in a known order while every slot
// is pinned, releases the readers, and checks that sequence identities and
// batch channels come out in enqueue order.
func TestWriterQueueFIFOOrder(t *testing.T) {
	store := queueTestStore(t, 2)
	mustPublishOnce(t, store, "t", 1) // sequence 1 -> slot 0
	mustPublishOnce(t, store, "t", 2) // sequence 2 -> slot 1

	sessionA, loanA := pinSequence(t, store, "reader-a", 1)
	sessionB, loanB := pinSequence(t, store, "reader-b", 2)

	const writers = 6
	results := make([]queuedResult, writers)
	done := make(chan int, writers)
	var wg sync.WaitGroup
	ctx := context.Background()
	for i := 0; i < writers; i++ {
		i := i
		channel := fmt.Sprintf("w%02d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			page, err := store.PublishContext(ctx, queueBatch(channel, int64(100+i)))
			results[i] = queuedResult{index: i, page: page, err: err}
			done <- i
		}()
		// Wait until this writer is actually parked in the queue before adding
		// the next one, so enqueue order is deterministic.
		waitQueueDepth(t, store, i+1)
	}

	status, err := store.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.PublishQueue.Depth != writers {
		t.Fatalf("queue depth = %d, want %d", status.PublishQueue.Depth, writers)
	}

	// Releasing the first pinned loan breaks the barrier; the pump admits the
	// whole queue in FIFO order, recycling the freed slot chain while the
	// second reader still holds its page.
	if _, err := store.Return(sessionA, loanA.Token); err != nil {
		t.Fatalf("return A: %v", err)
	}
	for i := 0; i < writers; i++ {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("writer %d was not admitted after release", i)
		}
	}
	wg.Wait()

	for i := 0; i < writers; i++ {
		if results[i].err != nil {
			t.Fatalf("writer %d failed: %v", i, results[i].err)
		}
		wantSeq := uint64(3 + i)
		if results[i].page.Sequence != wantSeq {
			t.Fatalf("writer %d got sequence %d, want %d (FIFO violation)", i, results[i].page.Sequence, wantSeq)
		}
		wantChannel := fmt.Sprintf("w%02d", i)
		if results[i].page.Channel != wantChannel {
			t.Fatalf("writer %d committed channel %q, want %q", i, results[i].page.Channel, wantChannel)
		}
	}

	status, err = store.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.PublishQueue.Depth != 0 || status.PublishQueue.Admitted != uint64(writers) {
		t.Fatalf("queue after drain: %+v", status.PublishQueue)
	}

	// The still-pinned reader's page must decode to its original sample.
	mapping, err := region.Open(loanB.Pages[0].Path, loanB.Pages[0].Layout)
	if err != nil {
		t.Fatal(err)
	}
	defer mapping.Close()
	held, err := mapping.Read(loanB.Pages[0].Slot, loanB.Pages[0].Sequence, true)
	if err != nil {
		t.Fatalf("read held page B: %v", err)
	}
	if len(held.Samples) != 1 || held.Samples[0].Reading != 2 {
		t.Fatalf("held reader page changed: %+v", held.Samples)
	}

	if _, err := store.Return(sessionB, loanB.Token); err != nil {
		t.Fatalf("return B: %v", err)
	}
	if _, err := store.Check(); err != nil {
		t.Fatalf("Check after drain: %v", err)
	}
}

// TestCanceledQueuedWriterRemoved tests cancellation of the head waiter and
// of a middle waiter; survivors still receive slots in order.
func TestCanceledQueuedWriterRemoved(t *testing.T) {
	store := queueTestStore(t, 1)
	mustPublishOnce(t, store, "t", 1)
	session, loan := pinSequence(t, store, "slow-reader", 1)

	canceledCtx, cancel := context.WithCancel(context.Background())
	canceledErr := make(chan error, 1)
	go func() {
		_, err := store.PublishContext(canceledCtx, queueBatch("canceled", 9))
		canceledErr <- err
	}()
	waitQueueDepth(t, store, 1)

	// A second, surviving waiter behind the canceled head.
	survivorDone := make(chan queuedResult, 1)
	go func() {
		page, err := store.PublishContext(context.Background(), queueBatch("survivor", 11))
		survivorDone <- queuedResult{page: page, err: err}
	}()
	waitQueueDepth(t, store, 2)

	cancel()
	select {
	case err := <-canceledErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled writer error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled writer did not return")
	}
	waitQueueDepth(t, store, 1)
	if got := store.QueueDepth(); got != 1 {
		t.Fatalf("survivor queue depth after cancel = %d, want 1", got)
	}

	// Releasing the only pinned slot must admit the survivor, not the canceled
	// writer and not some later arrival.
	if _, err := store.Return(session, loan.Token); err != nil {
		t.Fatalf("return: %v", err)
	}
	select {
	case res := <-survivorDone:
		if res.err != nil {
			t.Fatalf("survivor failed: %v", res.err)
		}
		if res.page.Sequence != 2 || res.page.Channel != "survivor" {
			t.Fatalf("survivor got %+v, want sequence 2 channel survivor", res.page)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("survivor was not admitted after the release")
	}

	status, err := store.Status()
	if err != nil {
		t.Fatal(err)
	}
	if status.PublishQueue.Depth != 0 || status.PublishQueue.Canceled != 1 || status.PublishQueue.Admitted != 1 {
		t.Fatalf("queue counters: %+v", status.PublishQueue)
	}
	if _, err := store.Check(); err != nil {
		t.Fatalf("Check: %v", err)
	}
}

// TestCancelMiddleWaiterKeepsFIFO tests that removing a canceled middle entry
// does not reorder or block the waiters on either side.
func TestCancelMiddleWaiterKeepsFIFO(t *testing.T) {
	store := queueTestStore(t, 1)
	mustPublishOnce(t, store, "t", 1)
	session, loan := pinSequence(t, store, "slow-reader", 1)

	type entry struct {
		label  string
		ctx    context.Context
		cancel context.CancelFunc
		out    chan queuedResult
	}
	mk := func(label string, cancelable bool) entry {
		e := entry{label: label, out: make(chan queuedResult, 1)}
		if cancelable {
			e.ctx, e.cancel = context.WithCancel(context.Background())
		} else {
			e.ctx = context.Background()
		}
		go func() {
			page, err := store.PublishContext(e.ctx, queueBatch(label, 1))
			e.out <- queuedResult{page: page, err: err}
		}()
		return e
	}
	first := mk("first", false)
	waitQueueDepth(t, store, 1)
	middle := mk("middle", true)
	waitQueueDepth(t, store, 2)
	last := mk("last", false)
	waitQueueDepth(t, store, 3)

	middle.cancel()
	select {
	case res := <-middle.out:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("middle error = %v", res.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("middle writer did not cancel")
	}
	waitQueueDepth(t, store, 2)

	if _, err := store.Return(session, loan.Token); err != nil {
		t.Fatal(err)
	}
	// One released slot breaks the barrier and the pump drains the two
	// survivors in their original order: first then last.
	for _, want := range []struct {
		e       entry
		seq     uint64
		channel string
	}{{first, 2, "first"}, {last, 3, "last"}} {
		select {
		case res := <-want.e.out:
			if res.err != nil {
				t.Fatalf("%s: %v", want.channel, res.err)
			}
			if res.page.Sequence != want.seq || res.page.Channel != want.channel {
				t.Fatalf("%s got %+v, want seq %d", want.channel, res.page, want.seq)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not complete", want.channel)
		}
	}
	if _, err := store.Check(); err != nil {
		t.Fatalf("Check: %v", err)
	}
}

// TestReadersAndStatusContinueWhileQueued proves the wait does not hold the
// store mutex: status, inventory, events and additional borrows/returns keep
// working while a writer is parked.
func TestReadersAndStatusContinueWhileQueued(t *testing.T) {
	store := queueTestStore(t, 1)
	mustPublishOnce(t, store, "t", 1)
	sessionA, loanA := pinSequence(t, store, "reader-a", 1)

	writerDone := make(chan queuedResult, 1)
	go func() {
		page, err := store.PublishContext(context.Background(), queueBatch("queued", 7))
		writerDone <- queuedResult{page: page, err: err}
	}()
	waitQueueDepth(t, store, 1)

	// Status must answer promptly and report the queue.
	statusDone := make(chan producer.Status, 1)
	go func() {
		st, err := store.Status()
		if err != nil {
			t.Errorf("Status while queued: %v", err)
		}
		statusDone <- st
	}()
	select {
	case st := <-statusDone:
		if st.PublishQueue.Depth != 1 {
			t.Fatalf("status queue depth = %d", st.PublishQueue.Depth)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Status blocked behind queued writer")
	}

	// A second subscriber can borrow the same pinned page (multiple loans may
	// share a page) and return it while the writer waits.
	sessionB, loanB := pinSequence(t, store, "reader-b", 1)
	if _, err := store.Return(sessionB, loanB.Token); err != nil {
		t.Fatalf("return B while queued: %v", err)
	}
	if inv, err := store.Manifest(); err != nil || len(inv) != 1 {
		t.Fatalf("inventory while queued: %+v %v", inv, err)
	}
	if _, err := store.Events(0, 10, ""); err != nil {
		t.Fatalf("events while queued: %v", err)
	}

	// Returning the last pin admits the queued writer.
	if _, err := store.Return(sessionA, loanA.Token); err != nil {
		t.Fatalf("return A: %v", err)
	}
	select {
	case res := <-writerDone:
		if res.err != nil {
			t.Fatalf("queued writer: %v", res.err)
		}
		if res.page.Sequence != 2 || res.page.Channel != "queued" {
			t.Fatalf("queued writer got %+v", res.page)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued writer never completed")
	}
	if _, err := store.Check(); err != nil {
		t.Fatalf("Check: %v", err)
	}
}

// TestPublishVariadicContextForms checks the compatibility call shapes route
// into the queue and the bare form stays non-blocking with Pinned.
func TestPublishVariadicContextForms(t *testing.T) {
	store := queueTestStore(t, 1)
	mustPublishOnce(t, store, "t", 1)
	session, loan := pinSequence(t, store, "reader", 1)

	// Bare Publish on a full ring keeps the historical immediate Pinned error.
	_, err := store.Publish(queueBatch("bare", 1))
	var problem *producer.Problem
	if !errors.As(err, &problem) || problem.Code != producer.Pinned {
		t.Fatalf("bare Publish on full ring = %v, want Pinned problem", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	doneFirst := make(chan error, 1)
	go func() {
		_, e := store.Publish(ctx, queueBatch("ctx-first", 2))
		doneFirst <- e
	}()
	waitQueueDepth(t, store, 1)

	doneSecond := make(chan error, 1)
	go func() {
		_, e := store.Publish(queueBatch("batch-first", 3), context.Background())
		doneSecond <- e
	}()
	waitQueueDepth(t, store, 2)

	if _, err := store.Return(session, loan.Token); err != nil {
		t.Fatal(err)
	}
	for i, ch := range []chan error{doneFirst, doneSecond} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("variadic queued writer %d: %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("variadic writer %d did not complete", i)
		}
	}
	if _, err := store.Check(); err != nil {
		t.Fatal(err)
	}
}

// TestQueuedWriterAdmittedAfterLeaseExpiry verifies the sweep/reap path
// releases an expired pin and pumps the queue even without an explicit Return.
func TestQueuedWriterAdmittedAfterLeaseExpiry(t *testing.T) {
	cfg := producer.Defaults(t.TempDir())
	cfg.Layout.Slots = 1
	cfg.LeaseTTL = 80 * time.Millisecond
	cfg.SessionTTL = 10 * time.Second
	store, err := producer.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	mustPublishOnce(t, store, "t", 1)
	pos, err := store.Open("reader", "", 1)
	if err != nil {
		t.Fatal(err)
	}
	loan, err := store.Borrow(pos.Session, 1)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan queuedResult, 1)
	go func() {
		page, err := store.PublishContext(context.Background(), queueBatch("after-expiry", 5))
		done <- queuedResult{page: page, err: err}
	}()
	waitQueueDepth(t, store, 1)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case res := <-done:
			if res.err != nil {
				t.Fatalf("queued writer after lease expiry: %v", res.err)
			}
			if res.page.Sequence != 2 || res.page.Channel != "after-expiry" {
				t.Fatalf("writer got %+v, want sequence 2", res.page)
			}
			goto expiredOK
		default:
		}
		// Status runs locked() -> reap(), which expires the loan and pumps.
		if _, err := store.Status(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("queued writer was not admitted after lease expiry")
expiredOK:

	// The expired loan was already returned by reap; an explicit return is
	// now a stale loan error rather than a double pin release.
	_, err = store.Return(pos.Session, loan.Token)
	var problem *producer.Problem
	if !errors.As(err, &problem) || problem.Code != producer.NoLoan {
		t.Fatalf("late return after expiry = %v, want loan_missing", err)
	}
	if _, err := store.Check(); err != nil {
		t.Fatalf("Check: %v", err)
	}
}
