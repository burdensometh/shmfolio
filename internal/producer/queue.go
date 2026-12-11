package producer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"shmfolio/internal/observe"
	"shmfolio/internal/pagepool"
	"shmfolio/internal/region"
)

// ErrQueueClosed is delivered to waiters still queued when the store shuts
// down.
var ErrQueueClosed = errors.New("writer queue closed")

// writerWait is one publish request parked in the FIFO admission queue. The
// queue only ever admits its head, so a writer that arrives later can never
// take a slot ahead of a writer that has waited longer.
type writerWait struct {
	id    uint64
	ctx   context.Context
	batch region.Batch
	done  chan queueResult
}

type queueResult struct {
	page region.Descriptor
	err  error
}

// QueueStatus is the observable state of the writer admission queue.
type QueueStatus struct {
	Depth    int    `json:"depth"`
	Enqueued uint64 `json:"enqueued"`
	Admitted uint64 `json:"admitted"`
	Canceled uint64 `json:"canceled"`
}

// QueueDepth reports how many writers are currently waiting in FIFO order. It
// is safe to call from any goroutine.
func (s *Store) QueueDepth() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.writerQueue)
}

func (s *Store) queueSnapshotLocked() QueueStatus {
	return QueueStatus{
		Depth:    len(s.writerQueue),
		Enqueued: s.queueEnqueued,
		Admitted: s.queueAdmitted,
		Canceled: s.queueCanceled,
	}
}

// Publish is the publication entry point and accepts either calling style:
//
//	Publish(batch)                  -> one non-blocking attempt; a fully pinned
//	                                   ring returns a *Problem with Code Pinned
//	                                   (the historical behavior).
//	Publish(ctx, batch) /
//	Publish(batch, ctx)            -> join the FIFO writer queue and block
//	                                   until the batch is committed in queue
//	                                   order or ctx is canceled.
//
// New callers should use PublishContext directly.
func (s *Store) Publish(args ...any) (region.Descriptor, error) {
	switch len(args) {
	case 1:
		batch, ok := args[0].(region.Batch)
		if !ok {
			return region.Descriptor{}, fmt.Errorf("Publish expects a region.Batch, got %T", args[0])
		}
		return s.publishOnce(batch)
	case 2:
		ctx := context.Background()
		var batch region.Batch
		switch first := args[0].(type) {
		case context.Context:
			ctx = first
			parsed, ok := args[1].(region.Batch)
			if !ok {
				return region.Descriptor{}, fmt.Errorf("Publish context form expects a region.Batch, got %T", args[1])
			}
			batch = parsed
		case region.Batch:
			batch = first
			parsed, ok := args[1].(context.Context)
			if !ok {
				return region.Descriptor{}, fmt.Errorf("Publish batch form expects a context.Context, got %T", args[1])
			}
			ctx = parsed
		default:
			return region.Descriptor{}, fmt.Errorf("Publish first argument must be region.Batch or context.Context, got %T", args[0])
		}
		return s.PublishContext(ctx, batch)
	default:
		return region.Descriptor{}, fmt.Errorf("Publish accepts a batch or a context plus a batch, got %d arguments", len(args))
	}
}

// PublishContext publishes batch through the fair FIFO writer queue. When a
// writable slot is immediately available the batch is committed at once;
// otherwise the call parks until space is released and the queue reaches it.
// Canceling ctx removes the waiter without disturbing the writers behind it;
// a waiter that has already been admitted still completes its publication.
func (s *Store) PublishContext(ctx context.Context, batch region.Batch) (region.Descriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return region.Descriptor{}, fmt.Errorf("writer queue wait canceled: %w", err)
	}
	started := s.cfg.Now()
	// Histogram state is guarded by s.mu like every other Store observation;
	// the queue wait itself happens without the lock, so record the latency
	// (which includes the wait) in a short locked critical section on return.
	defer func() {
		elapsed := s.cfg.Now().Sub(started)
		s.mu.Lock()
		s.publishLatency.Add(elapsed)
		s.mu.Unlock()
	}()

	s.mu.Lock()
	now, err := s.locked()
	if err != nil {
		s.mu.Unlock()
		return region.Descriptor{}, err
	}
	if err := batch.Validate(s.generation.Layout); err != nil {
		s.mu.Unlock()
		return region.Descriptor{}, problem(Invalid, "%s", err)
	}
	if s.next == ^uint64(0) {
		s.mu.Unlock()
		return region.Descriptor{}, problem(Limit, "publication sequence exhausted")
	}
	slot, err := s.directory.Choose()
	if err == nil {
		page, commitErr := s.commitPublishLocked(slot, batch, now)
		s.mu.Unlock()
		return page, commitErr
	}
	if !errors.Is(err, pagepool.ErrPinned) {
		s.mu.Unlock()
		return region.Descriptor{}, err
	}

	waiter := &writerWait{id: s.nextWaitID, ctx: ctx, batch: batch, done: make(chan queueResult, 1)}
	s.nextWaitID++
	s.writerQueue = append(s.writerQueue, waiter)
	s.queueEnqueued++
	s.counters.Blocked++
	position := len(s.writerQueue)
	s.events.Log(now, observe.Event{
		Kind: "writer_queued", Generation: s.generation.ID, Channel: batch.Channel,
		Sequence: s.next, Note: fmt.Sprintf("queue position %d", position),
	})
	s.events.Log(now, observe.Event{
		Kind: "blocked", Generation: s.generation.ID, Channel: batch.Channel,
		Note: "waiting for a writable slot in FIFO writer queue",
	})
	s.mu.Unlock()

	select {
	case result := <-waiter.done:
		return result.page, result.err
	case <-ctx.Done():
		if s.cancelWriter(waiter) {
			return region.Descriptor{}, fmt.Errorf("writer queue wait canceled: %w", ctx.Err())
		}
		// The pump admitted and committed this waiter concurrently with the
		// cancellation; honor the completed publication.
		result := <-waiter.done
		return result.page, result.err
	}
}

// PublishWait is an explicitly named alias for PublishContext for callers that
// want the blocking queue entry point.
func (s *Store) PublishWait(ctx context.Context, batch region.Batch) (region.Descriptor, error) {
	return s.PublishContext(ctx, batch)
}

// PublishQueued is another explicit alias for the FIFO queue entry point.
func (s *Store) PublishQueued(ctx context.Context, batch region.Batch) (region.Descriptor, error) {
	return s.PublishContext(ctx, batch)
}

// cancelWriter removes a still-queued waiter. It returns true when the waiter
// was removed before admission. Removal never touches ring slots, so a
// canceled waiter cannot overwrite reader pages or block its successors.
func (s *Store) cancelWriter(waiter *writerWait) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, candidate := range s.writerQueue {
		if candidate != waiter {
			continue
		}
		s.writerQueue = append(s.writerQueue[:i], s.writerQueue[i+1:]...)
		s.queueCanceled++
		s.events.Log(s.cfg.Now(), observe.Event{
			Kind: "writer_canceled", Generation: s.generation.ID,
			Note: fmt.Sprintf("writer %d left the queue", waiter.id),
		})
		// Removing a waiter does not free a slot, but pump anyway so the
		// successor is admitted promptly if a release raced the cancellation.
		s.pumpWritersLocked(s.cfg.Now())
		return true
	}
	return false
}

// pumpWritersLocked admits queued writers in FIFO order. It must be called
// with s.mu held after a pin release, a prune that empties slots, or queue
// removal. Each admitted writer is committed inline, so sequence assignment
// and slot installation happen in queue order and later arrivals cannot
// overtake earlier waiters.
//
// The pump stops at the head as soon as Choose reports no writable slot:
// while every slot is pinned the queue is a strict barrier. Once a slot is
// recyclable, committing a waiter installs an unpinned page that Choose may
// recycle for the next waiter, which lets the whole queue drain instead of
// starving behind a single released slot.
func (s *Store) pumpWritersLocked(now time.Time) {
	if s.closed {
		for _, waiter := range s.writerQueue {
			waiter.done <- queueResult{err: ErrQueueClosed}
		}
		s.writerQueue = nil
		return
	}
	for len(s.writerQueue) > 0 {
		waiter := s.writerQueue[0]
		// A waiter whose context was canceled is purged without touching a
		// slot or the writers behind it. This makes cancellation authoritative
		// at the admission linearization point even if the waiter's own removal
		// goroutine has not acquired the lock yet.
		if cause := waiter.ctx.Err(); cause != nil {
			s.writerQueue = s.writerQueue[1:]
			s.queueCanceled++
			s.events.Log(now, observe.Event{
				Kind: "writer_canceled", Generation: s.generation.ID,
				Note: fmt.Sprintf("writer %d skipped before admission: %v", waiter.id, cause),
			})
			waiter.done <- queueResult{err: fmt.Errorf("writer queue wait canceled: %w", cause)}
			continue
		}
		slot, err := s.directory.Choose()
		if err != nil {
			return
		}
		// Dequeue before committing: the result channel is buffered and the
		// waiter may already be gone on a cancellation race.
		s.writerQueue = s.writerQueue[1:]
		page, commitErr := s.commitPublishLocked(slot, waiter.batch, now)
		s.queueAdmitted++
		waiter.done <- queueResult{page: page, err: commitErr}
		if commitErr != nil {
			// Nothing was installed for this waiter; keep going so the next
			// queued writer can try the same availability.
			continue
		}
	}
}
