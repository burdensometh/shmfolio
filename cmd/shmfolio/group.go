package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"shmfolio/internal/reader"
)

// groupConsume runs one sampling process as a member of a shared consumer
// group. Several processes started with the same -group name split the
// retained pages between them; acknowledged batches are committed to the
// group and never redelivered, and an exited member's unacked batches are
// taken over by the surviving members (immediately on close, or after the
// lease expires for a hard crash).
func (a application) groupConsume(ctx context.Context, args []string) error {
	flags := a.flags("group")
	var e endpoint
	e.add(flags)
	groupName := flags.String("group", "", "shared consumer-group (subscription) name")
	member := flags.String("member", "", "member display name (defaults to the group name)")
	start := flags.Uint64("next", 0, "start sequence when the group is created (zero follows the head)")
	count := flags.Int("count", 4, "maximum pages per borrow")
	interval := flags.Duration("interval", 100*time.Millisecond, "idle poll interval")
	duration := flags.Duration("duration", 0, "stop after this wall-clock time")
	deliveries := flags.Int("deliveries", 0, "stop after this many nonempty deliveries")
	ack := flags.Bool("ack", true, "acknowledge each batch after it is handled")
	hold := flags.Duration("hold", 0, "hold each delivered batch before acknowledging (in-flight overlap)")
	abandon := flags.Int("abandon", 0, "test hook: hard-exit after N deliveries leaving the last batch unacked and unclosed")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *groupName == "" {
		return fmt.Errorf("group needs -group NAME")
	}
	if *count < 1 || *interval <= 0 || *deliveries < 0 || *hold < 0 || *abandon < 0 {
		return fmt.Errorf("invalid group consumption options")
	}
	parent := ctx
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	g, err := reader.JoinGroup(ctx, e.client(), *groupName, *member, *start)
	if err != nil {
		return err
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.WithoutCancel(parent), time.Second)
		defer cancel()
		_ = g.Close(closing)
	}()
	out := json.NewEncoder(a.stdout)
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	// A duration timeout is a normal stop for a bounded sampling run.
	finish := func(err error) error {
		if errors.Is(err, context.DeadlineExceeded) && parent.Err() == nil {
			return nil
		}
		return err
	}
	completed := 0
	for *deliveries == 0 || completed < *deliveries {
		if err := ctx.Err(); err != nil {
			return finish(err)
		}
		loan, err := g.Borrow(ctx, *count)
		if err != nil {
			return finish(err)
		}
		if len(loan.Pages) == 0 && loan.Missing == 0 {
			select {
			case <-ctx.Done():
				return finish(ctx.Err())
			case <-ticker.C:
			}
			continue
		}
		delivery, err := g.Read(loan)
		if err == nil {
			err = out.Encode(delivery)
		}
		if err == nil && *hold > 0 {
			err = wait(ctx, *hold)
		}
		if err != nil {
			// Release the claim without acknowledging so the group can
			// hand the pages to another member (or retry this one).
			clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			releaseErr := g.Return(clean, loan.Token)
			cancel()
			return finish(errors.Join(err, releaseErr))
		}
		completed++
		if *abandon > 0 && completed >= *abandon {
			fmt.Fprintf(a.stderr, "group member %q abandoning delivery after %d batch(es) without ack or close\n",
				g.Position().Subscriber, completed)
			if closer, ok := a.stdout.(interface{ Sync() error }); ok {
				_ = closer.Sync()
			}
			// Deliberate hard exit: deferred close and loan return do not
			// run, reproducing a crashed sampling process. The server
			// reclaims the claim when its lease expires.
			os.Exit(0)
		}
		if *ack && len(loan.Pages) > 0 {
			if err := g.Ack(ctx, loan.Pages[len(loan.Pages)-1].Sequence); err != nil {
				return finish(err)
			}
		}
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		releaseErr := g.Return(clean, loan.Token)
		cancel()
		if releaseErr != nil {
			return releaseErr
		}
	}
	return nil
}
