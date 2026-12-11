package reader

import (
	"context"
	"errors"
	"fmt"
	"time"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

type Subscriber struct {
	client   control.Client
	cache    *Cache
	position producer.Position
	channel  string
	closed   bool
}

// Open opens a subscriber session. The optional channel selects a
// channel-filtered subscription; with no channel the subscription reads
// every channel in sequence order.
func Open(ctx context.Context, client control.Client, name, session string, start uint64, channels ...string) (*Subscriber, error) {
	channel := ""
	if len(channels) > 0 {
		channel = channels[0]
	}
	return OpenChannel(ctx, client, name, session, start, channel)
}

// OpenChannel opens a subscriber bound to one measurement channel. An empty
// channel opens the unfiltered full subscription.
func OpenChannel(ctx context.Context, client control.Client, name, session string, start uint64, channel string) (*Subscriber, error) {
	response, err := client.Call(ctx, control.Request{Op: control.Open, Subscriber: name, Session: session,
		Next: start, Channel: channel})
	if err != nil {
		return nil, err
	}
	if response.Position == nil || response.Position.Session == "" {
		return nil, fmt.Errorf("missing subscriber position")
	}
	return &Subscriber{client: client, cache: NewCache(4), position: *response.Position,
		channel: response.Position.Channel}, nil
}

// OpenWithChannel is an explicit alias for OpenChannel.
func OpenWithChannel(ctx context.Context, client control.Client, name, session string, start uint64, channel string) (*Subscriber, error) {
	return OpenChannel(ctx, client, name, session, start, channel)
}

func (s *Subscriber) Position() producer.Position {
	return s.position
}

// Channel reports the channel filter bound at open time; empty means the
// subscription reads all channels.
func (s *Subscriber) Channel() string {
	return s.channel
}

type Delivery struct {
	Loan  producer.Loan `json:"loan"`
	Pages []region.Page `json:"pages"`
}

func (s *Subscriber) Borrow(ctx context.Context, count int) (producer.Loan, error) {
	response, err := s.client.Call(ctx, control.Request{Op: control.Borrow, Session: s.position.Session, Count: count})
	if err != nil {
		return producer.Loan{}, err
	}
	if response.Loan == nil {
		return producer.Loan{}, fmt.Errorf("borrow response omitted the loan")
	}
	s.position = response.Loan.Position
	return *response.Loan, nil
}

func (s *Subscriber) Read(loan producer.Loan) (Delivery, error) {
	out := Delivery{Loan: loan, Pages: make([]region.Page, 0, len(loan.Pages))}
	for _, desc := range loan.Pages {
		if loan.ExpiresNS <= time.Now().UnixNano() {
			return out, fmt.Errorf("loan expired before reading sequence %d", desc.Sequence)
		}
		page, err := s.cache.Read(desc, true)
		if err != nil {
			return out, err
		}
		if loan.ExpiresNS <= time.Now().UnixNano() {
			return out, fmt.Errorf("loan expired during read of sequence %d", desc.Sequence)
		}
		out.Pages = append(out.Pages, page)
	}
	return out, nil
}

func (s *Subscriber) Return(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	return s.action(ctx, control.Request{Op: control.Return, Token: token})
}

func (s *Subscriber) Ack(ctx context.Context, through uint64) error {
	return s.action(ctx, control.Request{Op: control.Ack, Through: through})
}

func (s *Subscriber) Heartbeat(ctx context.Context) error {
	return s.action(ctx, control.Request{Op: control.Heartbeat})
}

func (s *Subscriber) action(ctx context.Context, request control.Request) error {
	request.Session = s.position.Session
	response, err := s.client.Call(ctx, request)
	if err != nil {
		return err
	}
	if response.Position == nil {
		return fmt.Errorf("%s response omitted subscriber position", request.Op)
	}
	s.position = *response.Position
	return nil
}

func (s *Subscriber) Detach() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.cache.Close()
}

func (s *Subscriber) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	_, err := s.client.Call(ctx, control.Request{Op: control.Close, Session: s.position.Session})
	return errors.Join(err, s.Detach())
}

type FollowOptions struct {
	Count         int
	Interval      time.Duration
	MaxDeliveries int
	Ack           bool
}

func (s *Subscriber) Follow(ctx context.Context, options FollowOptions, handle func(Delivery) error) error {
	if options.Count < 1 || options.Interval <= 0 || options.MaxDeliveries < 0 || handle == nil {
		return fmt.Errorf("invalid follow options")
	}
	var deliveries int
	ticker := time.NewTicker(options.Interval)
	defer ticker.Stop()
	for options.MaxDeliveries == 0 || deliveries < options.MaxDeliveries {
		if err := ctx.Err(); err != nil {
			return err
		}
		loan, err := s.Borrow(ctx, options.Count)
		if err != nil {
			return err
		}
		if len(loan.Pages) == 0 && loan.Missing == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
			continue
		}
		delivery, err := s.Read(loan)
		if err == nil {
			err = handle(delivery)
		}
		if err == nil && options.Ack && len(loan.Pages) > 0 {
			err = s.Ack(ctx, loan.Pages[len(loan.Pages)-1].Sequence)
		}
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		releaseErr := s.Return(cleanCtx, loan.Token)
		cancel()
		if err := errors.Join(err, releaseErr); err != nil {
			return err
		}
		deliveries++
	}
	return nil
}
