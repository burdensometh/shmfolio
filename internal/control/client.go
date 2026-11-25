package control

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

type Client struct {
	Path    string
	Timeout time.Duration
}

func NewClient(path string) Client {
	return Client{Path: path, Timeout: 5 * time.Second}
}

func (c Client) Dial(ctx context.Context) (*Stream, error) {
	dial := net.Dialer{Timeout: c.Timeout}
	conn, err := dial.DialContext(ctx, "unix", c.Path)
	if err != nil {
		return nil, err
	}
	input := bufio.NewScanner(conn)
	input.Buffer(make([]byte, 8192), FrameLimit)
	return &Stream{conn: conn, timeout: c.Timeout, scanner: input, encoder: json.NewEncoder(conn)}, nil
}

func (c Client) Call(ctx context.Context, request Request) (Response, error) {
	stream, err := c.Dial(ctx)
	if err != nil {
		return Response{}, err
	}
	defer stream.Close()
	return stream.Call(ctx, request)
}

type Stream struct {
	conn    net.Conn
	timeout time.Duration
	scanner *bufio.Scanner
	encoder *json.Encoder
	mu      sync.Mutex
	failed  bool
}

func deadline(ctx context.Context, timeout time.Duration) time.Time {
	now := time.Now()
	limit, ok := ctx.Deadline()
	if timeout > 0 && (!ok || now.Add(timeout).Before(limit)) {
		return now.Add(timeout)
	}
	return limit
}

func (s *Stream) Call(ctx context.Context, request Request) (Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return Response{}, fmt.Errorf("control stream cannot be reused after I/O failure")
	}
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	if request.Protocol == 0 {
		request.Protocol = Protocol
	}
	if err := s.conn.SetDeadline(deadline(ctx, s.timeout)); err != nil {
		return Response{}, err
	}
	stop := context.AfterFunc(ctx, func() { s.conn.Close() })
	defer stop()
	if err := s.encoder.Encode(request); err != nil {
		s.failed = true
		return Response{}, err
	}
	if !s.scanner.Scan() {
		s.failed = true
		if err := s.scanner.Err(); err != nil {
			return Response{}, err
		}
		return Response{}, io.ErrUnexpectedEOF
	}
	var response Response
	if err := json.Unmarshal(s.scanner.Bytes(), &response); err != nil {
		s.failed = true
		return Response{}, err
	}
	if response.Protocol != Protocol || (response.Op != request.Op && response.Error == nil) {
		s.failed = true
		return Response{}, fmt.Errorf("unexpected response to %q", request.Op)
	}
	if response.Error != nil {
		return response, response.Error
	}
	return response, nil
}

func (s *Stream) Close() error {
	return s.conn.Close()
}
