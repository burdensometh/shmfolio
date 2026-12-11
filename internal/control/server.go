package control

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"shmfolio/internal/producer"
)

type ServerConfig struct {
	Path           string
	IdleTimeout    time.Duration
	SweepInterval  time.Duration
	MaxConnections int
	Ready          func(string)
}

func ServerDefaults(path string) ServerConfig {
	return ServerConfig{
		Path: path, IdleTimeout: 15 * time.Second, SweepInterval: 100 * time.Millisecond, MaxConnections: 128,
	}
}

type server struct {
	store       *producer.Store
	cfg         ServerConfig
	listener    *net.UnixListener
	mu          sync.Mutex
	connections map[*net.UnixConn]struct{}
	wg          sync.WaitGroup
	closing     bool
}

func Serve(ctx context.Context, store *producer.Store, cfg ServerConfig) error {
	if cfg.Path == "" || cfg.IdleTimeout <= 0 || cfg.SweepInterval <= 0 || cfg.MaxConnections < 1 {
		return fmt.Errorf("invalid server configuration")
	}
	listener, err := listen(cfg.Path)
	if err != nil {
		return err
	}
	s := &server{store: store, cfg: cfg, listener: listener, connections: make(map[*net.UnixConn]struct{})}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(cfg.SweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				s.stop()
				return
			case <-ticker.C:
				_ = store.Sweep()
			}
		}
	}()
	if cfg.Ready != nil {
		cfg.Ready(cfg.Path)
	}
	err = s.accept()
	cancel()
	<-stopped
	s.wg.Wait()
	return err
}

func listen(path string) (*net.UnixListener, error) {
	if len(path) > 103 {
		return nil, fmt.Errorf("Unix socket path is longer than 103 bytes")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("socket path %s is already in use", path)
		}
		// The caller owns the writer root. A surviving listener still wins.
		conn, probeErr := net.DialTimeout("unix", path, 300*time.Millisecond)
		if probeErr == nil {
			conn.Close()
			return nil, fmt.Errorf("socket %s already has a listener", path)
		}
		if !errors.Is(probeErr, os.ErrNotExist) && !connectionRefused(probeErr) {
			return nil, fmt.Errorf("cannot take over socket %s: %w", path, probeErr)
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	listener.SetUnlinkOnClose(true)
	if err := os.Chmod(path, 0600); err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	return listener, nil
}

func (s *server) accept() error {
	for {
		conn, err := s.listener.AcceptUnix()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if !ownerPeer(conn) {
			conn.Close()
			continue
		}
		s.mu.Lock()
		if s.closing || len(s.connections) >= s.cfg.MaxConnections {
			s.mu.Unlock()
			conn.Close()
			continue
		}
		s.connections[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.client(conn)
	}
}

func (s *server) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return
	}
	s.closing = true
	s.listener.Close()
	for conn := range s.connections {
		conn.Close()
	}
}

func (s *server) client(conn *net.UnixConn) {
	defer s.wg.Done()
	defer conn.Close()
	defer func() {
		s.mu.Lock()
		delete(s.connections, conn)
		s.mu.Unlock()
	}()
	in := bufio.NewScanner(conn)
	in.Buffer(make([]byte, 4096), FrameLimit)
	out := json.NewEncoder(conn)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		if !in.Scan() {
			return
		}
		request := Request{}
		response := Response{Protocol: Protocol}
		if err := Decode(in.Bytes(), &request); err != nil {
			response.Error = &producer.Problem{Code: producer.Invalid, Message: err.Error()}
		} else {
			// A queued publish can outlive the client's patience. Tie the
			// request context to the live connection so a disconnect or a
			// process exit removes the waiter from the FIFO queue instead of
			// leaving it to block later writers.
			ctx, cancel := context.WithCancel(context.Background())
			stopWatch := watchPeerClose(ctx, cancel, conn)
			response = dispatch(ctx, s.store, request)
			cancel()
			stopWatch()
		}
		_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.IdleTimeout))
		if err := out.Encode(response); err != nil {
			return
		}
	}
}
