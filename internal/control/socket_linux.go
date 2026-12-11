package control

import (
	"context"
	"errors"
	"net"
	"syscall"
)

func connectionRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

// peerCloseEvents are the epoll events that mean the client has gone away
// while a request is still in flight (for example a queued publish whose
// caller timed out or was killed). EPOLLIN is intentionally not requested:
// the request frame has already been consumed by the scanner and this
// protocol never pipelines.
const peerCloseEvents = syscall.EPOLLHUP | syscall.EPOLLERR | syscall.EPOLLRDHUP

// watchPeerClose cancels ctx when conn reports a peer hangup/error. It watches
// the raw descriptor through a private epoll instance without reading bytes,
// so it never steals a frame from the connection's bufio.Scanner and does not
// interfere with the net package's own poller. The returned stop function ends
// the watcher after dispatch returns; EpollWait uses a short timeout so the
// watcher exits promptly.
func watchPeerClose(ctx context.Context, cancel context.CancelFunc, conn *net.UnixConn) (stop func()) {
	stopCh := make(chan struct{})
	var fd int
	if raw, err := conn.SyscallConn(); err == nil {
		_ = raw.Control(func(descriptor uintptr) { fd = int(descriptor) })
	}
	go func() {
		if fd == 0 {
			return
		}
		epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
		if err != nil {
			return
		}
		defer syscall.Close(epfd)
		interest := syscall.EpollEvent{Events: peerCloseEvents, Fd: int32(fd)}
		if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, fd, &interest); err != nil {
			return
		}
		events := make([]syscall.EpollEvent, 8)
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			default:
			}
			n, errno := syscall.EpollWait(epfd, events, 50)
			if errno == syscall.EINTR {
				continue
			}
			if errno != nil {
				return
			}
			for i := 0; i < n; i++ {
				if events[i].Fd == int32(fd) && events[i].Events&peerCloseEvents != 0 {
					cancel()
					return
				}
			}
		}
	}()
	return func() {
		select {
		case <-stopCh:
		default:
			close(stopCh)
		}
	}
}
