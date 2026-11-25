package control

import (
	"fmt"
	"net"
	"os"
	"syscall"
)

// Peers are always local and use the same effective UID as the serving
// process. This check uses the live Unix socket identity, not a request field.
type Peer struct {
	PID int32
	UID uint32
	GID uint32
}

func peerIdentity(conn *net.UnixConn) (Peer, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return Peer{}, err
	}
	var credentials *syscall.Ucred
	var socketErr error
	if err := raw.Control(func(fd uintptr) {
		credentials, socketErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil {
		return Peer{}, err
	}
	if socketErr != nil {
		return Peer{}, socketErr
	}
	if credentials == nil || credentials.Pid == 0 {
		return Peer{}, fmt.Errorf("socket has no local peer")
	}
	return Peer{PID: credentials.Pid, UID: credentials.Uid, GID: credentials.Gid}, nil
}

func ownerPeer(conn *net.UnixConn) bool {
	peer, err := peerIdentity(conn)
	return err == nil && peer.UID == uint32(os.Geteuid())
}
