//go:build windows

package api

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"golang.org/x/sys/windows"
)

var procPeekNamedPipe = windows.NewLazySystemDLL("kernel32.dll").NewProc("PeekNamedPipe")

const pipeDisconnectPollInterval = 100 * time.Millisecond

// watchPipeDisconnect checks a Windows named pipe immediately after a
// half-close EOF and keeps observing it until ctx ends, connClosed is set
// under mu, or the peer disconnects (invoking onBroken). Non-pipe connections
// (such as TCP) return immediately without cancelling half-closed streams.
func watchPipeDisconnect(ctx context.Context, conn net.Conn, mu *sync.Mutex, connClosed *bool, onBroken func()) {
	fc, ok := conn.(interface{ Fd() uintptr })
	if !ok {
		return
	}
	check := func() (broken, stop bool) {
		mu.Lock()
		defer mu.Unlock()
		if *connClosed {
			return false, true
		}
		fd := fc.Fd()
		if fd == 0 || fd == ^uintptr(0) {
			return false, true
		}
		r1, _, err := procPeekNamedPipe.Call(fd, 0, 0, 0, 0, 0)
		if r1 != 0 {
			return false, false
		}
		return errors.Is(err, windows.ERROR_BROKEN_PIPE) || errors.Is(err, windows.ERROR_PIPE_NOT_CONNECTED), true
	}
	ticker := time.NewTicker(pipeDisconnectPollInterval)
	defer ticker.Stop()
	for {
		if broken, stop := check(); stop {
			if broken {
				onBroken()
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
