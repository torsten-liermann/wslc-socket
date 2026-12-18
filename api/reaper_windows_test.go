//go:build windows

package api

import (
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/Microsoft/go-winio"
)

func TestClientProcessIDOverNamedPipe(t *testing.T) {
	pipePath := fmt.Sprintf(`\\.\pipe\wslc-socket-pid-test-%d-%d`, os.Getpid(), time.Now().UnixNano())
	ln, err := winio.ListenPipe(pipePath, nil)
	if err != nil {
		t.Fatalf("ListenPipe: %v", err)
	}
	defer ln.Close()

	pidCh := make(chan uint32, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if pid, ok := clientProcessID(conn); ok {
			pidCh <- pid
		}
	}()

	clientConn, err := winio.DialPipe(pipePath, nil)
	if err != nil {
		t.Fatalf("DialPipe: %v", err)
	}
	defer clientConn.Close()

	select {
	case pid := <-pidCh:
		if pid != uint32(os.Getpid()) {
			t.Errorf("clientProcessID = %d, want %d", pid, os.Getpid())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for clientProcessID")
	}
}

func TestProcessWaiterExitAndCleanShutdown(t *testing.T) {
	cmd := exec.Command("ping.exe", "-n", "30", "127.0.0.1")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start ping.exe: %v", err)
	}
	pid := uint32(cmd.Process.Pid)
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

	// Close cancels an active waiter cleanly before destroying stopEvt.
	r := newSessionReaper(func(string) { t.Error("unexpected cleanup on Close") })
	r.Observe("sid-close", pid, false)()
	r.Close()

	w := newProcessWaiter()
	var wg sync.WaitGroup
	handleCh, pollCh := make(chan bool, 1), make(chan bool, 1)
	wg.Add(2)
	if err := w.Watch(pid, func(ok bool) { defer wg.Done(); handleCh <- ok }); err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if err := w.pollSnapshot(pid, func(ok bool) { defer wg.Done(); pollCh <- ok }); err != nil {
		t.Fatalf("pollSnapshot: %v", err)
	}
	defer func() { w.SignalStop(); wg.Wait(); w.Destroy() }()

	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	for name, ch := range map[string]chan bool{"Watch": handleCh, "pollSnapshot": pollCh} {
		select {
		case ok := <-ch:
			if !ok {
				t.Errorf("%s reported exited=false", name)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s did not signal after child exit", name)
		}
	}
}
