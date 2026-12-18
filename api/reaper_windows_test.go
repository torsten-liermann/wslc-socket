//go:build windows

package api

import (
	"fmt"
	"os"
	"os/exec"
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
	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		pid, ok := clientProcessID(conn)
		if !ok {
			errCh <- fmt.Errorf("clientProcessID returned ok=false")
			return
		}
		pidCh <- pid
	}()

	clientConn, err := winio.DialPipe(pipePath, nil)
	if err != nil {
		t.Fatalf("DialPipe: %v", err)
	}
	defer clientConn.Close()

	select {
	case err := <-errCh:
		t.Fatal(err)
	case pid := <-pidCh:
		if pid != uint32(os.Getpid()) {
			t.Errorf("clientProcessID = %d, want %d", pid, os.Getpid())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for clientProcessID")
	}
}

func TestWatchProcessExitAndSnapshotFallback(t *testing.T) {
	cmd := exec.Command("ping.exe", "-n", "30", "127.0.0.1")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start ping.exe: %v", err)
	}
	pid := uint32(cmd.Process.Pid)
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()

	stop := make(chan struct{})
	defer close(stop)

	handleExited, err := watchProcessExit(pid, stop)
	if err != nil {
		t.Fatalf("watchProcessExit: %v", err)
	}
	pollExited, err := pollProcessSnapshot(pid, stop)
	if err != nil {
		t.Fatalf("pollProcessSnapshot: %v", err)
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("Kill: %v", err)
	}
	_ = cmd.Wait()

	select {
	case <-handleExited:
	case <-time.After(3 * time.Second):
		t.Fatal("watchProcessExit did not signal after child exit")
	}

	select {
	case <-pollExited:
	case <-time.After(3 * time.Second):
		t.Fatal("pollProcessSnapshot did not signal after child exit")
	}
}
