//go:build windows

package api

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Microsoft/go-winio"
	"github.com/jraylan/wslc-socket/internal/fakewslc"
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

func TestContainerAttachNamedPipeWithStdin(t *testing.T) {
	startPipeAttach := func(t *testing.T, cfg *winio.PipeConfig, attachFake fakewslc.Fake) (io.ReadWriteCloser, *bufio.Reader, *fakewslc.Recorder, <-chan struct{}) {
		t.Helper()
		s, rec := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container inspect": {Stdout: `[{"State":{"Status":"running"}}]`},
				"container attach":  attachFake,
			},
		})
		pipePath := fmt.Sprintf(`\\.\pipe\wslc-attach-test-%d-%d`, os.Getpid(), time.Now().UnixNano())
		ln, err := winio.ListenPipe(pipePath, cfg)
		if err != nil {
			t.Fatalf("ListenPipe: %v", err)
		}
		handlerDone := make(chan struct{})
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(handlerDone)
			s.engine.ServeHTTP(w, r)
		})}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close(); _ = ln.Close() })

		conn, err := winio.DialPipe(pipePath, nil)
		if err != nil {
			t.Fatalf("DialPipe: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		_, err = io.WriteString(conn, "POST /v1.57/containers/web/attach?stdin=1&stdout=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
		if err != nil {
			t.Fatalf("write attach request: %v", err)
		}
		br := bufio.NewReader(conn)
		statusLine, err := br.ReadString('\n')
		if err != nil || !strings.HasPrefix(statusLine, "HTTP/1.1 101") {
			t.Fatalf("status line = %q, err = %v", statusLine, err)
		}
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("read upgrade headers: %v", err)
			}
			if line == "\r\n" {
				break
			}
		}
		return conn, br, rec, handlerDone
	}

	waitAttachStarted := func(t *testing.T, rec *fakewslc.Recorder) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for len(rec.Calls()) < 2 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if len(rec.Calls()) < 2 {
			t.Fatalf("fake attach did not start: calls=%q", rec.Calls())
		}
	}

	t.Run("cancels silent child when byte-mode pipe closes", func(t *testing.T) {
		conn, _, rec, handlerDone := startPipeAttach(t, nil, fakewslc.Fake{Delay: 10 * time.Second, SkipStdin: true})
		waitAttachStarted(t, rec)
		_ = conn.Close()
		select {
		case <-handlerDone:
		case <-time.After(3 * time.Second):
			t.Fatal("containerAttach with stdin=1 did not kill silent child after named pipe closed")
		}
	})

	t.Run("preserves CloseWrite on message-mode pipe", func(t *testing.T) {
		conn, br, rec, handlerDone := startPipeAttach(t, &winio.PipeConfig{MessageMode: true}, fakewslc.Fake{Stdout: "pong\n"})
		if _, err := io.WriteString(conn, "ping\n"); err != nil {
			t.Fatalf("write stdin: %v", err)
		}
		cw, ok := conn.(interface{ CloseWrite() error })
		if !ok {
			t.Fatal("message-mode pipe does not implement CloseWrite")
		}
		if err := cw.CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
		body, err := io.ReadAll(br)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if o, _ := readFrames(t, body); o != "pong\n" {
			t.Errorf("stdout = %q, want pong\\n", o)
		}
		if got := string(rec.LastStdin()); got != "ping\n" {
			t.Errorf("stdin = %q, want ping\\n", got)
		}
		<-handlerDone
	})

	t.Run("cancels silent child when message-mode pipe closes after CloseWrite", func(t *testing.T) {
		conn, _, rec, handlerDone := startPipeAttach(t, &winio.PipeConfig{MessageMode: true}, fakewslc.Fake{Delay: 10 * time.Second, SkipStdin: true})
		waitAttachStarted(t, rec)
		if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
		_ = conn.Close()
		select {
		case <-handlerDone:
		case <-time.After(3 * time.Second):
			t.Fatal("containerAttach did not kill silent child after message-mode pipe closed")
		}
	})
}
