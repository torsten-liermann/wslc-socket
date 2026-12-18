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
	"github.com/jraylan/wslc-socket/storage"
	"golang.org/x/sys/windows"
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
	for _, msgMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("MessageMode=%v", msgMode), func(t *testing.T) {
			s, rec := newTestServer(t, fakewslc.Fake{
				Routes: map[string]fakewslc.Fake{
					"container inspect": {Stdout: `[{"State":{"Status":"running"}}]`},
					"container attach":  {Delay: 10 * time.Second, SkipStdin: true},
				},
			})
			pipePath := fmt.Sprintf(`\\.\pipe\wslc-attach-test-%v-%d-%d`, msgMode, os.Getpid(), time.Now().UnixNano())
			ln, err := winio.ListenPipe(pipePath, &winio.PipeConfig{MessageMode: msgMode})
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
			if _, err := io.WriteString(conn, "POST /v1.57/containers/web/attach?stdin=1&stdout=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"); err != nil {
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

			deadline := time.Now().Add(2 * time.Second)
			for len(rec.Calls()) < 2 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if len(rec.Calls()) < 2 {
				t.Fatalf("fake attach did not start: calls=%q", rec.Calls())
			}

			_ = conn.Close()
			select {
			case <-handlerDone:
			case <-time.After(3 * time.Second):
				t.Fatal("containerAttach with stdin=1 did not kill silent child after named pipe closed")
			}
		})
	}
}

// Message-mode named pipes deliver a zero-byte EOF message on CloseWrite so
// clients using Windows ReadFile directly (such as docker-java's NamedPipeSocket)
// observe clean EOF (n==0, err==nil) instead of ERROR_BROKEN_PIPE.
func TestExecStartNamedPipeMessageModeCleanEOF(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	execID := s.Store.RegisterExec(storage.ExecConfig{
		Container: "job", Cmd: []string{"cat"}, AttachStdin: true, AttachStdout: true, AttachStderr: true,
	})
	pipePath := fmt.Sprintf(`\\.\pipe\wslc-exec-eof-%d-%d`, os.Getpid(), time.Now().UnixNano())
	ln, err := winio.ListenPipe(pipePath, &winio.PipeConfig{MessageMode: true})
	if err != nil {
		t.Fatalf("ListenPipe: %v", err)
	}
	srv := &http.Server{Handler: s.engine}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close(); _ = ln.Close() })

	// Open the pipe with raw Win32 CreateFile like Java's AsynchronousFileChannel.
	// Retry briefly until srv.Serve enters Accept and opens the first instance.
	pathUTF16, _ := windows.UTF16PtrFromString(pipePath)
	var h windows.Handle
	for range 50 {
		h, err = windows.CreateFile(pathUTF16, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, 0, 0)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("CreateFile(%s): %v", pipePath, err)
	}
	t.Cleanup(func() { _ = windows.CloseHandle(h) })

	req := "POST /v1.57/exec/" + execID + "/start HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Length: 2\r\n\r\n{}"
	var written uint32
	if err := windows.WriteFile(h, []byte(req), &written, nil); err != nil {
		t.Fatalf("write request: %v", err)
	}
	// Read the 101 UPGRADED response header.
	buf := make([]byte, 512)
	var read uint32
	if err := windows.ReadFile(h, buf, &read, nil); err != nil {
		t.Fatalf("read header: %v", err)
	}
	if !strings.HasPrefix(string(buf[:read]), "HTTP/1.1 101") {
		t.Fatalf("header = %q", string(buf[:read]))
	}
	// Send stdin payload, then a 0-byte CloseWrite message so fakewslc's io.ReadAll(os.Stdin) completes.
	if err := windows.WriteFile(h, []byte("payload-bytes"), &written, nil); err != nil {
		t.Fatalf("write stdin: %v", err)
	}
	if err := windows.WriteFile(h, []byte{}, &written, nil); err != nil {
		t.Fatalf("write stdin EOF: %v", err)
	}
	// Expect a clean 0-byte ReadFile completion (EOF), NOT ERROR_BROKEN_PIPE.
	if err := windows.ReadFile(h, buf, &read, nil); err != nil || read != 0 {
		t.Fatalf("ReadFile at exec end: n=%d err=%v, want n=0 err=nil (clean 0-byte EOF)", read, err)
	}
	if got := string(rec.LastStdin()); got != "payload-bytes" {
		t.Errorf("stdin = %q, want payload-bytes", got)
	}
}
