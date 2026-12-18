//go:build windows

package api

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Microsoft/go-winio"
	"github.com/jraylan/wslc-socket/internal/fakewslc"
	"github.com/jraylan/wslc-socket/storage"
	"golang.org/x/sys/windows"
)

func dialAttachPipe(t *testing.T, s *Server, msgMode bool, query string) (net.Conn, *bufio.Reader, <-chan struct{}) {
	t.Helper()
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
	if _, err := io.WriteString(conn, "POST /v1.57/containers/web/attach?"+query+" HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"); err != nil {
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
	return conn, br, handlerDone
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
			conn, _, handlerDone := dialAttachPipe(t, s, msgMode, "stdin=1&stdout=1&stream=1")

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

// docker run without -i sends CloseWrite immediately after attach on a
// message-mode pipe: the stream must stay open while the client stays
// connected, and still cancel a silent child if the client closes later.
func TestContainerAttachNamedPipeHalfCloseThenDisconnect(t *testing.T) {
	t.Run("CloseWrite keeps silent child alive until full close", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container inspect": {Stdout: `[{"State":{"Status":"running"}}]`},
				"container attach":  {Delay: 10 * time.Second, SkipStdin: true},
			},
		})
		conn, _, handlerDone := dialAttachPipe(t, s, true, "stdout=1&stream=1")

		deadline := time.Now().Add(2 * time.Second)
		for len(rec.Calls()) < 2 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if len(rec.Calls()) < 2 {
			t.Fatalf("fake attach did not start: calls=%q", rec.Calls())
		}

		if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
		select {
		case <-handlerDone:
			t.Fatal("containerAttach exited after CloseWrite while pipe was still open")
		case <-time.After(250 * time.Millisecond):
		}

		_ = conn.Close()
		select {
		case <-handlerDone:
		case <-time.After(3 * time.Second):
			t.Fatal("containerAttach did not kill silent child after closing half-closed pipe")
		}
	})

	t.Run("CloseWrite preserves delayed container output", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container inspect": {Stdout: `[{"State":{"Status":"running"}}]`},
				"container attach":  {Delay: 150 * time.Millisecond, Stdout: "hi-after-halfclose\n", SkipStdin: true},
			},
		})
		conn, br, _ := dialAttachPipe(t, s, true, "stdout=1&stream=1")
		if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatalf("CloseWrite: %v", err)
		}
		body, err := io.ReadAll(br)
		if err != nil {
			t.Fatalf("read after CloseWrite: %v", err)
		}
		if o, _ := readFrames(t, body); o != "hi-after-halfclose\n" {
			t.Errorf("stdout = %q, want hi-after-halfclose\\n", o)
		}
	})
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
