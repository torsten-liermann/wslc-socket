package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
	"github.com/jraylan/wslc-socket/storage"
)

func TestExecOpts(t *testing.T) {
	got := execOpts(storage.ExecConfig{
		Tty: true, AttachStdin: true, User: "1000", WorkingDir: "/w",
		Env: []string{"A=1", "B=2"}, Privileged: true,
	})
	want := []string{"--tty", "--interactive", "--user", "1000", "--workdir", "/w", "--env", "A=1", "--env", "B=2"}
	if !slices.Equal(got, want) {
		t.Errorf("execOpts\n got: %q\nwant: %q", got, want)
	}
	if len(execOpts(storage.ExecConfig{AttachStdout: true})) != 0 {
		t.Error("attaching stdout alone must not add flags")
	}
}

func TestContainerExecCreateDoesNotCallWslc(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	id := s.Store.Register("job")

	w := do(s, http.MethodPost, "/v1.54/containers/"+id+"/exec", `{"Cmd":["id","-u"],"AttachStdout":true}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	execID := decode[map[string]string](t, w)["Id"]
	cfg, _, ok := s.Store.Exec(execID)
	if !ok || cfg.Container != "job" || !slices.Equal(cfg.Cmd, []string{"id", "-u"}) {
		t.Fatalf("stored exec = %+v, %v", cfg, ok)
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("create should not run anything, wslc got %q", calls)
	}

	if w := do(s, http.MethodPost, "/v1.54/containers/"+id+"/exec", `{"Cmd":[]}`); w.Code != http.StatusBadRequest {
		t.Errorf("empty Cmd: status = %d, want 400", w.Code)
	}
}

// readFrames splits a multiplexed stream into stdout and stderr.
func readFrames(t *testing.T, b []byte) (stdout, stderr string) {
	t.Helper()
	var o, e strings.Builder
	for len(b) > 0 {
		if len(b) < 8 {
			t.Fatalf("truncated frame header: %q", b)
		}
		n := int(binary.BigEndian.Uint32(b[4:8]))
		payload := string(b[8 : 8+n])
		switch b[0] {
		case 1:
			o.WriteString(payload)
		case 2:
			e.WriteString(payload)
		default:
			t.Fatalf("bad stream type %d", b[0])
		}
		b = b[8+n:]
	}
	return o.String(), e.String()
}

func TestRunExecFramesOutputAndRecordsExit(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "1000\n", Stderr: "warn\n", ExitCode: 7})
	execID := s.Store.RegisterExec(storage.ExecConfig{
		Container: "job", Cmd: []string{"id", "-u"}, User: "runner",
		AttachStdout: true, AttachStderr: true,
	})

	var out bytes.Buffer
	if code := s.runExec(execID, mustExec(t, s, execID), nil, &out); code != 7 {
		t.Errorf("exit = %d, want 7", code)
	}
	o, e := readFrames(t, out.Bytes())
	if o != "1000\n" || e != "warn\n" {
		t.Errorf("stdout=%q stderr=%q", o, e)
	}
	want := []string{"container", "exec", "--user", "runner", "job", "id", "-u"}
	if got := rec.Last(); !slices.Equal(got, want) {
		t.Errorf("wslc args = %q", got)
	}
	if _, st, _ := s.Store.Exec(execID); st.Running || st.ExitCode != 7 {
		t.Errorf("state = %+v", st)
	}
}

func TestRunExecTtyIsRaw(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: "hello"})
	execID := s.Store.RegisterExec(storage.ExecConfig{Container: "job", Cmd: []string{"sh"}, Tty: true, AttachStdout: true})
	var out bytes.Buffer
	s.runExec(execID, mustExec(t, s, execID), nil, &out)
	if out.String() != "hello" {
		t.Errorf("tty output = %q, want it unframed", out.String())
	}
}

func TestRunExecStdin(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	execID := s.Store.RegisterExec(storage.ExecConfig{Container: "job", Cmd: []string{"cat"}, AttachStdin: true})
	s.runExec(execID, mustExec(t, s, execID), strings.NewReader("input"), io.Discard)
	if got := string(rec.LastStdin()); got != "input" {
		t.Errorf("stdin = %q", got)
	}
}

// A client that keeps its write side open must not hang the exec after the
// process exits.
func TestRunExecDoesNotWaitForOpenStdin(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{SkipStdin: true})
	execID := s.Store.RegisterExec(storage.ExecConfig{Container: "job", Cmd: []string{"true"}, AttachStdin: true})
	pr, pw := io.Pipe()
	defer pw.Close()
	done := make(chan int, 1)
	go func() { done <- s.runExec(execID, mustExec(t, s, execID), pr, io.Discard) }()
	select {
	case <-done:
	case <-timeAfter(10):
		t.Fatal("runExec still waiting on stdin after the process exited")
	}
}

func mustExec(t *testing.T, s *Server, id string) storage.ExecConfig {
	t.Helper()
	cfg, _, ok := s.Store.Exec(id)
	if !ok {
		t.Fatalf("exec %s not found", id)
	}
	return cfg
}

func TestExecStartHijacksWith101(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: "0\n"})
	execID := s.Store.RegisterExec(storage.ExecConfig{Container: "job", Cmd: []string{"id", "-u"}, AttachStdout: true})

	srv := httptest.NewServer(s.engine)
	defer srv.Close()
	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	io.WriteString(conn, "POST /v1.54/exec/"+execID+"/start HTTP/1.1\r\nHost: x\r\n"+
		"Content-Type: application/json\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Length: 2\r\n\r\n{}")

	all, _ := io.ReadAll(conn)
	head, body, ok := bytes.Cut(all, []byte("\r\n\r\n"))
	if !ok {
		t.Fatalf("no header terminator in %q", all)
	}
	if !bytes.HasPrefix(head, []byte("HTTP/1.1 101")) || !bytes.Contains(head, []byte(multiplexedStream)) {
		t.Errorf("response head = %q", head)
	}
	if o, _ := readFrames(t, body); o != "0\n" {
		t.Errorf("stdout = %q", o)
	}

	w := do(s, http.MethodGet, "/v1.54/exec/"+execID+"/json", "")
	got := decode[map[string]any](t, w)
	if got["ExitCode"] != float64(0) || got["Running"] != false {
		t.Errorf("inspect = %v", got)
	}
}

func TestExecInspectAndResizeUnknown(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{})
	if w := do(s, http.MethodGet, "/v1.54/exec/nope/json", ""); w.Code != http.StatusNotFound {
		t.Errorf("inspect unknown = %d", w.Code)
	}
	if w := do(s, http.MethodPost, "/v1.54/exec/nope/resize?h=1&w=1", ""); w.Code != http.StatusNotFound {
		t.Errorf("resize unknown = %d", w.Code)
	}
	execID := s.Store.RegisterExec(storage.ExecConfig{Container: "job", Cmd: []string{"sh"}})
	if w := do(s, http.MethodPost, "/v1.54/exec/"+execID+"/resize?h=40&w=120", ""); w.Code != http.StatusOK {
		t.Errorf("resize = %d, want 200 no-op", w.Code)
	}
	got := decode[map[string]any](t, do(s, http.MethodGet, "/v1.54/exec/"+execID+"/json", ""))
	if pc := got["ProcessConfig"].(map[string]any); pc["entrypoint"] != "sh" {
		t.Errorf("ProcessConfig = %v", pc)
	}
}

// docker run --rm attaches before the container exits and keeps the hijacked
// socket open while waiting for the server to finish; attach must close the
// connection once the wslc child exits rather than waiting on client stdin.
func TestContainerAttachDoesNotHangOnOpenSocket(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: "hello\n", Stderr: "warn\n", SkipStdin: true})

	srv := httptest.NewServer(s.engine)
	defer srv.Close()
	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(conn, "POST /v1.57/containers/web/attach?stdout=1&stderr=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")

	all, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("attach hung or failed: %v", err)
	}
	head, body, ok := bytes.Cut(all, []byte("\r\n\r\n"))
	if !ok {
		t.Fatalf("no header terminator in %q", all)
	}
	if !bytes.HasPrefix(head, []byte("HTTP/1.1 101")) || !bytes.Contains(head, []byte(multiplexedStream)) {
		t.Errorf("response head = %q", head)
	}
	o, e := readFrames(t, body)
	if o != "hello\n" || e != "warn\n" {
		t.Errorf("stdout=%q stderr=%q, want hello and warn", o, e)
	}
}

// Over TCP, `docker run` without -i half-closes its write side right after
// attach; the server must keep streaming output until the container exits.
func TestContainerAttachPreservesCloseWriteWithoutStdin(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container inspect": {Stdout: `[{"State":{"Status":"running"}}]`},
			"container attach":  {Stdout: "hi\n", Stderr: "err\n", SkipStdin: true},
		},
	})

	srv := httptest.NewServer(s.engine)
	defer srv.Close()

	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(conn, "POST /v1.57/containers/web/attach?stdout=1&stderr=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	all, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read after CloseWrite: %v", err)
	}
	_, body, ok := bytes.Cut(all, []byte("\r\n\r\n"))
	if !ok {
		t.Fatalf("no header terminator in %q", all)
	}
	o, e := readFrames(t, body)
	if o != "hi\n" || e != "err\n" {
		t.Errorf("stdout=%q stderr=%q, want hi\\n and err\\n", o, e)
	}
}

func TestContainerAttachPreservesCloseWriteWithStdin(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container inspect": {Stdout: `[{"State":{"Status":"running"}}]`},
			"container attach":  {Stdout: "pong\n"},
		},
	})

	srv := httptest.NewServer(s.engine)
	defer srv.Close()
	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(conn, "POST /v1.57/containers/web/attach?stdin=1&stdout=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\nping\n")
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	all, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read after CloseWrite: %v", err)
	}
	_, body, ok := bytes.Cut(all, []byte("\r\n\r\n"))
	if !ok {
		t.Fatalf("no header terminator in %q", all)
	}
	o, _ := readFrames(t, body)
	if o != "pong\n" {
		t.Errorf("stdout = %q, want pong\\n", o)
	}
	if got := string(rec.LastStdin()); got != "ping\n" {
		t.Errorf("stdin = %q, want ping\\n", got)
	}
}

func TestContainerAttachExitsOnFailedStart(t *testing.T) {
	realID := strings.Repeat("b", 64)
	s, rec := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container create":  {Stdout: realID + "\n"},
			"container inspect": {Stdout: `[{"State":{"Status":"created"}}]`},
			"container start":   {Stderr: "stat /bin/sh: no such file or directory", ExitCode: 1},
		},
	})
	cw := do(s, http.MethodPost, "/v1.57/containers/create?name=bad", `{"Image":"alpine"}`)
	if cw.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", cw.Code, cw.Body)
	}
	createID := decode[map[string]any](t, cw)["Id"].(string)

	srv := httptest.NewServer(s.engine)
	defer srv.Close()

	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	// Attach by createID (resolves to 64-hex realID), start by container name ("bad").
	_, _ = io.WriteString(conn, "POST /v1.57/containers/"+createID+"/attach?stdout=1&stderr=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")

	// Read the 101 header so we know watchStart is registered, then trigger a failed start.
	buf := make([]byte, 256)
	n, err := conn.Read(buf)
	if err != nil || !bytes.Contains(buf[:n], []byte("101 UPGRADED")) {
		t.Fatalf("attach header = %q, err = %v", buf[:n], err)
	}
	if w := do(s, http.MethodPost, "/v1.57/containers/bad/start", ""); w.Code != http.StatusInternalServerError {
		t.Fatalf("start status = %d, want 500", w.Code)
	}
	rest, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("attach hung after failed start: %v", err)
	}
	if len(rest) != 0 {
		t.Errorf("unexpected attach body after failed start: %q", rest)
	}
	for _, call := range rec.Calls() {
		if len(call) >= 2 && call[0] == "container" && call[1] == "logs" {
			t.Errorf("container logs must not run after failed start: %q", call)
		}
	}
}

func TestContainerStartAutoRemoveCleansUpOnFailure(t *testing.T) {
	realID := strings.Repeat("c", 64)
	s, rec := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container create": {Stdout: realID + "\n"},
			"container start":  {Stderr: "stat /bin/sh: no such file or directory", ExitCode: 1},
			"container rm":     {},
		},
	})
	w := do(s, http.MethodPost, "/v1.57/containers/create?name=rmfail", `{"Image":"alpine","HostConfig":{"AutoRemove":true}}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", w.Code, w.Body)
	}
	// Start by container name even though wslc create returned a 64-hex ID.
	if w := do(s, http.MethodPost, "/v1.57/containers/rmfail/start", ""); w.Code != http.StatusInternalServerError {
		t.Fatalf("start = %d, want 500", w.Code)
	}
	if got := rec.Last(); !slices.Equal(got, []string{"container", "rm", "--force", "--volumes", "rmfail"}) {
		t.Errorf("last call = %q, want forced rm --volumes of AutoRemove container", got)
	}
	if len(s.meta) != 0 {
		t.Errorf("meta after failed --rm start = %v, want empty", s.meta)
	}
}

// Fast-exiting `docker run --rm` containers must not be removed until the
// attached `logs --follow` stream finishes reading their output.
func TestAutoRemoveWaitsForAttachBeforeRemoving(t *testing.T) {
	realID := strings.Repeat("e", 64)
	dieEvt := `{"Action":"die","timeNano":2000000000,"Actor":{"ID":"` + realID + `","Attributes":{"name":"fast","exitCode":"0"}}}` + "\n"
	s, rec := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container create":  {Stdout: realID + "\n"},
			"container inspect": {Stdout: `[{"Id":"` + realID + `","Name":"/fast","Created":"1970-01-01T00:00:01Z","State":{"Status":"created","Running":false}}]`},
			"container start":   {},
			"events":            {Stdout: dieEvt},
			"container logs":    {Delay: 120 * time.Millisecond, Stdout: "hi\n", SkipStdin: true},
			"container rm":      {},
		},
	})
	cw := do(s, http.MethodPost, "/v1.57/containers/create?name=fast", `{"Image":"alpine","HostConfig":{"AutoRemove":true}}`)
	if cw.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", cw.Code, cw.Body)
	}
	createID := decode[map[string]any](t, cw)["Id"].(string)

	srv := httptest.NewServer(s.engine)
	defer srv.Close()
	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(conn, "POST /v1.57/containers/"+createID+"/attach?stdout=1&stderr=1&stream=1 HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
	br := bufio.NewReader(conn)
	statusLine, err := br.ReadString('\n')
	if err != nil || !strings.HasPrefix(statusLine, "HTTP/1.1 101") {
		t.Fatalf("status = %q, err = %v", statusLine, err)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read headers: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}
	if w := do(s, http.MethodPost, "/v1.57/containers/"+createID+"/start", ""); w.Code != http.StatusNoContent {
		t.Fatalf("start = %d: %s", w.Code, w.Body)
	}
	body, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("read attach body: %v", err)
	}
	if o, _ := readFrames(t, body); o != "hi\n" {
		t.Errorf("stdout = %q, want hi\\n", o)
	}

	deadline := time.Now().Add(2 * time.Second)
	var logsIdx, rmIdx = -1, -1
	for time.Now().Before(deadline) {
		logsIdx, rmIdx = -1, -1
		for i, call := range rec.Calls() {
			if len(call) >= 2 && call[0] == "container" && call[1] == "logs" {
				logsIdx = i
			}
			if slices.Equal(call, []string{"container", "rm", "--force", "--volumes", "fast"}) {
				rmIdx = i
			}
		}
		if rmIdx >= 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if logsIdx < 0 || rmIdx < 0 || rmIdx < logsIdx {
		t.Fatalf("expected logs before rm --force --volumes; calls=%q", rec.Calls())
	}
}

func TestAwaitStartFastFailureBeforeInspect(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stderr: "WSLC_E_CONTAINER_NOT_FOUND", ExitCode: 1})
	ch := make(chan bool, 1)
	ch <- false
	waited, started := s.awaitStart(context.Background(), "gone", ch)
	if !waited || started {
		t.Errorf("awaitStart = (%v, %v), want (true, false)", waited, started)
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("unexpected wslc calls when startCh already signaled failure: %q", calls)
	}
}

func TestContainerArchivePutLargeBody(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	body := strings.Repeat("x", 4<<20)
	if w := do(s, http.MethodPut, "/v1.54/containers/job/archive?path=/", body); w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if got := rec.LastStdin(); len(got) != len(body) {
		t.Errorf("wslc got %d bytes on stdin, want %d", len(got), len(body))
	}
}

func timeAfter(seconds int) <-chan time.Time { return time.After(time.Duration(seconds) * time.Second) }
