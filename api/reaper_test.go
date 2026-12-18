package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

func TestSessionReaperLifecycleAndErrors(t *testing.T) {
	var mu sync.Mutex
	onDone := map[uint32]func(bool){}
	cleaned := make(chan string, 4)

	r := newSessionReaper(func(sid string) { cleaned <- sid })
	defer r.Close()
	r.watchProcess = func(pid uint32, fn func(bool)) error {
		switch pid {
		case 4242:
			return errProcessGone
		case 4243:
			return errors.New("unsupported")
		}
		mu.Lock()
		onDone[pid] = fn
		mu.Unlock()
		return nil
	}

	r.Observe("sid-a", 1001, false)()
	r.Observe("sid-a", 1001, false)() // deduplicated
	r.Observe("sid-b", 1002, false)()
	r.Observe("", 1003, false)()
	r.Observe("sid-zero", 0, false)()
	r.Observe("sid-err", 4243, false)()
	r.Observe("sid-gone", 4242, false)()

	if got := <-cleaned; got != "sid-gone" {
		t.Fatalf("cleaned = %q, want sid-gone", got)
	}
	mu.Lock()
	if len(onDone) != 2 {
		t.Fatalf("watched pids = %d, want 2", len(onDone))
	}
	exitA, exitB := onDone[1001], onDone[1002]
	mu.Unlock()

	go exitA(true)
	if got := <-cleaned; got != "sid-a" {
		t.Fatalf("cleaned = %q, want sid-a", got)
	}
	select {
	case sid := <-cleaned:
		t.Fatalf("unexpected cleanup for %q while pid 1002 is alive", sid)
	case <-time.After(20 * time.Millisecond):
	}
	go exitB(true)
	if got := <-cleaned; got != "sid-b" {
		t.Fatalf("cleaned = %q, want sid-b", got)
	}
}

func TestSessionReaperOptInAndInFlightCreate(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container create": {Stdout: "tc-delayed\n", Delay: 150 * time.Millisecond},
		},
	})
	if s.reaper != nil {
		t.Fatal("reaper should be nil until EnableSessionReaper")
	}
	s.EnableSessionReaper()

	var exitFn func(bool)
	started := make(chan struct{})
	cleaned := make(chan time.Time, 1)
	s.reaper.watchProcess = func(_ uint32, fn func(bool)) error {
		exitFn = fn
		close(started)
		return nil
	}
	s.reaper.cleanup = func(sid string) {
		if sid == "sid-slow" {
			cleaned <- time.Now()
		}
	}

	createDone := make(chan time.Time, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1.44/containers/create", strings.NewReader(`{"Image":"alpine"}`))
		req = req.WithContext(withClientPID(req.Context(), 8888))
		req.Header.Set("x-tc-sid", "sid-slow")
		s.engine.ServeHTTP(httptest.NewRecorder(), req)
		createDone <- time.Now()
	}()

	<-started
	go exitFn(true) // client dies mid-create
	select {
	case <-cleaned:
		t.Fatal("cleanup ran before in-flight create finished")
	case <-time.After(60 * time.Millisecond):
	}
	finished := <-createDone
	select {
	case at := <-cleaned:
		if at.Before(finished.Add(-5 * time.Millisecond)) {
			t.Errorf("cleanup (%v) preceded create finish (%v)", at, finished)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for deferred cleanup")
	}
}

func TestCleanupSessionDeletesOnlyExactLabelMatches(t *testing.T) {
	rows := `[` +
		`{"Names":"tc-c1","Name":"tc-r1","Labels":"org.testcontainers=true,org.testcontainers.sessionId=sid-1"},` +
		`{"Names":"other-c","Name":"other-r","Labels":"org.testcontainers=true,org.testcontainers.sessionId=sid-2"},` +
		`{"Names":"foreign-c","Name":"anon-unlabeled-vol","Labels":""}` +
		`]`
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: rows})

	s.cleanupSession("sid-1")
	s.cleanupSession("")
	s.cleanupSession("   ")

	want := [][]string{
		{"container", "ls", "--all", "--format", "json", "--filter", "label=org.testcontainers.sessionId=sid-1"},
		{"container", "rm", "--force", "tc-c1"},
		{"network", "ls", "--format", "json", "--filter", "label=org.testcontainers.sessionId=sid-1"},
		{"network", "rm", "tc-r1"},
		{"volume", "ls", "--format", "json", "--filter", "label=org.testcontainers.sessionId=sid-1"},
		{"volume", "rm", "tc-r1"},
	}
	calls := rec.Calls()
	if len(calls) != len(want) {
		t.Fatalf("wslc calls = %q, want %q", calls, want)
	}
	for i := range want {
		if !slices.Equal(calls[i], want[i]) {
			t.Errorf("call[%d] = %q, want %q", i, calls[i], want[i])
		}
	}
}
