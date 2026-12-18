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
	// Direct deterministic ordering test: client exits while create is in flight,
	// cleanup must wait until release() runs and fire immediately afterward.
	cleaned := make(chan string, 1)
	var exitFn func(bool)
	r := newSessionReaper(func(sid string) { cleaned <- sid })
	defer r.Close()
	r.watchProcess = func(_ uint32, fn func(bool)) error {
		exitFn = fn
		return nil
	}

	release := r.Observe("sid-slow", 8888, true)
	exitFn(true) // client dies mid-create
	select {
	case sid := <-cleaned:
		t.Fatalf("cleanup for %q ran before in-flight create released", sid)
	default:
	}

	release()
	select {
	case sid := <-cleaned:
		if sid != "sid-slow" {
			t.Fatalf("cleaned = %q, want sid-slow", sid)
		}
	default:
		t.Fatal("cleanup did not run when in-flight create released")
	}

	// Verify opt-in and HTTP create-route detection separately.
	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/v1.44/containers/create", true},
		{http.MethodPost, "/v1.44/volumes/create", true},
		{http.MethodPost, "/v1.44/networks/create", true},
		{http.MethodGet, "/v1.44/containers/create", false},
		{http.MethodPost, "/v1.44/containers/web/start", false},
	} {
		if got := isResourceCreate(tc.method, tc.path); got != tc.want {
			t.Errorf("isResourceCreate(%q, %q) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}

	s, _ := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container create": {Stdout: "tc-created\n"},
		},
	})
	if s.reaper != nil {
		t.Fatal("reaper should be nil until EnableSessionReaper")
	}
	s.EnableSessionReaper()
	httpCleaned := make(chan string, 1)
	var httpExit func(bool)
	s.reaper.watchProcess = func(_ uint32, fn func(bool)) error {
		httpExit = fn
		return nil
	}
	s.reaper.cleanup = func(sid string) { httpCleaned <- sid }

	req := httptest.NewRequest(http.MethodPost, "/v1.44/containers/create", strings.NewReader(`{"Image":"alpine"}`))
	req = req.WithContext(withClientPID(req.Context(), 9999))
	req.Header.Set("x-tc-sid", "sid-http")
	if w := httptest.NewRecorder(); func() int { s.engine.ServeHTTP(w, req); return w.Code }() != http.StatusCreated {
		t.Fatalf("create status != 201")
	}
	if httpExit == nil {
		t.Fatal("middleware did not register watchProcess for x-tc-sid request")
	}
	httpExit(true)
	if got := <-httpCleaned; got != "sid-http" {
		t.Fatalf("http cleaned = %q, want sid-http", got)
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
