package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

func TestSessionReaperTracksSessionsAndCleansOnExit(t *testing.T) {
	var mu sync.Mutex
	watchers := map[uint32]chan struct{}{}
	watchCalls := map[uint32]int{}
	cleaned := make(chan string, 4)

	r := newSessionReaper(func(sessionID string) {
		cleaned <- sessionID
	})
	defer r.Close()
	r.watchProcess = func(pid uint32, stop <-chan struct{}) (<-chan struct{}, error) {
		mu.Lock()
		defer mu.Unlock()
		watchCalls[pid]++
		ch := make(chan struct{})
		watchers[pid] = ch
		return ch, nil
	}

	// Repeated requests from the same PID and session only register one watcher.
	r.Observe("sid-alpha", 1001)
	r.Observe("sid-alpha", 1001)
	r.Observe("sid-beta", 1002)

	// Empty session ID or zero PID are ignored.
	r.Observe("", 1003)
	r.Observe("sid-zero", 0)

	mu.Lock()
	if watchCalls[1001] != 1 || watchCalls[1002] != 1 || len(watchCalls) != 2 {
		t.Fatalf("watchCalls = %v, want {1001:1, 1002:1}", watchCalls)
	}
	chAlpha := watchers[1001]
	chBeta := watchers[1002]
	mu.Unlock()

	// Neither process has exited yet -> no cleanup.
	select {
	case sid := <-cleaned:
		t.Fatalf("unexpected early cleanup for %q", sid)
	case <-time.After(30 * time.Millisecond):
	}

	// Process 1001 crashes -> only sid-alpha is cleaned up.
	close(chAlpha)
	select {
	case sid := <-cleaned:
		if sid != "sid-alpha" {
			t.Fatalf("cleaned = %q, want sid-alpha", sid)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for sid-alpha cleanup")
	}

	// sid-beta stays untouched while process 1002 is still running.
	select {
	case sid := <-cleaned:
		t.Fatalf("unexpected cleanup for %q while process 1002 is alive", sid)
	case <-time.After(30 * time.Millisecond):
	}

	// Process 1002 exits -> sid-beta is cleaned up.
	close(chBeta)
	select {
	case sid := <-cleaned:
		if sid != "sid-beta" {
			t.Fatalf("cleaned = %q, want sid-beta", sid)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for sid-beta cleanup")
	}
}

func TestSessionReaperErrorHandling(t *testing.T) {
	t.Run("already exited process triggers cleanup immediately", func(t *testing.T) {
		cleaned := make(chan string, 1)
		r := newSessionReaper(func(sessionID string) { cleaned <- sessionID })
		defer r.Close()
		r.watchProcess = func(uint32, <-chan struct{}) (<-chan struct{}, error) {
			return nil, errProcessGone
		}

		r.Observe("sid-gone", 4242)
		select {
		case sid := <-cleaned:
			if sid != "sid-gone" {
				t.Fatalf("cleaned = %q, want sid-gone", sid)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for immediate cleanup")
		}
	})

	t.Run("unexpected watch error does not trigger cleanup", func(t *testing.T) {
		cleaned := make(chan string, 1)
		r := newSessionReaper(func(sessionID string) { cleaned <- sessionID })
		defer r.Close()
		r.watchProcess = func(uint32, <-chan struct{}) (<-chan struct{}, error) {
			return nil, errors.New("watch unsupported")
		}

		r.Observe("sid-err", 4243)
		select {
		case sid := <-cleaned:
			t.Fatalf("unexpected cleanup for %q on watch error", sid)
		case <-time.After(30 * time.Millisecond):
		}
	})
}

func TestMiddlewareObservesTestcontainersHeaderAndClientPID(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{})
	defer s.Close()

	exited := make(chan struct{})
	cleaned := make(chan string, 1)
	s.reaper.watchProcess = func(pid uint32, stop <-chan struct{}) (<-chan struct{}, error) {
		if pid != 7777 {
			t.Errorf("watched pid = %d, want 7777", pid)
		}
		return exited, nil
	}
	s.reaper.cleanup = func(sessionID string) {
		cleaned <- sessionID
	}

	req := httptest.NewRequest(http.MethodGet, "/v1.44/_ping", nil)
	req = req.WithContext(withClientPID(req.Context(), 7777))
	req.Header.Set("x-tc-sid", "session-123")
	w := httptest.NewRecorder()
	s.engine.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET /v1.44/_ping = %d", w.Code)
	}

	close(exited)
	select {
	case sid := <-cleaned:
		if sid != "session-123" {
			t.Fatalf("cleaned = %q, want session-123", sid)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for middleware-observed session cleanup")
	}
}

func TestCleanupSessionDeletesOnlyExactLabelMatches(t *testing.T) {
	// Return three rows: one matching sid-1, one belonging to sid-2, and one
	// unlabeled foreign resource. cleanupSession must filter on the CLI AND
	// verify the exact org.testcontainers.sessionId label before deleting.
	rows := `[` +
		`{"Names":"tc-c1","Name":"tc-r1","Labels":"org.testcontainers=true,org.testcontainers.sessionId=sid-1"},` +
		`{"Names":"other-c","Name":"other-r","Labels":"org.testcontainers=true,org.testcontainers.sessionId=sid-2"},` +
		`{"Names":"foreign-c","Name":"foreign-r","Labels":""}` +
		`]`
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: rows})
	defer s.Close()

	s.cleanupSession("sid-1")

	want := [][]string{
		{"container", "ls", "--all", "--format", "json", "--filter", "label=org.testcontainers.sessionId=sid-1"},
		{"container", "rm", "--force", "--volumes", "tc-c1"},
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

func TestCleanupSessionIgnoresEmptySessionID(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	defer s.Close()

	s.cleanupSession("")
	s.cleanupSession("   ")
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("wslc should not be called for empty session ID, got %q", calls)
	}
}
