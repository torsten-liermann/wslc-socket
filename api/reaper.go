package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/jraylan/wslc-socket/common"
)

const (
	testcontainersSessionHeader = "x-tc-sid"
	testcontainersSessionLabel  = "org.testcontainers.sessionId"
)

type clientPIDContextKey struct{}

func withClientPID(ctx context.Context, pid uint32) context.Context {
	return context.WithValue(ctx, clientPIDContextKey{}, pid)
}

func clientPIDFromContext(ctx context.Context) (uint32, bool) {
	pid, ok := ctx.Value(clientPIDContextKey{}).(uint32)
	return pid, ok && pid != 0
}

var errProcessGone = errors.New("client process already exited")

type sessionState struct {
	pids     map[uint32]struct{}
	inFlight int
	exited   bool
}

// sessionReaper tracks Testcontainers sessions (x-tc-sid) by named-pipe client
// PID and removes only resources carrying that exact sessionId label once all
// watched client PIDs have exited and any in-flight create calls have returned.
type sessionReaper struct {
	mu           sync.Mutex
	closed       bool
	sessions     map[string]*sessionState
	waiter       *processWaiter
	watchProcess func(pid uint32, onDone func(exited bool)) error
	cleanup      func(sessionID string)
	stopOnce     sync.Once
	wg           sync.WaitGroup
}

func newSessionReaper(cleanup func(sessionID string)) *sessionReaper {
	w := newProcessWaiter()
	return &sessionReaper{
		sessions:     make(map[string]*sessionState),
		waiter:       w,
		watchProcess: w.Watch,
		cleanup:      cleanup,
	}
}

func (r *sessionReaper) Close() {
	r.stopOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		r.waiter.SignalStop()
		r.wg.Wait()
		r.waiter.Destroy()
	})
}

func isResourceCreate(method, path string) bool {
	return method == http.MethodPost && (strings.HasSuffix(path, "/containers/create") ||
		strings.HasSuffix(path, "/volumes/create") ||
		strings.HasSuffix(path, "/networks/create"))
}

// Observe tracks sessionID/pid and, when isCreate is true, returns a release
// callback that defers cleanup until the create handler completes.
func (r *sessionReaper) Observe(sessionID string, pid uint32, isCreate bool) func() {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" || pid == 0 {
		return func() {}
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return func() {}
	}
	st := r.sessions[sessionID]
	if st == nil {
		st = &sessionState{pids: map[uint32]struct{}{}}
		r.sessions[sessionID] = st
	}
	if isCreate {
		st.inFlight++
	}
	_, exists := st.pids[pid]
	if !exists {
		st.pids[pid] = struct{}{}
		r.wg.Add(1)
	}
	r.mu.Unlock()

	release := func() {}
	if isCreate {
		release = func() { r.finishSession(sessionID, 0, true) }
	}
	if exists {
		return release
	}

	err := r.watchProcess(pid, func(exited bool) {
		defer r.wg.Done()
		if exited {
			r.finishSession(sessionID, pid, false)
		}
	})
	if errors.Is(err, errProcessGone) {
		go func() {
			defer r.wg.Done()
			r.finishSession(sessionID, pid, false)
		}()
	} else if err != nil {
		slog.Debug("unable to watch testcontainers client process", "session_id", sessionID, "pid", pid, "err", err)
		r.mu.Lock()
		if cur := r.sessions[sessionID]; cur != nil {
			delete(cur.pids, pid)
			if len(cur.pids) == 0 && cur.inFlight == 0 && !cur.exited {
				delete(r.sessions, sessionID)
			}
		}
		r.mu.Unlock()
		r.wg.Done()
	}
	return release
}

func (r *sessionReaper) finishSession(sessionID string, exitedPID uint32, endCreate bool) {
	r.mu.Lock()
	st := r.sessions[sessionID]
	if st == nil {
		r.mu.Unlock()
		return
	}
	if endCreate && st.inFlight > 0 {
		st.inFlight--
	}
	if exitedPID != 0 {
		delete(st.pids, exitedPID)
		if len(st.pids) == 0 {
			st.exited = true
		}
	}
	idle := st.inFlight == 0 && len(st.pids) == 0
	shouldClean := idle && st.exited && !r.closed
	if idle {
		delete(r.sessions, sessionID)
	}
	r.mu.Unlock()

	if shouldClean {
		slog.Info("cleaning up testcontainers session", "session_id", sessionID)
		r.cleanup(sessionID)
	}
}

// cleanupSession removes only containers, networks, and volumes carrying the
// exact org.testcontainers.sessionId=<sessionID> label. Containers are removed
// without --volumes so unlabeled attached/anonymous volumes are never removed.
func (s *Server) cleanupSession(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	filter := "label=" + testcontainersSessionLabel + "=" + sessionID
	clean := func(kind string, out string, err error, target func(map[string]any) string, rm func(string) error) {
		if err != nil {
			slog.Warn("session cleanup: list failed", "kind", kind, "session_id", sessionID, "err", err)
			return
		}
		rows, _ := parseJSONLines(out)
		for _, row := range rows {
			if normalizeStringMap(row["Labels"])[testcontainersSessionLabel] != sessionID {
				continue
			}
			if t := target(row); t != "" {
				if err := rm(t); err != nil {
					slog.Debug("session cleanup: remove failed", "kind", kind, "session_id", sessionID, "target", t, "err", err)
				}
			}
		}
	}

	out, err := s.WSL.ContainerList("--all", "--format", "json", "--filter", filter)
	clean("container", out, err, containerRowName, func(t string) error {
		_, err := s.WSL.ContainerRemove(t, true)
		s.Store.Forget(common.Sha256Hex(t))
		return err
	})
	out, err = s.WSL.NetworkList("--format", "json", "--filter", filter)
	clean("network", out, err, func(r map[string]any) string {
		if n := str(r["Name"]); n != "" {
			return n
		}
		return str(r["ID"])
	}, func(t string) error { _, err := s.WSL.NetworkRemove(t); return err })
	out, err = s.WSL.VolumeList("--format", "json", "--filter", filter)
	clean("volume", out, err, func(r map[string]any) string { return str(r["Name"]) },
		func(t string) error { _, err := s.WSL.VolumeRemove(t, false); return err })
}
