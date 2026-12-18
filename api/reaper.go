package api

import (
	"context"
	"errors"
	"log/slog"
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

// sessionReaper tracks Testcontainers session IDs (sent via x-tc-sid) and the
// Windows client PIDs connected to the named pipe. When the last observed
// client process for a session exits (including abrupt termination), it cleans
// up containers, networks, and volumes carrying that exact sessionId label.
type sessionReaper struct {
	mu           sync.Mutex
	sessions     map[string]map[uint32]struct{}
	watchProcess func(pid uint32, stop <-chan struct{}) (<-chan struct{}, error)
	cleanup      func(sessionID string)
	done         chan struct{}
	stopOnce     sync.Once
}

func newSessionReaper(cleanup func(sessionID string)) *sessionReaper {
	return &sessionReaper{
		sessions:     make(map[string]map[uint32]struct{}),
		watchProcess: watchProcessExit,
		cleanup:      cleanup,
		done:         make(chan struct{}),
	}
}

func (r *sessionReaper) Close() {
	r.stopOnce.Do(func() {
		close(r.done)
	})
}

// Observe associates a Testcontainers session ID with the connected client PID
// and begins watching the process if not already tracked for this session.
func (r *sessionReaper) Observe(sessionID string, pid uint32) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" || pid == 0 {
		return
	}
	select {
	case <-r.done:
		return
	default:
	}

	r.mu.Lock()
	pids := r.sessions[sessionID]
	if pids != nil {
		if _, exists := pids[pid]; exists {
			r.mu.Unlock()
			return
		}
	} else {
		pids = make(map[uint32]struct{})
		r.sessions[sessionID] = pids
	}
	pids[pid] = struct{}{}
	r.mu.Unlock()

	exited, err := r.watchProcess(pid, r.done)
	if errors.Is(err, errProcessGone) {
		go r.onProcessExit(sessionID, pid)
		return
	}
	if err != nil {
		slog.Debug("unable to watch testcontainers client process", "session_id", sessionID, "pid", pid, "err", err)
		r.mu.Lock()
		if cur := r.sessions[sessionID]; cur != nil {
			delete(cur, pid)
			if len(cur) == 0 {
				delete(r.sessions, sessionID)
			}
		}
		r.mu.Unlock()
		return
	}

	slog.Debug("watching testcontainers session", "session_id", sessionID, "pid", pid)
	go func() {
		select {
		case <-exited:
			r.onProcessExit(sessionID, pid)
		case <-r.done:
		}
	}()
}

func (r *sessionReaper) onProcessExit(sessionID string, pid uint32) {
	r.mu.Lock()
	pids := r.sessions[sessionID]
	if pids == nil {
		r.mu.Unlock()
		return
	}
	delete(pids, pid)
	if len(pids) > 0 {
		r.mu.Unlock()
		return
	}
	delete(r.sessions, sessionID)
	r.mu.Unlock()

	slog.Info("testcontainers client exited, cleaning up session", "session_id", sessionID, "pid", pid)
	r.cleanup(sessionID)
}

func hasSessionLabel(row map[string]any, sessionID string) bool {
	if sessionID == "" {
		return false
	}
	return normalizeStringMap(row["Labels"])[testcontainersSessionLabel] == sessionID
}

func containerListTarget(row map[string]any) string {
	if list, ok := row["Names"].([]any); ok && len(list) > 0 {
		if n := strings.TrimPrefix(str(list[0]), "/"); n != "" {
			return n
		}
	}
	if n := strings.TrimPrefix(str(row["Names"]), "/"); n != "" {
		return n
	}
	if n := strings.TrimPrefix(str(row["Name"]), "/"); n != "" {
		return n
	}
	if id := str(row["ID"]); id != "" {
		return id
	}
	return str(row["Id"])
}

// cleanupSession removes only containers, networks, and volumes carrying the
// exact org.testcontainers.sessionId=<sessionID> label. Containers are force-
// removed first (with anonymous volumes) so attached networks and volumes can
// be removed afterward. Nothing is removed without an exact label match.
func (s *Server) cleanupSession(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	labelFilter := "label=" + testcontainersSessionLabel + "=" + sessionID

	if out, err := s.WSL.ContainerList("--all", "--format", "json", "--filter", labelFilter); err != nil {
		slog.Warn("session cleanup: list containers failed", "session_id", sessionID, "err", err)
	} else if rows, err := parseJSONLines(out); err == nil {
		for _, row := range rows {
			if !hasSessionLabel(row, sessionID) {
				continue
			}
			target := containerListTarget(row)
			if target == "" {
				continue
			}
			if _, err := s.WSL.ContainerRemove(target, true, "--volumes"); err != nil {
				slog.Debug("session cleanup: remove container failed", "session_id", sessionID, "container", target, "err", err)
			}
			s.Store.Forget(common.Sha256Hex(target))
		}
	}

	if out, err := s.WSL.NetworkList("--format", "json", "--filter", labelFilter); err != nil {
		slog.Warn("session cleanup: list networks failed", "session_id", sessionID, "err", err)
	} else if rows, err := parseJSONLines(out); err == nil {
		for _, row := range rows {
			if !hasSessionLabel(row, sessionID) {
				continue
			}
			target := str(row["Name"])
			if target == "" {
				target = str(row["ID"])
			}
			if target == "" {
				continue
			}
			if _, err := s.WSL.NetworkRemove(target); err != nil {
				slog.Debug("session cleanup: remove network failed", "session_id", sessionID, "network", target, "err", err)
			}
		}
	}

	if out, err := s.WSL.VolumeList("--format", "json", "--filter", labelFilter); err != nil {
		slog.Warn("session cleanup: list volumes failed", "session_id", sessionID, "err", err)
	} else if rows, err := parseJSONLines(out); err == nil {
		for _, row := range rows {
			if !hasSessionLabel(row, sessionID) {
				continue
			}
			name := str(row["Name"])
			if name == "" {
				continue
			}
			if _, err := s.WSL.VolumeRemove(name, false); err != nil {
				slog.Debug("session cleanup: remove volume failed", "session_id", sessionID, "volume", name, "err", err)
			}
		}
	}
}
