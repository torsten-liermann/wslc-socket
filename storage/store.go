package storage

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jraylan/wslc-socket/common"
)

// ExecConfig is what a client asked for in POST /containers/{id}/exec.
// wslc runs commands immediately, so the shim keeps this until the exec is
// started.
type ExecConfig struct {
	Container    string
	Cmd          []string
	User         string
	WorkingDir   string
	Env          []string
	Tty          bool
	AttachStdin  bool
	AttachStdout bool
	AttachStderr bool
	Privileged   bool
}

// ExecState is the runtime side of an exec instance.
type ExecState struct {
	Running  bool
	ExitCode int
}

type execEntry struct {
	cfg   ExecConfig
	state ExecState
}

type Store struct {
	mu    sync.Mutex
	ids   map[string]string     // hex_id -> wslc container name
	execs map[string]*execEntry // exec_id -> config and state
	seq   atomic.Uint64         // keeps exec ids unique within one clock tick
}

func NewStore() *Store {
	return &Store{ids: map[string]string{}, execs: map[string]*execEntry{}}
}
func (s *Store) Register(name string) string {
	id := common.Sha256Hex(name)
	s.mu.Lock()
	s.ids[id] = name
	s.mu.Unlock()
	return id
}

func (s *Store) Name(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if name, ok := s.ids[id]; ok {
		return name, true
	}
	if len(id) >= 4 {
		var match string
		for k, name := range s.ids {
			if strings.HasPrefix(k, id) {
				if match != "" {
					return "", false
				}
				match = name
			}
		}
		if match != "" {
			return match, true
		}
	}
	return "", false
}

func (s *Store) Forget(id string) {
	s.mu.Lock()
	delete(s.ids, id)
	s.mu.Unlock()
}

// Alias maps an existing container ID (for instance, a pre-rename ID kept by
// Docker Compose) to a container name.
func (s *Store) Alias(id, name string) {
	if id == "" || name == "" {
		return
	}
	s.mu.Lock()
	s.ids[id] = name
	s.mu.Unlock()
}

// ForgetName removes every ID (canonical or aliased) that resolves to name.
func (s *Store) ForgetName(name string) {
	s.mu.Lock()
	for id, n := range s.ids {
		if n == name {
			delete(s.ids, id)
		}
	}
	s.mu.Unlock()
}

// RegisterExec stores a new exec instance and returns its id.
func (s *Store) RegisterExec(cfg ExecConfig) string {
	raw := cfg.Container + ":" + time.Now().Format(time.RFC3339Nano) + ":" + strconv.FormatUint(s.seq.Add(1), 10)
	id := common.Sha256Hex(raw)
	s.mu.Lock()
	s.execs[id] = &execEntry{cfg: cfg}
	s.mu.Unlock()
	return id
}

// Exec returns a copy of the exec instance's config and state.
func (s *Store) Exec(id string) (ExecConfig, ExecState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.execs[id]
	if !ok {
		return ExecConfig{}, ExecState{}, false
	}
	return e.cfg, e.state, true
}

// ExecContainer returns the container an exec instance belongs to.
func (s *Store) ExecContainer(id string) (string, bool) {
	cfg, _, ok := s.Exec(id)
	return cfg.Container, ok
}

// SetExecRunning marks an exec as started.
func (s *Store) SetExecRunning(id string) {
	s.mu.Lock()
	if e, ok := s.execs[id]; ok {
		e.state.Running = true
	}
	s.mu.Unlock()
}

// SetExecExited records how an exec ended.
func (s *Store) SetExecExited(id string, code int) {
	s.mu.Lock()
	if e, ok := s.execs[id]; ok {
		e.state.Running = false
		e.state.ExitCode = code
	}
	s.mu.Unlock()
}
