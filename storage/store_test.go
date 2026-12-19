package storage

import (
	"fmt"
	"sync"
	"testing"

	"github.com/jraylan/wslc-socket/common"
)

func TestRegisterAndName(t *testing.T) {
	s := NewStore()
	id := s.Register("web")

	if id != common.Sha256Hex("web") {
		t.Fatalf("Register returned %s, want sha256 of the name", id)
	}
	name, ok := s.Name(id)
	if !ok || name != "web" {
		t.Fatalf("Name(%s) = %q, %v; want \"web\", true", id, name, ok)
	}
	if short, ok := s.Name(id[:12]); !ok || short != "web" {
		t.Fatalf("Name(%s) = %q, %v; want \"web\", true", id[:12], short, ok)
	}
}

func TestRegisterIsIdempotent(t *testing.T) {
	s := NewStore()
	if a, b := s.Register("db"), s.Register("db"); a != b {
		t.Fatalf("registering the same name twice gave %s and %s", a, b)
	}
}

func TestNameUnknown(t *testing.T) {
	if _, ok := NewStore().Name("nope"); ok {
		t.Fatal("Name reported an unknown id as present")
	}
}

func TestForget(t *testing.T) {
	s := NewStore()
	id := s.Register("web")
	s.Forget(id)
	if _, ok := s.Name(id); ok {
		t.Fatal("id still resolves after Forget")
	}
	s.Forget("never-registered") // must not panic
}

func TestAliasAndForgetName(t *testing.T) {
	s := NewStore()
	oldID := s.Register("tmp_web")
	newID := s.Register("web")
	s.Alias(oldID, "web")
	if got, ok := s.Name(oldID); !ok || got != "web" {
		t.Fatalf("Name(oldID) = %q, %v; want web, true", got, ok)
	}
	if got, ok := s.Name(newID); !ok || got != "web" {
		t.Fatalf("Name(newID) = %q, %v; want web, true", got, ok)
	}
	s.ForgetName("web")
	if _, ok := s.Name(oldID); ok {
		t.Fatal("oldID still resolves after ForgetName")
	}
	if _, ok := s.Name(newID); ok {
		t.Fatal("newID still resolves after ForgetName")
	}
}

func TestExecLifecycle(t *testing.T) {
	s := NewStore()
	cfg := ExecConfig{Container: "web", Cmd: []string{"id", "-u"}, AttachStdout: true}
	id := s.RegisterExec(cfg)
	if len(id) != 64 {
		t.Fatalf("exec id %q is not a 64-char hex string", id)
	}
	got, state, ok := s.Exec(id)
	if !ok || got.Container != "web" || got.Cmd[1] != "-u" || state.Running {
		t.Fatalf("Exec = %+v, %+v, %v", got, state, ok)
	}
	if c, ok := s.ExecContainer(id); !ok || c != "web" {
		t.Fatalf("ExecContainer = %q, %v", c, ok)
	}

	s.SetExecRunning(id)
	if _, st, _ := s.Exec(id); !st.Running {
		t.Fatal("not running after SetExecRunning")
	}
	s.SetExecExited(id, 3)
	if _, st, _ := s.Exec(id); st.Running || st.ExitCode != 3 {
		t.Fatalf("state after exit = %+v", st)
	}

	if _, _, ok := s.Exec("missing"); ok {
		t.Fatal("Exec reported an unknown id as present")
	}
	s.SetExecRunning("missing") // must not panic
	s.SetExecExited("missing", 1)
}

func TestExecIDsDoNotCollide(t *testing.T) {
	s := NewStore()
	seen := map[string]bool{}
	for i := range 100 {
		id := s.RegisterExec(ExecConfig{Container: "web"})
		if seen[id] {
			t.Fatalf("RegisterExec produced a duplicate id on call %d", i)
		}
		seen[id] = true
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("c%d", i)
			id := s.Register(name)
			if got, ok := s.Name(id); !ok || got != name {
				t.Errorf("Name(%s) = %q, %v", id, got, ok)
			}
			eid := s.RegisterExec(ExecConfig{Container: name})
			s.SetExecRunning(eid)
			s.SetExecExited(eid, 0)
			s.Forget(id)
		}(i)
	}
	wg.Wait()
}
