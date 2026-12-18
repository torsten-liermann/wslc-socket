package wslc

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

func TestMain(m *testing.M) {
	fakewslc.Main()
	os.Exit(m.Run())
}

func TestBinaryOrDefault(t *testing.T) {
	if got := NewWSLContainer("").BinaryOrDefault(); got != "wslc.exe" {
		t.Errorf("empty binary resolved to %q, want wslc.exe", got)
	}
	if got := NewWSLContainer(`C:\tools\wslc.exe`).BinaryOrDefault(); got != `C:\tools\wslc.exe` {
		t.Errorf("custom binary resolved to %q", got)
	}
}

func TestBuildCmdReturnsStdout(t *testing.T) {
	bin, _ := fakewslc.Install(t, fakewslc.Fake{Stdout: `{"Name":"web"}`})
	out, err := NewWSLContainer(bin).ContainerInspect("web")
	if err != nil {
		t.Fatal(err)
	}
	if out != `{"Name":"web"}` {
		t.Fatalf("stdout = %q", out)
	}
}

func TestBuildCmdErrorCarriesStderr(t *testing.T) {
	bin, _ := fakewslc.Install(t, fakewslc.Fake{Stdout: "partial", Stderr: "no such container", ExitCode: 3})
	out, err := NewWSLContainer(bin).ContainerStart("ghost")
	if err == nil {
		t.Fatal("expected an error for a non-zero exit")
	}
	for _, want := range []string{"wslc container start ghost", "no such container"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	if out != "partial" {
		t.Errorf("stdout on failure = %q, want it passed through", out)
	}
}

func TestBuildCmdMissingBinary(t *testing.T) {
	_, err := NewWSLContainer(`Z:\definitely\not\here\wslc.exe`).ContainerList()
	if err == nil {
		t.Fatal("expected an error for a missing binary")
	}
}

// Each wrapper must turn its arguments into the right wslc command line.
func TestCommandLines(t *testing.T) {
	cases := []struct {
		name string
		call func(w *WSLContainer) (string, error)
		want []string
	}{
		{"ContainerRun", func(w *WSLContainer) (string, error) {
			return w.ContainerRun("alpine", []string{"echo", "hi"}, "--rm")
		}, []string{"container", "run", "--rm", "alpine", "echo", "hi"}},
		{"ContainerCreate", func(w *WSLContainer) (string, error) {
			return w.ContainerCreate("web", "nginx", nil, "--publish", "8080:80")
		}, []string{"container", "create", "--name", "web", "--publish", "8080:80", "nginx"}},
		{"ContainerStop", func(w *WSLContainer) (string, error) {
			return w.ContainerStop("web", "--time", "5")
		}, []string{"container", "stop", "--time", "5", "web"}},
		{"ContainerKill default signal", func(w *WSLContainer) (string, error) {
			return w.ContainerKill("web", "")
		}, []string{"container", "kill", "web"}},
		{"ContainerKill with signal", func(w *WSLContainer) (string, error) {
			return w.ContainerKill("web", "TERM")
		}, []string{"container", "kill", "--signal", "TERM", "web"}},
		{"ContainerRemove force", func(w *WSLContainer) (string, error) {
			return w.ContainerRemove("web", true, "--volumes")
		}, []string{"container", "rm", "--force", "--volumes", "web"}},
		{"ContainerRemove", func(w *WSLContainer) (string, error) {
			return w.ContainerRemove("web", false)
		}, []string{"container", "rm", "web"}},
		{"ContainerList", func(w *WSLContainer) (string, error) {
			return w.ContainerList("--all", "--format", "json")
		}, []string{"container", "ls", "--all", "--format", "json"}},
		{"ContainerTop no ps args", func(w *WSLContainer) (string, error) {
			return w.ContainerTop("web")
		}, []string{"container", "top", "web"}},
		{"ContainerTop with ps args", func(w *WSLContainer) (string, error) {
			return w.ContainerTop("web", "aux")
		}, []string{"container", "top", "web", "--", "aux"}},
		{"ContainerCp", func(w *WSLContainer) (string, error) {
			return w.ContainerCp("web:/etc/hosts", "hosts")
		}, []string{"container", "cp", "web:/etc/hosts", "hosts"}},
		{"DistExport", func(w *WSLContainer) (string, error) {
			return w.DistExport("Ubuntu", "u.tar")
		}, []string{"dist", "export", "--output", "u.tar", "Ubuntu"}},
		{"DistRun", func(w *WSLContainer) (string, error) {
			return w.DistRun("Ubuntu", []string{"uname", "-a"}, "--user", "root")
		}, []string{"dist", "run", "--user", "root", "Ubuntu", "uname", "-a"}},
		{"ContainerExec", func(w *WSLContainer) (string, error) {
			return w.ContainerExec("web", []string{"id", "-u"}, "--user", "root")
		}, []string{"container", "exec", "--user", "root", "web", "id", "-u"}},
		{"ImagePull", func(w *WSLContainer) (string, error) {
			return w.ImagePull("alpine:3.20")
		}, []string{"image", "pull", "alpine:3.20"}},
		{"ImageTag", func(w *WSLContainer) (string, error) {
			return w.ImageTag("alpine", "mine:1")
		}, []string{"image", "tag", "alpine", "mine:1"}},
		{"ImageRemove force", func(w *WSLContainer) (string, error) {
			return w.ImageRemove("alpine", true)
		}, []string{"image", "rm", "--force", "alpine"}},
		{"ImageSave", func(w *WSLContainer) (string, error) {
			return w.ImageSave("alpine", "a.tar")
		}, []string{"image", "save", "--output", "a.tar", "alpine"}},
		{"ImageSaveAll", func(w *WSLContainer) (string, error) {
			return w.ImageSaveAll("a.tar", "alpine", "busybox")
		}, []string{"image", "save", "--output", "a.tar", "alpine", "busybox"}},
		{"ImageLoad", func(w *WSLContainer) (string, error) {
			return w.ImageLoad("a.tar")
		}, []string{"image", "load", "--input", "a.tar"}},
		{"ImageBuild", func(w *WSLContainer) (string, error) {
			return w.ImageBuild(".", "--tag", "app:dev")
		}, []string{"image", "build", "--tag", "app:dev", "."}},
		{"NetworkConnect", func(w *WSLContainer) (string, error) {
			return w.NetworkConnect("backend", "web")
		}, []string{"network", "connect", "backend", "web"}},
		{"VolumeRemove", func(w *WSLContainer) (string, error) {
			return w.VolumeRemove("data", false)
		}, []string{"volume", "rm", "data"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bin, rec := fakewslc.Install(t, fakewslc.Fake{})
			if _, err := tc.call(NewWSLContainer(bin)); err != nil {
				t.Fatal(err)
			}
			if got := rec.Last(); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("args\n got: %q\nwant: %q", got, tc.want)
			}
		})
	}
}

// Appending to a caller's opts slice must never write into its backing array.
func TestOptsSliceNotMutated(t *testing.T) {
	bin, _ := fakewslc.Install(t, fakewslc.Fake{})
	w := NewWSLContainer(bin)
	opts := make([]string, 1, 8)
	opts[0] = "--rm"
	if _, err := w.ContainerRun("alpine", []string{"true"}, opts...); err != nil {
		t.Fatal(err)
	}
	if extra := opts[:cap(opts)][1]; extra != "" {
		t.Fatalf("caller's backing array was written: %q", extra)
	}
}

func TestContainerCpFromTar(t *testing.T) {
	bin, rec := fakewslc.Install(t, fakewslc.Fake{})
	if _, err := NewWSLContainer(bin).ContainerCpFromTar(strings.NewReader("tar-bytes"), "web:/dst"); err != nil {
		t.Fatal(err)
	}
	if got := rec.Last(); !reflect.DeepEqual(got, []string{"container", "cp", "-", "web:/dst"}) {
		t.Errorf("args = %q", got)
	}
	if got := string(rec.LastStdin()); got != "tar-bytes" {
		t.Errorf("stdin = %q", got)
	}
}

func TestRedactArgs(t *testing.T) {
	in := []string{"container", "create", "--env", "TOKEN=abc", "-e", "A=1", "--env=KEY=v=x", "--env", "HOME", "--name", "web", "TOKEN=abc"}
	want := []string{"container", "create", "--env", "TOKEN=***", "-e", "A=***", "--env=KEY=***", "--env", "HOME", "--name", "web", "TOKEN=abc"}
	got := RedactArgs(in)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RedactArgs\n got: %q\nwant: %q", got, want)
	}
	if in[3] != "TOKEN=abc" {
		t.Error("RedactArgs modified its input")
	}
}

func TestErrorDoesNotLeakEnvValues(t *testing.T) {
	bin, _ := fakewslc.Install(t, fakewslc.Fake{ExitCode: 1})
	_, err := NewWSLContainer(bin).ContainerCreate("web", "alpine", nil, "--env", "GITHUB_TOKEN=ghp_secret")
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), "ghp_secret") {
		t.Errorf("error message leaks the env value: %v", err)
	}
}

// --session is a global option: wslc rejects it anywhere but right after the
// binary name.
func TestSessionComesFirst(t *testing.T) {
	bin, rec := fakewslc.Install(t, fakewslc.Fake{})
	w := &WSLContainer{Binary: bin, Session: "wslc-cli-me"}

	if _, err := w.ContainerList("--all"); err != nil {
		t.Fatal(err)
	}
	if got := rec.Last(); !reflect.DeepEqual(got, []string{"--session", "wslc-cli-me", "container", "ls", "--all"}) {
		t.Errorf("buildCmd args = %q", got)
	}

	if err := w.ContainerExecCommand("web", []string{"id"}).Run(); err != nil {
		t.Fatal(err)
	}
	if got := rec.Last(); !reflect.DeepEqual(got, []string{"--session", "wslc-cli-me", "container", "exec", "web", "id"}) {
		t.Errorf("Command args = %q", got)
	}
}

func TestNoSessionNoFlag(t *testing.T) {
	bin, rec := fakewslc.Install(t, fakewslc.Fake{})
	if _, err := NewWSLContainer(bin).ContainerList(); err != nil {
		t.Fatal(err)
	}
	if got := rec.Last(); got[0] != "container" {
		t.Errorf("args = %q, want no --session", got)
	}
}

func TestSessionNotFoundHint(t *testing.T) {
	bin, _ := fakewslc.Install(t, fakewslc.Fake{
		Stderr:   "Session not found: 'wslc-cli-me'\nError code: WSLC_E_SESSION_NOT_FOUND",
		ExitCode: 1,
	})
	_, err := (&WSLContainer{Binary: bin, Session: "wslc-cli-me"}).ContainerList()
	if err == nil || !strings.Contains(err.Error(), "non-elevated terminal") {
		t.Errorf("error = %v, want a hint about creating the session", err)
	}
}

func TestVersion(t *testing.T) {
	bin, rec := fakewslc.Install(t, fakewslc.Fake{Stdout: "wslc 3.0.5.0\r\n"})
	v, err := (&WSLContainer{Binary: bin, Session: "wslc-cli-me"}).Version()
	if err != nil || v != "3.0.5.0" {
		t.Fatalf("Version() = %q, %v", v, err)
	}
	// --version is a top-level flag; no session or group in front of it.
	if got := rec.Last(); !reflect.DeepEqual(got, []string{"--version"}) {
		t.Errorf("args = %q", got)
	}

	bin, _ = fakewslc.Install(t, fakewslc.Fake{})
	if _, err := NewWSLContainer(bin).Version(); err == nil {
		t.Error("empty output should be an error")
	}
}
