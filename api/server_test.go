package api

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

func TestMain(m *testing.M) {
	fakewslc.Main()
	gin.SetMode(gin.TestMode)
	os.Exit(m.Run())
}

func newTestServer(t *testing.T, f fakewslc.Fake) (*Server, *fakewslc.Recorder) {
	t.Helper()
	bin, rec := fakewslc.Install(t, f)
	s := CreateServer(bin)
	t.Cleanup(s.Close)
	return s, rec
}

func do(s *Server, method, path, body string) *httptest.ResponseRecorder {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, r)
	w := httptest.NewRecorder()
	s.engine.ServeHTTP(w, req)
	return w
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", w.Body.String(), err)
	}
	return v
}

func TestPing(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})

	paths := []string{"/_ping"}
	for minor := MIN_API_MINOR_VERSION; minor <= CURRENT_API_MINOR_VERSION; minor++ {
		paths = append(paths, "/v1."+itoa(minor)+"/_ping")
	}
	for _, path := range paths {
		w := do(s, http.MethodGet, path, "")
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", path, w.Code)
		}
		if w.Body.String() != "OK" {
			t.Errorf("GET %s body = %q, want %q", path, w.Body.String(), "OK")
		}
		for k, v := range apiHeader {
			if got := w.Header().Get(k); got != v {
				t.Errorf("%s header %s = %q, want %q", path, k, got, v)
			}
		}

		hw := do(s, http.MethodHead, path, "")
		if hw.Code != http.StatusOK {
			t.Errorf("HEAD %s = %d", path, hw.Code)
		}
		if hw.Body.Len() != 0 {
			t.Errorf("HEAD %s body = %q, want empty", path, hw.Body.String())
		}
	}

	for _, path := range []string{
		"/v1." + itoa(MIN_API_MINOR_VERSION-1) + "/_ping",
		"/v1." + itoa(CURRENT_API_MINOR_VERSION+1) + "/_ping",
	} {
		if w := do(s, http.MethodGet, path, ""); w.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, w.Code)
		}
	}

	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("ping should not call wslc, got %q", calls)
	}
}

func TestVersionedRoutes(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: "[]"})
	for minor := MIN_API_MINOR_VERSION; minor <= CURRENT_API_MINOR_VERSION; minor++ {
		path := "/v1." + itoa(minor) + "/version"
		if w := do(s, http.MethodGet, path, ""); w.Code != http.StatusOK {
			t.Errorf("GET %s = %d", path, w.Code)
		}
	}
	for _, path := range []string{
		"/v1." + itoa(MIN_API_MINOR_VERSION-1) + "/version",
		"/v1." + itoa(CURRENT_API_MINOR_VERSION+1) + "/version",
		"/v2.0/version",
	} {
		if w := do(s, http.MethodGet, path, ""); w.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, w.Code)
		}
	}
}

func itoa(i int) string {
	b, _ := json.Marshal(i)
	return string(b)
}

func TestVersion(t *testing.T) {
	prev := Build
	Build = BuildInfo{Version: "v1.1.0", Commit: "068313c", Time: "2026-12-04T03:00:00Z"}
	t.Cleanup(func() { Build = prev })

	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "wslc 3.0.5.0\n"})
	body := decode[map[string]any](t, do(s, http.MethodGet, "/v1.57/version", ""))
	for k, want := range map[string]any{
		"Version":       "3.0.5.0",
		"ApiVersion":    API_VERSION,
		"MinAPIVersion": "1.44",
		"GitCommit":     nil,
		"BuildTime":     "2026-12-04T03:00:00Z",
		"Os":            "linux",
	} {
		if body[k] != want {
			t.Errorf("%s = %v, want %v", k, body[k], want)
		}
	}
	if !strings.HasPrefix(body["GoVersion"].(string), "go") {
		t.Errorf("GoVersion = %v", body["GoVersion"])
	}
	comps := body["Components"].([]any)
	if len(comps) != 2 {
		t.Fatalf("Components = %v", comps)
	}
	if shim := comps[1].(map[string]any); shim["Name"] != "wslc-socket" || shim["Version"] != "v1.1.0" ||
		shim["Details"].(map[string]any)["GitCommit"] != "068313c" {
		t.Errorf("shim component = %v", shim)
	}
	if _, ok := comps[0].(map[string]any)["Details"].(map[string]any)["GitCommit"]; ok {
		t.Error("the Engine (wslc) must not claim the shim's commit")
	}

	// The wslc version is read once, and /version runs nothing else.
	do(s, http.MethodGet, "/v1.57/version", "")
	do(s, http.MethodGet, "/v1.57/info", "")
	n := 0
	for _, call := range rec.Calls() {
		if slices.Equal(call, []string{"--version"}) {
			n++
		}
	}
	if n != 1 {
		t.Errorf("wslc --version ran %d times, want 1 (calls: %q)", n, rec.Calls())
	}
	if info := decode[map[string]any](t, do(s, http.MethodGet, "/v1.57/info", "")); info["ServerVersion"] != "3.0.5.0" || info["ApiVersion"] != API_VERSION {
		t.Errorf("info ServerVersion=%v ApiVersion=%v", info["ServerVersion"], info["ApiVersion"])
	}
}

func TestVersionFallsBackToShimVersion(t *testing.T) {
	prev := Build
	Build = BuildInfo{Version: "v1.1.0"}
	t.Cleanup(func() { Build = prev })

	s, _ := newTestServer(t, fakewslc.Fake{ExitCode: 1})
	body := decode[map[string]any](t, do(s, http.MethodGet, "/v1.57/version", ""))
	if body["Version"] != "wslc-socket/v1.1.0" {
		t.Errorf("Version = %v, want the shim version when wslc can't tell", body["Version"])
	}
}

func TestInfoCountsContainersAndImages(t *testing.T) {
	// The fake answers both "container ls" and "image ls" with two lines.
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "{\"Name\":\"a\"}\n{\"Name\":\"b\"}\n"})
	body := decode[map[string]any](t, do(s, http.MethodGet, "/v1.57/info", ""))
	if body["Containers"] != float64(2) || body["Images"] != float64(2) {
		t.Errorf("Containers=%v Images=%v, want 2 and 2", body["Containers"], body["Images"])
	}
	// Besides the version (read once for ServerVersion), info lists
	// containers and images.
	calls := slices.DeleteFunc(rec.Calls(), func(c []string) bool { return slices.Equal(c, []string{"--version"}) })
	if len(calls) != 2 || calls[0][0] != "container" || calls[1][0] != "image" {
		t.Errorf("wslc calls = %q", calls)
	}
}

func TestContainersList(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{
		Stdout: `[{"Name":"web","Image":"nginx","State":"running"},{"Name":"db","Image":"postgres"}]`,
	})

	w := do(s, http.MethodGet, "/v1.57/containers/json?all=1", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	list := decode[[]map[string]any](t, w)
	if len(list) != 2 || list[0]["Id"] != common.Sha256Hex("web") || list[1]["Image"] != "postgres" {
		t.Fatalf("list = %v", list)
	}
	if got := rec.Last(); !slices.Equal(got, []string{"container", "ls", "--format", "json", "--all"}) {
		t.Errorf("wslc args = %q", got)
	}
	// Listing registers the names, so the IDs resolve afterwards.
	if name, ok := s.Store.Name(common.Sha256Hex("db")); !ok || name != "db" {
		t.Errorf("db not registered in store")
	}
}

func TestContainersListWithoutAll(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	w := do(s, http.MethodGet, "/v1.57/containers/json", "")
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != "[]" {
		t.Fatalf("got %d %q, want 200 []", w.Code, w.Body)
	}
	if slices.Contains(rec.Last(), "--all") {
		t.Errorf("--all passed without ?all=1: %q", rec.Last())
	}
}

func TestContainersListWslcFailure(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stderr: "service down", ExitCode: 1})
	w := do(s, http.MethodGet, "/v1.57/containers/json", "")
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", w.Code)
	}
	if msg := decode[map[string]string](t, w)["message"]; !strings.Contains(msg, "service down") {
		t.Errorf("message = %q", msg)
	}
}

func TestContainerStartResolvesID(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	id := s.Store.Register("web")

	if w := do(s, http.MethodPost, "/v1.57/containers/"+id+"/start", ""); w.Code != http.StatusNoContent {
		t.Fatalf("status = %d", w.Code)
	}
	if got := rec.Last(); !slices.Equal(got, []string{"container", "start", "web"}) {
		t.Errorf("wslc args = %q", got)
	}
}

func TestContainerStopPassesTimeout(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	do(s, http.MethodPost, "/v1.57/containers/web/stop?t=7", "")
	if got := rec.Last(); !slices.Equal(got, []string{"container", "stop", "--time", "7", "web"}) {
		t.Errorf("wslc args = %q", got)
	}
}

func TestContainersCreate(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "created\nweb\n"})
	body := `{"Image":"nginx","Cmd":["nginx","-g","daemon off;"],"HostConfig":{"AutoRemove":true}}`

	w := do(s, http.MethodPost, "/v1.57/containers/create?name=web", body)
	if w.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	resp := decode[map[string]any](t, w)
	if resp["Id"] != common.Sha256Hex("web") {
		t.Errorf("Id = %v", resp["Id"])
	}
	want := []string{"container", "create", "--name", "web", "nginx", "nginx", "-g", "daemon off;"}
	if got := rec.Last(); !slices.Equal(got, want) {
		t.Errorf("wslc args\n got: %q\nwant: %q", got, want)
	}
}

func TestContainersCreateRegistersRequestedName(t *testing.T) {
	realID := strings.Repeat("d", 64)
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: realID + "\n"})
	w := do(s, http.MethodPost, "/v1.57/containers/create?name=asked", `{"Image":"alpine"}`)
	if got := decode[map[string]any](t, w)["Id"]; got != common.Sha256Hex("asked") {
		t.Errorf("Id = %v, want hash of the container name passed to --name", got)
	}
}

func TestContainersCreateAnonymousUniqueAndErrors(t *testing.T) {
	t.Run("parallel anonymous names are unique", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{})
		const n = 16
		var wg sync.WaitGroup
		wg.Add(n)
		for range n {
			go func() {
				defer wg.Done()
				if w := do(s, http.MethodPost, "/v1.57/containers/create", `{"Image":"alpine"}`); w.Code != http.StatusCreated {
					t.Errorf("status = %d: %s", w.Code, w.Body)
				}
			}()
		}
		wg.Wait()
		seen := map[string]bool{}
		for _, call := range rec.Calls() {
			idx := slices.Index(call, "--name")
			if idx < 0 || idx+1 >= len(call) {
				t.Fatalf("missing --name in %q", call)
			}
			name := call[idx+1]
			if !strings.HasPrefix(name, "wslc-") || seen[name] {
				t.Errorf("duplicate or malformed anonymous name %q", name)
			}
			seen[name] = true
		}
		if len(seen) != n {
			t.Errorf("unique names = %d, want %d", len(seen), n)
		}
	})

	t.Run("maps conflict and missing image status codes", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{Stderr: "Fehlercode: ERROR_ALREADY_EXISTS", ExitCode: 1})
		if w := do(s, http.MethodPost, "/v1.57/containers/create?name=dup", `{"Image":"alpine"}`); w.Code != http.StatusConflict {
			t.Errorf("conflict status = %d, want 409", w.Code)
		}
		s2, _ := newTestServer(t, fakewslc.Fake{Stderr: "Fehlercode: WSLC_E_IMAGE_NOT_FOUND", ExitCode: 1})
		if w := do(s2, http.MethodPost, "/v1.57/containers/create?name=x", `{"Image":"missing"}`); w.Code != http.StatusNotFound {
			t.Errorf("missing image status = %d, want 404", w.Code)
		}
	})
}

func TestContainerInspectNormalizesDefaults(t *testing.T) {
	realID := strings.Repeat("a", 64)
	raw := `[{"Id":"` + realID + `","Name":"/app","State":{"Status":"running","Running":true,"ExitCode":0},"HostConfig":{"Memory":1073741824},"Mounts":[{"Type":"tmpfs","Destination":"/tmp","ReadWrite":true},{"Type":"volume","Destination":"/run/cfg","ReadWrite":false}]}]`
	s, _ := newTestServer(t, fakewslc.Fake{
		Routes: map[string]fakewslc.Fake{
			"container create":  {Stdout: realID + "\n"},
			"container start":   {},
			"events":            {Delay: 10 * time.Second},
			"container ls":      {Stdout: `{"ID":"` + realID[:12] + `","Names":"app","State":"running"}` + "\n"},
			"container inspect": {Stdout: raw},
		},
	})
	cw := do(s, http.MethodPost, "/v1.57/containers/create?name=app",
		`{"Image":"alpine","HostConfig":{"AutoRemove":true,"PublishAllPorts":true,"Tmpfs":{"/tmp":"rw,mode=1777"}}}`)
	if cw.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", cw.Code, cw.Body)
	}
	createID := decode[map[string]any](t, cw)["Id"].(string)
	// Successful start must retain AutoRemove/PublishAllPorts/Tmpfs for inspect while running.
	if sw := do(s, http.MethodPost, "/v1.57/containers/app/start", ""); sw.Code != http.StatusNoContent {
		t.Fatalf("start = %d: %s", sw.Code, sw.Body)
	}
	psList := decode[[]map[string]any](t, do(s, http.MethodGet, "/v1.57/containers/json?all=1", ""))
	psID := psList[0]["Id"].(string)
	if createID != psID {
		t.Fatalf("createID %s != psID %s, want identical synthetic ID", createID, psID)
	}

	for label, ref := range map[string]string{"name": "app", "createID": createID, "psID": psID[:12]} {
		t.Run("by_"+label, func(t *testing.T) {
			w := do(s, http.MethodGet, "/v1.57/containers/"+ref+"/json", "")
			if w.Code != http.StatusOK {
				t.Fatalf("status %d: %s", w.Code, w.Body)
			}
			got := decode[map[string]any](t, w)
			if got["Id"] != createID {
				t.Errorf("inspect Id = %#v, want %s", got["Id"], createID)
			}
			if got["RestartCount"] != float64(0) {
				t.Errorf("RestartCount = %#v, want 0", got["RestartCount"])
			}
			state := got["State"].(map[string]any)
			for k, want := range map[string]any{
				"Running": true, "Paused": false, "Restarting": false,
				"OOMKilled": false, "Dead": false, "Pid": float64(0), "ExitCode": float64(0), "Error": "",
			} {
				if state[k] != want {
					t.Errorf("State.%s = %#v, want %#v", k, state[k], want)
				}
			}
			hc := got["HostConfig"].(map[string]any)
			for k, want := range map[string]any{
				"ReadonlyRootfs": false, "Memory": float64(1073741824), "MemorySwap": float64(0),
				"PidMode": "", "Privileged": false, "AutoRemove": true, "PublishAllPorts": true,
			} {
				if hc[k] != want {
					t.Errorf("HostConfig.%s = %#v, want %#v", k, hc[k], want)
				}
			}
			if tmpfs, _ := hc["Tmpfs"].(map[string]any); tmpfs["/tmp"] != "rw,mode=1777" {
				t.Errorf("HostConfig.Tmpfs = %#v", hc["Tmpfs"])
			}
			mounts := got["Mounts"].([]any)
			if len(mounts) != 1 {
				t.Fatalf("Mounts = %#v, want --tmpfs filtered out and volume kept", mounts)
			}
			if mount := mounts[0].(map[string]any); mount["Destination"] != "/run/cfg" || mount["RW"] != false {
				t.Errorf("Mounts[0] = %#v, want /run/cfg RW=false", mount)
			}
		})
	}
}

func TestContainerMetaLifecycleAndNameReuse(t *testing.T) {
	t.Run("create with --rm, prune, recreate without --rm, failed start does not delete", func(t *testing.T) {
		id1 := strings.Repeat("1", 64)
		id2 := strings.Repeat("2", 64)
		s, _ := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container create": {Stdout: id1 + "\n"},
				"container prune":  {Stdout: "Deleted Containers:\n" + id1 + "\n\nTotal reclaimed space: 0B\n"},
				"container start":  {Stderr: "no such file", ExitCode: 1},
			},
		})
		if w := do(s, http.MethodPost, "/v1.57/containers/create?name=job", `{"Image":"alpine","HostConfig":{"AutoRemove":true}}`); w.Code != http.StatusCreated {
			t.Fatalf("create1 = %d", w.Code)
		}
		if w := do(s, http.MethodPost, "/v1.57/containers/prune", ""); w.Code != http.StatusOK {
			t.Fatalf("prune = %d", w.Code)
		}

		// Reuse the same name without --rm: create must overwrite stale metadata.
		s2, rec2 := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container create": {Stdout: id2 + "\n"},
				"container start":  {Stderr: "no such file", ExitCode: 1},
			},
		})
		s.WSL = s2.WSL
		if w := do(s, http.MethodPost, "/v1.57/containers/create?name=job", `{"Image":"alpine"}`); w.Code != http.StatusCreated {
			t.Fatalf("create2 = %d", w.Code)
		}
		if w := do(s, http.MethodPost, "/v1.57/containers/job/start", ""); w.Code != http.StatusInternalServerError {
			t.Fatalf("start = %d, want 500", w.Code)
		}
		for _, call := range rec2.Calls() {
			if len(call) >= 2 && call[0] == "container" && call[1] == "rm" {
				t.Errorf("unexpected rm of non-AutoRemove container: %q", call)
			}
		}
	})

	t.Run("destroy, delete, and reaper clear meta; name reuse clears old tmpfs and flags", func(t *testing.T) {
		id1 := strings.Repeat("3", 64)
		evts := `{"Action":"destroy","timeNano":2000000000,"Actor":{"ID":"` + id1 + `","Attributes":{"name":"job"}}}` + "\n"
		s, _ := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container create":  {Stdout: id1 + "\n"},
				"container inspect": {Stdout: `[{"Id":"` + id1 + `","Name":"/job","Created":"1970-01-01T00:00:01Z","State":{"Running":true,"Status":"running"},"HostConfig":{},"Mounts":[{"Type":"tmpfs","Destination":"/tmp","ReadWrite":true}]}]`},
				"events":            {Stdout: evts},
				"container ls":      {Stdout: `[{"Names":"reap-job","Labels":"org.testcontainers.sessionId=s1"}]`},
				"container rm":      {},
				"network ls":        {Stdout: "[]"},
				"volume ls":         {Stdout: "[]"},
			},
		})
		if w := do(s, http.MethodPost, "/v1.57/containers/create?name=job",
			`{"Image":"alpine","HostConfig":{"AutoRemove":true,"PublishAllPorts":true,"Tmpfs":{"/tmp":"rw"}}}`); w.Code != http.StatusCreated {
			t.Fatalf("create = %d", w.Code)
		}
		if w := do(s, http.MethodPost, "/v1.57/containers/job/wait?condition=removed", ""); w.Code != http.StatusOK {
			t.Fatalf("wait = %d: %s", w.Code, w.Body)
		}
		if len(s.meta) != 0 {
			t.Fatalf("meta after wait destroy = %v, want empty", s.meta)
		}

		// Recreate same name with no options (without waiting for cleanup): old flags/tmpfs must vanish.
		s.setContainerMeta("job", &hostConfig{AutoRemove: true, PublishAllPorts: true, Tmpfs: map[string]string{"/tmp": "rw"}})
		if w := do(s, http.MethodPost, "/v1.57/containers/create?name=job", `{"Image":"alpine"}`); w.Code != http.StatusCreated {
			t.Fatalf("recreate = %d", w.Code)
		}
		got := decode[map[string]any](t, do(s, http.MethodGet, "/v1.57/containers/job/json", ""))
		hc := got["HostConfig"].(map[string]any)
		if hc["AutoRemove"] != false || hc["PublishAllPorts"] != false || hc["Tmpfs"] != nil {
			t.Errorf("stale HostConfig leaked after recreate: %#v", hc)
		}
		if w := do(s, http.MethodDelete, "/v1.57/containers/job", ""); w.Code != http.StatusNoContent {
			t.Fatalf("delete = %d", w.Code)
		}
		if len(s.meta) != 0 {
			t.Fatalf("meta after delete = %v, want empty", s.meta)
		}

		s.setContainerMeta("reap-job", &hostConfig{Tmpfs: map[string]string{"/tmp": ""}})
		s.cleanupSession("s1")
		if len(s.meta) != 0 {
			t.Fatalf("meta after cleanupSession = %v, want empty", s.meta)
		}
	})
}

func TestImageDeleteStatusCodes(t *testing.T) {
	for name, tc := range map[string]struct {
		stderr string
		want   int
	}{
		"not found": {"Fehlercode: WSLC_E_IMAGE_NOT_FOUND", http.StatusNotFound},
		"in use":    {"Fehlercode: ERROR_SHARING_VIOLATION", http.StatusConflict},
		"other":     {"Fehlercode: E_FAIL", http.StatusInternalServerError},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := newTestServer(t, fakewslc.Fake{Stderr: tc.stderr, ExitCode: 1})
			if w := do(s, http.MethodDelete, "/v1.57/images/app:1", ""); w.Code != tc.want {
				t.Errorf("DELETE /images/app:1 = %d, want %d", w.Code, tc.want)
			}
		})
	}
}

func TestImageGetAndGetAll(t *testing.T) {
	t.Run("GET /images/get forwards names query parameter", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{WriteOutput: "TAR-BYTES"})
		w := do(s, http.MethodGet, "/v1.57/images/get?names=repo/a:1&names=repo/b:2", "")
		if w.Code != http.StatusOK || w.Body.String() != "TAR-BYTES" {
			t.Fatalf("GET /images/get = %d %q", w.Code, w.Body)
		}
		call := rec.Last()
		if len(call) != 6 || call[0] != "image" || call[1] != "save" || call[2] != "--output" ||
			call[4] != "repo/a:1" || call[5] != "repo/b:2" {
			t.Errorf("wslc call = %q", call)
		}
	})

	t.Run("GET /images/get without names lists images via Repository/Tag and ID", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"image ls":   {Stdout: "{\"ID\":\"aaa111\",\"Repository\":\"alpine\",\"Tag\":\"3.17\"}\n{\"ID\":\"bbb222\",\"Repository\":\"<none>\",\"Tag\":\"<none>\"}\n"},
				"image save": {WriteOutput: "ALL-TAR"},
			},
		})
		w := do(s, http.MethodGet, "/v1.57/images/get", "")
		if w.Code != http.StatusOK || w.Body.String() != "ALL-TAR" {
			t.Fatalf("GET /images/get = %d %q", w.Code, w.Body)
		}
		call := rec.Last()
		if len(call) != 6 || call[4] != "alpine:3.17" || call[5] != "bbb222" {
			t.Errorf("wslc save call = %q", call)
		}
	})

	t.Run("GET /images/:name/get maps missing image to 404", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{Stderr: "Fehlercode: WSLC_E_IMAGE_NOT_FOUND", ExitCode: 1})
		if w := do(s, http.MethodGet, "/v1.57/images/missing:1/get", ""); w.Code != http.StatusNotFound {
			t.Errorf("status = %d, want 404", w.Code)
		}
	})
}

func TestImagePushStreamsNDJSONAndTag(t *testing.T) {
	t.Run("streams NDJSON with tag query param", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{
			Stdout: "The push refers to repository [127.0.0.1:5000/org/app]\n1.0: digest: sha256:abc size: 123\n",
		})
		w := do(s, http.MethodPost, "/v1.57/images/127.0.0.1:5000/org/app/push?tag=1.0", "")
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", w.Code, w.Body)
		}
		want := []string{"image", "push", "127.0.0.1:5000/org/app:1.0"}
		if got := rec.Last(); !slices.Equal(got, want) {
			t.Errorf("wslc args = %q, want %q", got, want)
		}
		lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("lines = %q, want 2 NDJSON lines", w.Body.String())
		}
		for _, line := range lines {
			var ev map[string]any
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("not valid JSON %q: %v", line, err)
			}
			if str(ev["status"]) == "" {
				t.Errorf("missing status in %v", ev)
			}
		}
	})

	t.Run("mid-stream push error emits JSON errorDetail and non-null status", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{
			Stdout:   "The push refers to repository [127.0.0.1:5000/org/app]\n",
			Stderr:   "connection refused",
			ExitCode: 1,
		})
		w := do(s, http.MethodPost, "/v1.57/images/127.0.0.1:5000/org/app/push?tag=1.0", "")
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", w.Code, w.Body)
		}
		lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
		var last map[string]any
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil {
			t.Fatalf("decode %q: %v", lines[len(lines)-1], err)
		}
		if _, hasStatus := last["status"].(string); !hasStatus || !strings.Contains(str(last["error"]), "connection refused") {
			t.Errorf("last event = %v, want string status and error", last)
		}
		if ed, _ := last["errorDetail"].(map[string]any); !strings.Contains(str(ed["message"]), "connection refused") {
			t.Errorf("errorDetail = %v", last["errorDetail"])
		}
	})

	t.Run("immediate stderr error maps WSLC error codes", func(t *testing.T) {
		for name, tc := range map[string]struct {
			stderr string
			want   int
		}{
			"not found": {"Fehlercode: WSLC_E_IMAGE_NOT_FOUND", http.StatusNotFound},
			"conflict":  {"Fehlercode: ERROR_SHARING_VIOLATION", http.StatusConflict},
		} {
			t.Run(name, func(t *testing.T) {
				s, _ := newTestServer(t, fakewslc.Fake{Stderr: tc.stderr, ExitCode: 1})
				if w := do(s, http.MethodPost, "/v1.57/images/create?fromImage=nope&tag=1", ""); w.Code != tc.want {
					t.Errorf("status = %d, want %d: %s", w.Code, tc.want, w.Body)
				}
			})
		}
	})
}

func TestContainersCreateValidation(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	if w := do(s, http.MethodPost, "/v1.57/containers/create", `{`); w.Code != http.StatusBadRequest {
		t.Errorf("bad JSON: status = %d, want 400", w.Code)
	}
	if w := do(s, http.MethodPost, "/v1.57/containers/create", `{"Cmd":["sh"]}`); w.Code != http.StatusBadRequest {
		t.Errorf("missing image: status = %d, want 400", w.Code)
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("wslc called on invalid input: %q", calls)
	}
}

func TestVolumesList(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: `{"Name":"data","Labels":"a=1"}` + "\n"})
	body := decode[map[string]any](t, do(s, http.MethodGet, "/v1.57/volumes", ""))
	vols := body["Volumes"].([]any)
	if len(vols) != 1 {
		t.Fatalf("Volumes = %v", vols)
	}
	v := vols[0].(map[string]any)
	if v["Name"] != "data" || v["Labels"].(map[string]any)["a"] != "1" {
		t.Errorf("volume = %v", v)
	}
	if _, ok := body["Warnings"].([]any); !ok {
		t.Errorf("Warnings = %#v, want an array", body["Warnings"])
	}
}

func TestTranslateEvent(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{})

	evt := s.translateEvent(map[string]any{"Name": "web", "Action": "start", "Image": "nginx", "time": "100"})
	wantID := common.Sha256Hex("web")
	if evt["id"] != wantID || evt["Action"] != "start" || evt["Type"] != "container" || evt["time"] != "100" {
		t.Errorf("event = %v", evt)
	}
	if name, ok := s.Store.Name(wantID); !ok || name != "web" {
		t.Error("event name not registered in store")
	}

	hex := common.Sha256Hex("already-an-id")
	evt = s.translateEvent(map[string]any{"Actor": map[string]any{"ID": hex}, "Type": "image"})
	if evt["id"] != hex {
		t.Errorf("hex id rewritten to %v", evt["id"])
	}
	if evt["Action"] != "create" || evt["Type"] != "image" {
		t.Errorf("defaults wrong: %v", evt)
	}
}

// act uploads its step files (SUMMARY.md, pathcmd.txt, ...) with PUT archive.
// The tar must reach wslc on stdin, otherwise wslc copies the .tar file itself
// and the following GET fails with "Could not find the file".
func TestContainerArchivePutStreamsTarOnStdin(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	id := s.Store.Register("act-job")
	tarBody := "pretend this is a tar archive"

	w := do(s, http.MethodPut, "/v1.57/containers/"+id+"/archive?path=/var/run/act", tarBody)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if got := rec.Last(); !slices.Equal(got, []string{"container", "cp", "-", "act-job:/var/run/act"}) {
		t.Errorf("wslc args = %q", got)
	}
	if got := string(rec.LastStdin()); got != tarBody {
		t.Errorf("stdin = %q, want the request body", got)
	}
}

func TestContainerArchivePutRequiresPath(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	if w := do(s, http.MethodPut, "/v1.57/containers/web/archive", "x"); w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
	if len(rec.Calls()) != 0 {
		t.Error("wslc called without a path")
	}
}

func TestContainerArchiveGet(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "TARDATA"})
	w := do(s, http.MethodGet, "/v1.57/containers/web/archive?path=/var/run/act/workflow/SUMMARY.md", "")
	if w.Code != http.StatusOK || w.Body.String() != "TARDATA" {
		t.Fatalf("got %d %q", w.Code, w.Body)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/x-tar" {
		t.Errorf("Content-Type = %q", ct)
	}
	want := []string{"container", "cp", "web:/var/run/act/workflow/SUMMARY.md", "-"}
	if got := rec.Calls()[0]; !slices.Equal(got, want) {
		t.Errorf("wslc args = %q", got)
	}
}

func TestContainerArchiveGetNotFound(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{
		Stderr:   "Could not find the file /x in container web\nERROR_PATH_NOT_FOUND",
		ExitCode: 1,
	})
	w := do(s, http.MethodGet, "/v1.57/containers/web/archive?path=/x", "")
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 so clients treat it as a missing file", w.Code)
	}
}

func TestUnixModeToFileMode(t *testing.T) {
	cases := map[uint32]fs.FileMode{
		0x81a4: 0o644,                              // regular file
		0x41ed: fs.ModeDir | 0o755,                 // directory
		0xa1ff: fs.ModeSymlink | 0o777,             // symlink
		0x89ed: fs.ModeSetuid | 0o755,              // setuid binary (0104755)
		0x43ff: fs.ModeDir | fs.ModeSticky | 0o777, // /tmp (041777)
	}
	for raw, want := range cases {
		if got := unixModeToFileMode(raw); got != want {
			t.Errorf("unixModeToFileMode(%#x) = %v, want %v", raw, got, want)
		}
	}
}

func TestParseStatOutput(t *testing.T) {
	st, err := parseStatOutput("4096 41ed 1796348926\n", "/var/run/act")
	if err != nil {
		t.Fatal(err)
	}
	if st.Name != "act" || st.Size != 4096 || !st.Mode.IsDir() || st.Mtime.Unix() != 1796348926 {
		t.Errorf("stat = %+v", st)
	}
	for _, bad := range []string{"", "1 2", "x 81a4 1", "1 zz 1", "1 81a4 y"} {
		if _, err := parseStatOutput(bad, "/x"); err == nil {
			t.Errorf("parseStatOutput(%q) accepted bad input", bad)
		}
	}
}

func decodePathStat(t *testing.T, w *httptest.ResponseRecorder) pathStat {
	t.Helper()
	raw := w.Header().Get(pathStatHeader)
	if raw == "" {
		t.Fatalf("%s header missing", pathStatHeader)
	}
	b, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		t.Fatalf("header not base64: %v", err)
	}
	var st pathStat
	if err := json.Unmarshal(b, &st); err != nil {
		t.Fatalf("header not JSON: %v", err)
	}
	return st
}

// Docker clients decode the stat header on GET too ("unable to decode
// container path stat header: EOF" when it's missing).
func TestContainerArchiveGetSetsPathStat(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	mtime := time.Date(2026, 12, 3, 22, 0, 0, 0, time.UTC)
	_ = tw.WriteHeader(&tar.Header{Name: "SUMMARY.md", Mode: 0o644, Size: 5, ModTime: mtime, Typeflag: tar.TypeReg})
	_, _ = tw.Write([]byte("hello"))
	_ = tw.Close()

	s, _ := newTestServer(t, fakewslc.Fake{Stdout: buf.String()})
	w := do(s, http.MethodGet, "/v1.57/containers/web/archive?path=/var/run/act/workflow/SUMMARY.md", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	st := decodePathStat(t, w)
	if st.Name != "SUMMARY.md" || st.Size != 5 || st.Mode != 0o644 || !st.Mtime.Equal(mtime) {
		t.Errorf("stat = %+v", st)
	}
}

func TestContainerArchiveHead(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "4096 41ed 1796348926\n"})
	w := do(s, http.MethodHead, "/v1.57/containers/web/archive?path=/var/run/act", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	if st := decodePathStat(t, w); st.Name != "act" || !st.Mode.IsDir() {
		t.Errorf("stat = %+v", st)
	}
	want := []string{"container", "exec", "web", "stat", "-c", statFormat, "/var/run/act"}
	if got := rec.Last(); !slices.Equal(got, want) {
		t.Errorf("wslc args = %q", got)
	}
}

func TestContainerArchiveHeadMissing(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{ExitCode: 1})
	if w := do(s, http.MethodHead, "/v1.57/containers/web/archive?path=/nope", ""); w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", w.Code)
	}
}

// wslc inspect prints an array, like `docker inspect`; the API returns one object.
func TestContainerInspectUnwrapsArray(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: `[{"Id":"wslc-own-id","Name":"/web","State":{"Running":true}}]`})
	w := do(s, http.MethodGet, "/v1.55/containers/web/json", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	got := decode[map[string]any](t, w)
	if got["Id"] != common.Sha256Hex("web") {
		t.Errorf("Id = %v, want the synthetic id", got["Id"])
	}
	if got["State"].(map[string]any)["Running"] != true {
		t.Errorf("State = %v", got["State"])
	}
}

func TestContainerInspectMapsPortsIntoNetworkSettings(t *testing.T) {
	t.Run("with existing NetworkSettings", func(t *testing.T) {
		raw := `[{"Id":"c1","Name":"/db","Ports":{"5432/tcp":[{"HostIp":"127.0.0.1","HostPort":"54321"}]},"NetworkSettings":{"Networks":{"bridge":{"IPAddress":"172.17.0.2"}}}}]`
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: raw})
		w := do(s, http.MethodGet, "/v1.57/containers/db/json", "")
		if w.Code != http.StatusOK {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		ns := got["NetworkSettings"].(map[string]any)
		ports := ns["Ports"].(map[string]any)
		bindings := ports["5432/tcp"].([]any)
		if len(bindings) != 1 {
			t.Fatalf("bindings = %v", bindings)
		}
		b := bindings[0].(map[string]any)
		if b["HostIp"] != "127.0.0.1" || b["HostPort"] != "54321" {
			t.Errorf("binding = %v", b)
		}
		if ns["Networks"].(map[string]any)["bridge"].(map[string]any)["IPAddress"] != "172.17.0.2" {
			t.Errorf("Networks lost: %v", ns["Networks"])
		}
	})

	t.Run("without NetworkSettings", func(t *testing.T) {
		raw := `[{"Id":"c1","Name":"/web","Ports":{"80/tcp":[{"HostIp":"127.0.0.1","HostPort":"18080"}]}}]`
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: raw})
		w := do(s, http.MethodGet, "/v1.57/containers/web/json", "")
		if w.Code != http.StatusOK {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		ns := got["NetworkSettings"].(map[string]any)
		ports := ns["Ports"].(map[string]any)
		b := ports["80/tcp"].([]any)[0].(map[string]any)
		if b["HostPort"] != "18080" {
			t.Errorf("binding = %v", b)
		}
	})

	t.Run("keeps existing NetworkSettings.Ports", func(t *testing.T) {
		raw := `[{"Id":"c1","Name":"/web","Ports":{"80/tcp":[{"HostIp":"127.0.0.1","HostPort":"9999"}]},"NetworkSettings":{"Ports":{"80/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}}}]`
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: raw})
		w := do(s, http.MethodGet, "/v1.57/containers/web/json", "")
		if w.Code != http.StatusOK {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		b := got["NetworkSettings"].(map[string]any)["Ports"].(map[string]any)["80/tcp"].([]any)[0].(map[string]any)
		if b["HostPort"] != "8080" {
			t.Errorf("HostPort = %v, want existing 8080 preserved", b["HostPort"])
		}
	})
}

// wslc 3.0.5 prints the network summary with booleans as strings.
const networkSummaryLine = `{"CreatedAt":"2026-12-04 03:56:26.517740956 +0000 UTC","Driver":"bridge","ID":"301f4c7da41b","IPv4":"true","IPv6":"false","Internal":"false","Labels":"","Name":"bridge","Scope":"local"}`

func TestNetworksListDecodesAsDockerNetworks(t *testing.T) {
	// The fake answers both `ls` and `inspect` with the summary, which is
	// also the fallback when inspect gives nothing usable.
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: networkSummaryLine + "\n"})
	w := do(s, http.MethodGet, "/v1.54/networks", "")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /networks = %d: %s", w.Code, w.Body)
	}
	// The fields Docker clients decode into typed struct fields.
	type network struct {
		Name       string
		Id         string
		Created    time.Time
		Internal   bool
		EnableIPv4 bool
		EnableIPv6 bool
		Labels     map[string]string
	}
	nets := decode[[]network](t, w)
	if len(nets) != 1 {
		t.Fatalf("got %d networks: %s", len(nets), w.Body)
	}
	n := nets[0]
	if n.Name != "bridge" || n.Id != "301f4c7da41b" || n.Internal || !n.EnableIPv4 || n.EnableIPv6 {
		t.Errorf("network = %+v", n)
	}
	if want := time.Date(2026, 12, 4, 3, 56, 26, 517740956, time.UTC); !n.Created.Equal(want) {
		t.Errorf("Created = %v, want %v", n.Created, want)
	}

	calls := rec.Calls()
	if len(calls) != 2 || !slices.Equal(calls[1], []string{"network", "inspect", "bridge"}) {
		t.Errorf("wslc calls = %q, want ls then inspect bridge", calls)
	}
}

func TestNormalizeNetworkObjKeepsInspectFields(t *testing.T) {
	got := normalizeNetworkObj(map[string]any{
		"Id":         "301f4c7da41ba476",
		"Created":    "2026-12-04T03:56:26.517740956Z",
		"Internal":   true,
		"EnableIPv4": true,
		"Attachable": false,
	})
	if got["Id"] != "301f4c7da41ba476" || got["Internal"] != true || got["EnableIPv4"] != true ||
		got["Attachable"] != false || got["Created"] != "2026-12-04T03:56:26.517740956Z" {
		t.Errorf("normalizeNetworkObj = %v", got)
	}
}

func TestNetworksListPassesFilters(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: "[]"})
	q := url.QueryEscape(`{"label":{"com.docker.compose.project=demo":true}}`)
	if w := do(s, http.MethodGet, "/v1.54/networks?filters="+q, ""); w.Code != http.StatusOK {
		t.Fatalf("GET /networks = %d: %s", w.Code, w.Body)
	}
	want := []string{"network", "ls", "--format", "json", "--filter", "label=com.docker.compose.project=demo"}
	if got := rec.Calls()[0]; !slices.Equal(got, want) {
		t.Errorf("wslc call = %q, want %q", got, want)
	}
	if w := do(s, http.MethodGet, "/v1.54/networks?filters=nope", ""); w.Code != http.StatusBadRequest {
		t.Errorf("bad filters = %d, want 400", w.Code)
	}
}

func TestNetworkCreateReadsIDFromInspect(t *testing.T) {
	// wslc create prints the name; the fake answers inspect with the same
	// text, so the ID falls back to the name's hash instead of panicking.
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: "probe-net\n"})
	w := do(s, http.MethodPost, "/v1.54/networks/create", `{"Name":"probe-net"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("POST /networks/create = %d: %s", w.Code, w.Body)
	}
	if got := decode[map[string]any](t, w)["Id"]; got != common.Sha256Hex("probe-net") {
		t.Errorf("Id = %v", got)
	}
}

func TestListsPassFilters(t *testing.T) {
	q := "?all=1&filters=" + url.QueryEscape(`{"name":{"web":true}}`)
	for _, tt := range []struct {
		path string
		want []string
	}{
		{"/v1.54/containers/json" + q, []string{"container", "ls", "--format", "json", "--filter", "name=web", "--all"}},
		{"/v1.54/images/json" + q, []string{"image", "ls", "--format", "json", "--filter", "name=web", "--all"}},
		{"/v1.54/volumes" + q, []string{"volume", "ls", "--format", "json", "--filter", "name=web"}},
	} {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: "[]"})
		if w := do(s, http.MethodGet, tt.path, ""); w.Code != http.StatusOK {
			t.Errorf("GET %s = %d: %s", tt.path, w.Code, w.Body)
			continue
		}
		if got := rec.Calls()[0]; !slices.Equal(got, tt.want) {
			t.Errorf("GET %s: wslc call = %q, want %q", tt.path, got, tt.want)
		}
		if w := do(s, http.MethodGet, strings.SplitN(tt.path, "?", 2)[0]+"?filters=nope", ""); w.Code != http.StatusBadRequest {
			t.Errorf("GET %s with bad filters = %d, want 400", tt.path, w.Code)
		}
	}
}

func TestContainerRenameNotImplemented(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	w := do(s, http.MethodPost, "/v1.54/containers/web/rename?name=web2", "")
	if w.Code != http.StatusNotImplemented {
		t.Fatalf("rename = %d, want 501", w.Code)
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("rename should not call wslc, got %q", calls)
	}
}

func TestContainerRenameCreatedContainer(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{
		Stdout: `[{"Id":"abc","Name":"/tmp_web","State":{"Status":"created"}}]`,
	})
	w := do(s, http.MethodPost, "/v1.57/containers/create?name=tmp_web", `{"Image":"alpine","Cmd":["sleep","60"]}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", w.Code, w.Body)
	}
	oldID := decode[map[string]any](t, w)["Id"].(string)

	w = do(s, http.MethodPost, "/v1.57/containers/"+oldID+"/rename?name=web", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("rename = %d: %s", w.Code, w.Body)
	}
	// Starting by the pre-rename ID (as Docker Compose does) targets the new name.
	w = do(s, http.MethodPost, "/v1.57/containers/"+oldID+"/start", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("start after rename = %d: %s", w.Code, w.Body)
	}
	if got := rec.Last(); !slices.Equal(got, []string{"container", "start", "web"}) {
		t.Errorf("start call = %q, want [container start web]", got)
	}
	// Once started, renaming is no longer supported.
	w = do(s, http.MethodPost, "/v1.57/containers/"+oldID+"/rename?name=web2", "")
	if w.Code != http.StatusNotImplemented {
		t.Fatalf("rename after start = %d, want 501", w.Code)
	}
}

func TestImageRoutesWithSlashes(t *testing.T) {
	const img = "moby/buildkit:buildx-stable-1"
	const multi = "ghcr.io/org/repo:v1"

	t.Run("inspect", func(t *testing.T) {
		for _, ref := range []string{img, multi} {
			s, rec := newTestServer(t, fakewslc.Fake{Stdout: `[{"Id":"sha256:abc","RepoTags":["` + ref + `"]}]`})
			w := do(s, http.MethodGet, "/v1.57/images/"+ref+"/json", "")
			if w.Code != http.StatusOK {
				t.Fatalf("GET /images/%s/json = %d: %s", ref, w.Code, w.Body)
			}
			got := decode[map[string]any](t, w)
			if got["Id"] != "sha256:abc" {
				t.Errorf("Id = %v, want sha256:abc", got["Id"])
			}
			if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"image", "inspect", ref}) {
				t.Errorf("wslc calls = %q, want image inspect %s", calls, ref)
			}
		}
	})

	t.Run("history", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: `{"Id":"sha256:abc"}` + "\n"})
		w := do(s, http.MethodGet, "/v1.57/images/"+img+"/history", "")
		if w.Code != http.StatusOK {
			t.Fatalf("GET history = %d: %s", w.Code, w.Body)
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"image", "history", img}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})

	t.Run("tag", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{})
		w := do(s, http.MethodPost, "/v1.57/images/"+img+"/tag?repo=myrepo&tag=v2", "")
		if w.Code != http.StatusCreated {
			t.Fatalf("POST tag = %d: %s", w.Code, w.Body)
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"image", "tag", img, "myrepo:v2"}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})

	t.Run("delete", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{})
		w := do(s, http.MethodDelete, "/v1.57/images/"+img+"?force=1", "")
		if w.Code != http.StatusOK {
			t.Fatalf("DELETE = %d: %s", w.Code, w.Body)
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"image", "rm", "--force", img}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})

	t.Run("distribution", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{})
		w := do(s, http.MethodGet, "/v1.57/distribution/"+img+"/json", "")
		if w.Code != http.StatusOK {
			t.Fatalf("GET distribution = %d: %s", w.Code, w.Body)
		}
	})

	t.Run("method not allowed and unknown", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{})
		if w := do(s, http.MethodPost, "/v1.57/images/"+img+"/json", ""); w.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST inspect = %d, want 405", w.Code)
		}
		if w := do(s, http.MethodGet, "/v1.57/unknown/path", ""); w.Code != http.StatusNotFound {
			t.Errorf("GET unknown = %d, want 404", w.Code)
		}
	})
}

func TestImagesCreateDigestAndTag(t *testing.T) {
	const digest = "sha256:15306c4d74667b1bc983f3683fd35331b2eceb1325c860df6905b568b3a0ebbb"
	cases := []struct {
		name  string
		query string
		want  string
	}{
		{
			name:  "tagged image",
			query: "?fromImage=nginx&tag=alpine",
			want:  "nginx:alpine",
		},
		{
			name:  "digest in tag query parameter",
			query: "?fromImage=nginx&tag=" + url.QueryEscape(digest),
			want:  "nginx@" + digest,
		},
		{
			name:  "registry with port and digest in tag",
			query: "?fromImage=" + url.QueryEscape("registry.example.com:5000/org/app") + "&tag=" + url.QueryEscape(digest),
			want:  "registry.example.com:5000/org/app@" + digest,
		},
		{
			name:  "digest already in fromImage",
			query: "?fromImage=" + url.QueryEscape("nginx@"+digest),
			want:  "nginx@" + digest,
		},
		{
			name:  "digest in both fromImage and tag not duplicated",
			query: "?fromImage=" + url.QueryEscape("nginx@"+digest) + "&tag=" + url.QueryEscape(digest),
			want:  "nginx@" + digest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, rec := newTestServer(t, fakewslc.Fake{Stdout: "Status: Downloaded newer image\n"})
			w := do(s, http.MethodPost, "/v1.57/images/create"+tc.query, "")
			if w.Code != http.StatusOK {
				t.Fatalf("POST /images/create = %d: %s", w.Code, w.Body)
			}
			wantArgs := []string{"image", "pull", tc.want}
			if got := rec.Last(); !slices.Equal(got, wantArgs) {
				t.Errorf("wslc args = %q, want %q", got, wantArgs)
			}
		})
	}

	t.Run("immediate pull error returns 404 before streaming", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{Stderr: "Fehlercode: WSLC_E_IMAGE_NOT_FOUND", ExitCode: 1})
		w := do(s, http.MethodPost, "/v1.57/images/create?fromImage=nginx&tag="+url.QueryEscape(digest), "")
		if w.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404: %s", w.Code, w.Body)
		}
		if !strings.Contains(w.Body.String(), "WSLC_E_IMAGE_NOT_FOUND") {
			t.Errorf("body = %s, want WSLC_E_IMAGE_NOT_FOUND", w.Body.String())
		}
	})

	t.Run("mid-stream pull error includes errorDetail and non-null status", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: "Pulling from library/nginx\n", Stderr: "manifest unknown", ExitCode: 1})
		w := do(s, http.MethodPost, "/v1.57/images/create?fromImage=nginx&tag="+url.QueryEscape(digest), "")
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d", w.Code)
		}
		lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
		var last map[string]any
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil {
			t.Fatalf("decode %q: %v", lines[len(lines)-1], err)
		}
		if _, ok := last["status"].(string); !ok {
			t.Errorf("last event status = %#v, want non-null string", last["status"])
		}
		if !strings.Contains(w.Body.String(), `"errorDetail"`) || !strings.Contains(w.Body.String(), "manifest unknown") {
			t.Errorf("body = %s, want errorDetail with manifest unknown", w.Body.String())
		}
	})

	t.Run("emits final Download complete status regardless of trailing wslc output", func(t *testing.T) {
		stdout := "Digest: " + digest + "\nStatus: Downloaded newer image for nginx@" + digest + "\ndocker.io/library/nginx@" + digest + "\n"
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: stdout})
		w := do(s, http.MethodPost, "/v1.57/images/create?fromImage=nginx&tag="+url.QueryEscape(digest), "")
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d", w.Code)
		}
		lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
		var last map[string]any
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil {
			t.Fatalf("decode last line %q: %v", lines[len(lines)-1], err)
		}
		if got, _ := last["status"].(string); got != "Download complete" {
			t.Errorf("last status = %q, want Download complete", got)
		}
	})
}

func TestInspectAllEntities(t *testing.T) {
	t.Run("container with size", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: `[{"Id":"c1","Name":"/web"}]`})
		w := do(s, http.MethodGet, "/v1.57/containers/web/json?size=1", "")
		if w.Code != http.StatusOK {
			t.Fatalf("container inspect = %d: %s", w.Code, w.Body)
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"container", "inspect", "--size", "web"}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})

	t.Run("volume", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: `[{"Name":"vol1","Driver":"guest","Scope":"local"}]`})
		w := do(s, http.MethodGet, "/v1.57/volumes/vol1", "")
		if w.Code != http.StatusOK {
			t.Fatalf("volume inspect = %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		if got["Name"] != "vol1" {
			t.Errorf("Name = %v", got["Name"])
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"volume", "inspect", "vol1"}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})

	t.Run("network", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: `[{"Name":"bridge","Id":"net1","Internal":false}]`})
		w := do(s, http.MethodGet, "/v1.57/networks/bridge", "")
		if w.Code != http.StatusOK {
			t.Fatalf("network inspect = %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		if got["Id"] != "net1" {
			t.Errorf("Id = %v", got["Id"])
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"network", "inspect", "bridge"}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})
}

func TestBuildStreamsOutputAndPassesFlags(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{
		Stdout: "Successfully built\n",
		Stderr: "[1/1] FROM alpine\n",
	})
	q := "?t=dev-web:latest&dockerfile=Dockerfile.dev&target=prod&nocache=1&pull=1&buildargs=" +
		url.QueryEscape(`{"ENV":"prod"}`) + "&labels=" + url.QueryEscape(`{"app":"web"}`)
	w := do(s, http.MethodPost, "/v1.57/build"+q, "tar-bytes")
	if w.Code != http.StatusOK {
		t.Fatalf("POST /build = %d: %s", w.Code, w.Body)
	}
	want := []string{
		"image", "build",
		"--progress", "plain",
		"--tag", "dev-web:latest",
		"--file", "Dockerfile.dev",
		"--target", "prod",
		"--no-cache",
		"--pull",
		"--build-arg", "ENV=prod",
		"--label", "app=web",
		"-",
	}
	if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], want) {
		t.Errorf("wslc calls = %q, want %q", calls, want)
	}
	if got := string(rec.LastStdin()); got != "tar-bytes" {
		t.Errorf("stdin = %q, want tar-bytes", got)
	}
	if !strings.Contains(w.Body.String(), `"stream":"Successfully built\n"`) {
		t.Errorf("body = %s, want stdout stream output", w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"stream":"[1/1] FROM alpine\n"`) {
		t.Errorf("body = %s, want stderr BuildKit progress output", w.Body.String())
	}

	t.Run("handles lines larger than 1 MiB without stalling", func(t *testing.T) {
		longLine := strings.Repeat("x", 1280*1024) + "\n"
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: longLine})
		w := do(s, http.MethodPost, "/v1.57/build", "tar-bytes")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /build = %d", w.Code)
		}
		var combined strings.Builder
		for _, raw := range strings.Split(strings.TrimSpace(w.Body.String()), "\n") {
			var ev struct{ Stream string }
			if err := json.Unmarshal([]byte(raw), &ev); err != nil {
				t.Fatalf("decode %q: %v", raw, err)
			}
			combined.WriteString(ev.Stream)
		}
		if combined.String() != longLine {
			t.Errorf("combined stream len = %d, want %d", combined.Len(), len(longLine))
		}
	})

	t.Run("delivers output before exit and cancels on client disconnect", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: "step 1\n", Delay: 10 * time.Second})
		srv := httptest.NewServer(s.engine)
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1.57/build", strings.NewReader("tar"))
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		line, err := bufio.NewReader(resp.Body).ReadString('\n')
		if err != nil {
			t.Fatalf("read first chunk: %v", err)
		}
		if !strings.Contains(line, "step 1") {
			t.Errorf("first chunk = %q, want step 1", line)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Errorf("first chunk took %v, expected immediate delivery before process exit", elapsed)
		}
		cancel()
		resp.Body.Close()
	})
}

func TestContainerWait(t *testing.T) {
	t.Run("exited container returns exit code", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: `[{"State":{"Running":false,"Status":"exited","ExitCode":42}}]`})
		w := do(s, http.MethodPost, "/v1.57/containers/web/wait", "")
		if w.Code != http.StatusOK {
			t.Fatalf("wait = %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		if got["StatusCode"] != float64(42) {
			t.Errorf("StatusCode = %v, want 42", got["StatusCode"])
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"container", "inspect", "web"}) {
			t.Errorf("wslc calls = %q", calls)
		}
	})

	t.Run("missing container returns 404", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{ExitCode: 1})
		w := do(s, http.MethodPost, "/v1.57/containers/missing/wait", "")
		if w.Code != http.StatusNotFound {
			t.Fatalf("wait missing = %d, want 404", w.Code)
		}
	})

	t.Run("preserves non-zero exit code when --rm removes container", func(t *testing.T) {
		created := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
		events := strings.Join([]string{
			fmt.Sprintf(`{"Type":"container","Action":"die","timeNano":%d,"Actor":{"ID":"other-id","Attributes":{"name":"web-2","exitCode":"0"}}}`, created.Add(time.Millisecond).UnixNano()),
			fmt.Sprintf(`{"Type":"container","Action":"die","timeNano":%d,"Actor":{"ID":"cid-42","Attributes":{"name":"web","exitCode":"42"}}}`, created.Add(2*time.Millisecond).UnixNano()),
			fmt.Sprintf(`{"Type":"container","Action":"destroy","timeNano":%d,"Actor":{"ID":"cid-42","Attributes":{"name":"web"}}}`, created.Add(3*time.Millisecond).UnixNano()),
		}, "\n") + "\n"
		for _, cond := range []string{"removed", "next-exit"} {
			s, _ := newTestServer(t, fakewslc.Fake{
				Routes: map[string]fakewslc.Fake{
					"container inspect": {Stdout: fmt.Sprintf(`[{"Id":"cid-42","Name":"/web","Created":%q,"State":{"Running":false,"Status":"created","ExitCode":0}}]`, created.Format(time.RFC3339Nano))},
					"events":            {Stdout: events},
				},
			})
			w := do(s, http.MethodPost, "/v1.57/containers/web/wait?condition="+cond, "")
			if w.Code != http.StatusOK {
				t.Fatalf("condition=%s: status = %d: %s", cond, w.Code, w.Body)
			}
			got := decode[map[string]any](t, w)
			if got["StatusCode"] != float64(42) {
				t.Errorf("condition=%s: StatusCode = %v, want 42", cond, got["StatusCode"])
			}
		}
	})

	t.Run("ignores historical exit from same name or earlier in same second", func(t *testing.T) {
		started := time.Date(2026, 12, 18, 12, 0, 0, 900_000_000, time.UTC)
		oldSameName := fmt.Sprintf(`{"Type":"container","Action":"die","time":%d,"timeNano":%d,"Actor":{"ID":"old-id","Attributes":{"name":"web","exitCode":"7"}}}`,
			started.Unix(), started.Add(-800*time.Millisecond).UnixNano())
		oldSameID := fmt.Sprintf(`{"Type":"container","Action":"die","time":%d,"timeNano":%d,"Actor":{"ID":"new-id","Attributes":{"name":"web","exitCode":"9"}}}`,
			started.Unix(), started.Add(-200*time.Millisecond).UnixNano())
		currentDie := fmt.Sprintf(`{"Type":"container","Action":"die","time":%d,"timeNano":%d,"Actor":{"ID":"new-id","Attributes":{"name":"web","exitCode":"0"}}}`,
			started.Unix(), started.Add(50*time.Millisecond).UnixNano())

		s, rec := newTestServer(t, fakewslc.Fake{
			Routes: map[string]fakewslc.Fake{
				"container inspect": {Stdout: fmt.Sprintf(`[{"Id":"new-id","Name":"/web","State":{"Running":true,"Status":"running","StartedAt":%q,"ExitCode":0}}]`, started.Format(time.RFC3339Nano))},
				"events":            {Stdout: strings.Join([]string{oldSameName, oldSameID, currentDie}, "\n") + "\n"},
			},
		})
		w := do(s, http.MethodPost, "/v1.57/containers/web/wait", "")
		if w.Code != http.StatusOK {
			t.Fatalf("wait = %d: %s", w.Code, w.Body)
		}
		got := decode[map[string]any](t, w)
		if got["StatusCode"] != float64(0) || got["Error"] != nil {
			t.Errorf("wait = %v, want StatusCode 0 and nil Error", got)
		}
		if calls := rec.Calls(); len(calls) < 2 || !slices.Contains(calls[1], "container=new-id") {
			t.Errorf("events calls = %q, want --filter container=new-id", calls)
		}
	})

	t.Run("reports error when event stream fails or ends without terminal event", func(t *testing.T) {
		for name, evFake := range map[string]fakewslc.Fake{
			"events exit 1": {ExitCode: 1},
			"events stderr": {Stderr: "WSLC_E_EVENTS_LOST\n", ExitCode: 1},
			"eof no exit":   {Stdout: `{"Type":"container","Action":"start","Actor":{"ID":"cid-1","Attributes":{"name":"web"}}}` + "\n"},
		} {
			t.Run(name, func(t *testing.T) {
				s, _ := newTestServer(t, fakewslc.Fake{
					Routes: map[string]fakewslc.Fake{
						"container inspect": {Stdout: `[{"Id":"cid-1","Name":"/web","State":{"Running":true,"Status":"running","ExitCode":0}}]`},
						"events":            evFake,
					},
				})
				w := do(s, http.MethodPost, "/v1.57/containers/web/wait", "")
				if w.Code != http.StatusOK {
					t.Fatalf("wait = %d: %s", w.Code, w.Body)
				}
				got := decode[map[string]any](t, w)
				errObj, _ := got["Error"].(map[string]any)
				if str(errObj["Message"]) == "" {
					t.Fatalf("wait = %v, want non-empty Error.Message", got)
				}
			})
		}
	})
}

func TestContainerLogsStreamsStdoutAndStderr(t *testing.T) {
	t.Run("both streams multiplexed separately", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: "out-1\n", Stderr: "err-1\n"})
		w := do(s, http.MethodGet, "/v1.57/containers/web/logs?follow=1&stdout=1&stderr=1&timestamps=1&tail=5", "")
		if w.Code != http.StatusOK {
			t.Fatalf("logs = %d: %s", w.Code, w.Body)
		}
		if ct := w.Header().Get("Content-Type"); ct != multiplexedStream {
			t.Errorf("Content-Type = %q, want %q", ct, multiplexedStream)
		}
		out, errOut := readFrames(t, w.Body.Bytes())
		if out != "out-1\n" || errOut != "err-1\n" {
			t.Errorf("stdout=%q stderr=%q, want out-1 and err-1", out, errOut)
		}
		want := []string{"container", "logs", "--follow", "--tail", "5", "--timestamps", "web"}
		if got := rec.Last(); !slices.Equal(got, want) {
			t.Errorf("wslc args = %q, want %q", got, want)
		}
	})

	t.Run("respects stdout and stderr filters", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{Stdout: "out-1\n", Stderr: "err-1\n"})
		w := do(s, http.MethodGet, "/v1.57/containers/web/logs?stderr=1", "")
		out, errOut := readFrames(t, w.Body.Bytes())
		if out != "" || errOut != "err-1\n" {
			t.Errorf("stderr only: stdout=%q stderr=%q", out, errOut)
		}

		for _, q := range []string{"", "?stdout=0&stderr=0"} {
			w2 := do(s, http.MethodGet, "/v1.57/containers/web/logs"+q, "")
			if w2.Code != http.StatusBadRequest {
				t.Errorf("logs%s = %d, want 400", q, w2.Code)
			}
		}
	})

	t.Run("missing container returns 404", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{Stderr: "no such container", ExitCode: 1})
		w := do(s, http.MethodGet, "/v1.57/containers/missing/logs?stdout=1&stderr=1", "")
		if w.Code != http.StatusNotFound {
			t.Fatalf("logs missing = %d: %s, want 404", w.Code, w.Body)
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], []string{"container", "inspect", "missing"}) {
			t.Errorf("wslc calls = %q, want single inspect", calls)
		}
	})
}
