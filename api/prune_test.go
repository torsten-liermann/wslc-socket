package api

import (
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

func TestNetworksPruneFilters(t *testing.T) {
	t.Run("forwards label, label!, and until filters", func(t *testing.T) {
		stdout := "Deleted Networks:\ntc-net-1\ntc-net-2\n\n"
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: stdout})
		raw := `{"label":["org.testcontainers.sessionId=abc"],"label!":{"keep=1":true},"until":{"24h":true}}`
		w := do(s, http.MethodPost, "/v1.57/networks/prune?filters="+url.QueryEscape(raw), "")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /networks/prune = %d: %s", w.Code, w.Body)
		}
		want := []string{
			"network", "prune", "--force",
			"--filter", "label=org.testcontainers.sessionId=abc",
			"--filter", "label!=keep=1",
			"--filter", "until=24h",
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], want) {
			t.Errorf("wslc calls = %q, want %q", calls, want)
		}
		got := decode[struct {
			NetworksDeleted []string
		}](t, w)
		if !slices.Equal(got.NetworksDeleted, []string{"tc-net-1", "tc-net-2"}) {
			t.Errorf("NetworksDeleted = %q, want [tc-net-1 tc-net-2]", got.NetworksDeleted)
		}
	})

	t.Run("rejects unknown or malformed filters with 400 without calling wslc", func(t *testing.T) {
		badFilters := []string{
			`not-json`,
			`{"dangling":{"true":true}}`,
			`{"all":{"true":true}}`,
			`{"bogus":{"x":true}}`,
			`{"bogus":{}}`,
			`{"until":["1h","2h"]}`,
		}
		for _, raw := range badFilters {
			s, rec := newTestServer(t, fakewslc.Fake{})
			w := do(s, http.MethodPost, "/v1.57/networks/prune?filters="+url.QueryEscape(raw), "")
			if w.Code != http.StatusBadRequest {
				t.Errorf("filters=%s: status = %d, want 400 (body: %s)", raw, w.Code, w.Body)
			}
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("filters=%s: wslc should not be called, got %q", raw, calls)
			}
		}
	})

	t.Run("maps wslc invalid-until error to 400", func(t *testing.T) {
		s, _ := newTestServer(t, fakewslc.Fake{
			Stderr:   `failed to parse value as time or duration: "bogus"`,
			ExitCode: 1,
		})
		w := do(s, http.MethodPost, "/v1.57/networks/prune?filters="+url.QueryEscape(`{"until":["bogus"]}`), "")
		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want 400 (body: %s)", w.Code, w.Body)
		}
	})
}

func TestVolumesPruneFilters(t *testing.T) {
	t.Run("forwards label, label!, and all filters", func(t *testing.T) {
		stdout := "Gelöschte Volumes:\ntc-vol-1\n\nInsgesamt freigegebener Speicherplatz: 12,5MB\n"
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: stdout})
		raw := `{"label":{"org.testcontainers.sessionId=abc":true},"label!":["keep=yes"],"all":{"1":true}}`
		w := do(s, http.MethodPost, "/v1.57/volumes/prune?filters="+url.QueryEscape(raw), "")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /volumes/prune = %d: %s", w.Code, w.Body)
		}
		want := []string{
			"volume", "prune", "--force",
			"--filter", "all=true",
			"--filter", "label=org.testcontainers.sessionId=abc",
			"--filter", "label!=keep=yes",
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], want) {
			t.Errorf("wslc calls = %q, want %q", calls, want)
		}
		got := decode[struct {
			VolumesDeleted []string
			SpaceReclaimed int64
		}](t, w)
		if !slices.Equal(got.VolumesDeleted, []string{"tc-vol-1"}) {
			t.Errorf("VolumesDeleted = %q, want [tc-vol-1]", got.VolumesDeleted)
		}
		if got.SpaceReclaimed != 12_500_000 {
			t.Errorf("SpaceReclaimed = %d, want 12500000", got.SpaceReclaimed)
		}
	})

	t.Run("rejects unknown or invalid filters with 400 without calling wslc", func(t *testing.T) {
		badFilters := []string{
			`{"until":["24h"]}`,
			`{"dangling":["true"]}`,
			`{"unknown":["1"]}`,
			`{"all":["maybe"]}`,
			`{"all":["true","false"]}`,
		}
		for _, raw := range badFilters {
			s, rec := newTestServer(t, fakewslc.Fake{})
			w := do(s, http.MethodPost, "/v1.57/volumes/prune?filters="+url.QueryEscape(raw), "")
			if w.Code != http.StatusBadRequest {
				t.Errorf("filters=%s: status = %d, want 400 (body: %s)", raw, w.Code, w.Body)
			}
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("filters=%s: wslc should not be called, got %q", raw, calls)
			}
		}
	})
}

func TestImagesPruneFilters(t *testing.T) {
	t.Run("forwards dangling, until, label, and label! filters", func(t *testing.T) {
		stdout := "Deleted Images:\nuntagged: example/app:1.0\ndeleted: sha256:abcdef\n\nTotal reclaimed space: 50MB\n"
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: stdout})
		raw := `{"dangling":{"0":true},"until":["12h"],"label":["org.testcontainers.sessionId=abc"],"label!":["keep"]}`
		w := do(s, http.MethodPost, "/v1.57/images/prune?filters="+url.QueryEscape(raw), "")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /images/prune = %d: %s", w.Code, w.Body)
		}
		want := []string{
			"image", "prune", "--force",
			"--filter", "dangling=false",
			"--filter", "label=org.testcontainers.sessionId=abc",
			"--filter", "label!=keep",
			"--filter", "until=12h",
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], want) {
			t.Errorf("wslc calls = %q, want %q", calls, want)
		}
		got := decode[struct {
			ImagesDeleted  []map[string]string
			SpaceReclaimed int64
		}](t, w)
		if len(got.ImagesDeleted) != 2 || got.ImagesDeleted[0]["Untagged"] != "example/app:1.0" || got.ImagesDeleted[1]["Deleted"] != "sha256:abcdef" {
			t.Errorf("ImagesDeleted = %#v", got.ImagesDeleted)
		}
		if got.SpaceReclaimed != 50_000_000 {
			t.Errorf("SpaceReclaimed = %d, want 50000000", got.SpaceReclaimed)
		}
	})

	t.Run("rejects unknown or invalid filters with 400 without calling wslc", func(t *testing.T) {
		badFilters := []string{
			`{"all":["true"]}`,
			`{"unknown":["1"]}`,
			`{"dangling":["notabool"]}`,
			`{"dangling":["true","false"]}`,
		}
		for _, raw := range badFilters {
			s, rec := newTestServer(t, fakewslc.Fake{})
			w := do(s, http.MethodPost, "/v1.57/images/prune?filters="+url.QueryEscape(raw), "")
			if w.Code != http.StatusBadRequest {
				t.Errorf("filters=%s: status = %d, want 400 (body: %s)", raw, w.Code, w.Body)
			}
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("filters=%s: wslc should not be called, got %q", raw, calls)
			}
		}
	})
}

func TestContainersPruneFilters(t *testing.T) {
	t.Run("forwards until, label, and label! filters", func(t *testing.T) {
		stdout := "Deleted Containers:\nc1\nc2\n\nTotal reclaimed space: 1.5MB\n"
		s, rec := newTestServer(t, fakewslc.Fake{Stdout: stdout})
		raw := `{"label":["app=test"],"label!":["keep=true"],"until":["10m"]}`
		w := do(s, http.MethodPost, "/v1.57/containers/prune?filters="+url.QueryEscape(raw), "")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /containers/prune = %d: %s", w.Code, w.Body)
		}
		want := []string{
			"container", "prune", "--force",
			"--filter", "label=app=test",
			"--filter", "label!=keep=true",
			"--filter", "until=10m",
		}
		if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], want) {
			t.Errorf("wslc calls = %q, want %q", calls, want)
		}
		got := decode[struct {
			ContainersDeleted []string
			SpaceReclaimed    int64
		}](t, w)
		if !slices.Equal(got.ContainersDeleted, []string{"c1", "c2"}) {
			t.Errorf("ContainersDeleted = %q, want [c1 c2]", got.ContainersDeleted)
		}
		if got.SpaceReclaimed != 1_500_000 {
			t.Errorf("SpaceReclaimed = %d, want 1500000", got.SpaceReclaimed)
		}
	})

	t.Run("rejects unknown filters with 400 without calling wslc", func(t *testing.T) {
		for _, raw := range []string{`{"dangling":["true"]}`, `{"bogus":["1"]}`} {
			s, rec := newTestServer(t, fakewslc.Fake{})
			w := do(s, http.MethodPost, "/v1.57/containers/prune?filters="+url.QueryEscape(raw), "")
			if w.Code != http.StatusBadRequest {
				t.Errorf("filters=%s: status = %d, want 400", raw, w.Code)
			}
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("filters=%s: wslc should not be called, got %q", raw, calls)
			}
		}
	})
}

func TestSystemPruneFilters(t *testing.T) {
	t.Run("forwards label filter to all resources", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{})
		raw := `{"label":["org.testcontainers.sessionId=abc"]}`
		w := do(s, http.MethodPost, "/v1.57/system/prune?filters="+url.QueryEscape(raw), "")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /system/prune = %d: %s", w.Code, w.Body)
		}
		want := [][]string{
			{"container", "prune", "--force", "--filter", "label=org.testcontainers.sessionId=abc"},
			{"image", "prune", "--force", "--filter", "label=org.testcontainers.sessionId=abc"},
			{"network", "prune", "--force", "--filter", "label=org.testcontainers.sessionId=abc"},
			{"volume", "prune", "--force", "--filter", "label=org.testcontainers.sessionId=abc"},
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
	})

	t.Run("skips volume prune when until is set", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{})
		raw := `{"until":["1h"]}`
		w := do(s, http.MethodPost, "/v1.57/system/prune?filters="+url.QueryEscape(raw), "")
		if w.Code != http.StatusOK {
			t.Fatalf("POST /system/prune = %d: %s", w.Code, w.Body)
		}
		if calls := rec.Calls(); len(calls) != 3 {
			t.Errorf("wslc calls = %q, want 3 (container, image, network)", calls)
		}
	})

	t.Run("rejects unknown filter with 400", func(t *testing.T) {
		s, rec := newTestServer(t, fakewslc.Fake{})
		w := do(s, http.MethodPost, "/v1.57/system/prune?filters="+url.QueryEscape(`{"bogus":["1"]}`), "")
		if w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", w.Code)
		}
		if calls := rec.Calls(); len(calls) != 0 {
			t.Errorf("wslc should not be called, got %q", calls)
		}
	})
}

func TestContainerDeleteForwardsVolumesFlag(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	w := do(s, http.MethodDelete, "/v1.57/containers/web?force=true&v=true", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("DELETE /containers/web = %d: %s", w.Code, w.Body)
	}
	want := []string{"container", "rm", "--force", "--volumes", "web"}
	if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], want) {
		t.Errorf("wslc calls = %q, want %q", calls, want)
	}
}
