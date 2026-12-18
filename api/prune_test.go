package api

import (
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

func TestPruneEndpointsValidateAndForwardFilters(t *testing.T) {
	cases := []struct {
		name, path, stdout, filters, field string
		wantCall, wantItems, badFilters    []string
		wantSpace                          int64
	}{
		{
			name: "networks", path: "/v1.57/networks/prune",
			stdout:     "Deleted Networks:\ntc-net-1\ntc-net-2\n\n",
			filters:    `{"label":["org.testcontainers.sessionId=abc"],"label!":{"keep=1":true},"until":{"24h":true}}`,
			wantCall:   []string{"network", "prune", "--force", "--filter", "label=org.testcontainers.sessionId=abc", "--filter", "label!=keep=1", "--filter", "until=24h"},
			field:      "NetworksDeleted", wantItems: []string{"tc-net-1", "tc-net-2"},
			badFilters: []string{`not-json`, `{"dangling":{"true":true}}`, `{"all":{"true":true}}`, `{"bogus":{"x":true}}`, `{"bogus":{}}`, `{"until":["1h","2h"]}`},
		},
		{
			name: "volumes", path: "/v1.57/volumes/prune",
			stdout:     "Gelöschte Volumes:\ntc-vol-1\n\nInsgesamt freigegebener Speicherplatz: 12,5MB\n",
			filters:    `{"label":{"org.testcontainers.sessionId=abc":true},"label!":["keep=yes"],"all":{"1":true}}`,
			wantCall:   []string{"volume", "prune", "--force", "--filter", "all=true", "--filter", "label=org.testcontainers.sessionId=abc", "--filter", "label!=keep=yes"},
			field:      "VolumesDeleted", wantItems: []string{"tc-vol-1"}, wantSpace: 12_500_000,
			badFilters: []string{`{"until":["24h"]}`, `{"dangling":["true"]}`, `{"unknown":["1"]}`, `{"all":["maybe"]}`, `{"all":["true","false"]}`},
		},
		{
			name: "containers", path: "/v1.57/containers/prune",
			stdout:     "Deleted Containers:\nc1\nc2\n\nTotal reclaimed space: 1.5MB\n",
			filters:    `{"label":["app=test"],"label!":["keep=true"],"until":["10m"]}`,
			wantCall:   []string{"container", "prune", "--force", "--filter", "label=app=test", "--filter", "label!=keep=true", "--filter", "until=10m"},
			field:      "ContainersDeleted", wantItems: []string{"c1", "c2"}, wantSpace: 1_500_000,
			badFilters: []string{`{"dangling":["true"]}`, `{"bogus":["1"]}`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, rec := newTestServer(t, fakewslc.Fake{Stdout: tc.stdout})
			w := do(s, http.MethodPost, tc.path+"?filters="+url.QueryEscape(tc.filters), "")
			if w.Code != http.StatusOK {
				t.Fatalf("POST %s = %d: %s", tc.path, w.Code, w.Body)
			}
			if calls := rec.Calls(); len(calls) != 1 || !slices.Equal(calls[0], tc.wantCall) {
				t.Errorf("wslc calls = %q, want %q", calls, tc.wantCall)
			}
			got := decode[map[string]any](t, w)
			var items []string
			for _, it := range got[tc.field].([]any) {
				items = append(items, str(it))
			}
			if !slices.Equal(items, tc.wantItems) {
				t.Errorf("%s = %q, want %q", tc.field, items, tc.wantItems)
			}
			if tc.wantSpace > 0 && int64(got["SpaceReclaimed"].(float64)) != tc.wantSpace {
				t.Errorf("SpaceReclaimed = %v, want %d", got["SpaceReclaimed"], tc.wantSpace)
			}
			for _, bad := range tc.badFilters {
				s2, rec2 := newTestServer(t, fakewslc.Fake{})
				if w2 := do(s2, http.MethodPost, tc.path+"?filters="+url.QueryEscape(bad), ""); w2.Code != http.StatusBadRequest || len(rec2.Calls()) != 0 {
					t.Errorf("bad filter %s: code=%d calls=%q", bad, w2.Code, rec2.Calls())
				}
			}
		})
	}

	s, _ := newTestServer(t, fakewslc.Fake{Stderr: `failed to parse value as time or duration: "bogus"`, ExitCode: 1})
	if w := do(s, http.MethodPost, "/v1.57/networks/prune?filters="+url.QueryEscape(`{"until":["bogus"]}`), ""); w.Code != http.StatusBadRequest {
		t.Errorf("wslc invalid-until = %d, want 400", w.Code)
	}
}

func TestImagesAndSystemPruneAndContainerDeleteVolumes(t *testing.T) {
	stdout := "Deleted Images:\nuntagged: example/app:1.0\ndeleted: sha256:abcdef\nsha256:123456\n\nTotal reclaimed space: 50MB\n"
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: stdout})
	raw := `{"dangling":{"0":true},"until":["12h"],"label":["org.testcontainers.sessionId=abc"],"label!":["keep"]}`
	w := do(s, http.MethodPost, "/v1.57/images/prune?filters="+url.QueryEscape(raw), "")
	want := []string{"image", "prune", "--force", "--filter", "dangling=false", "--filter", "label=org.testcontainers.sessionId=abc", "--filter", "label!=keep", "--filter", "until=12h"}
	if w.Code != http.StatusOK || len(rec.Calls()) != 1 || !slices.Equal(rec.Calls()[0], want) {
		t.Fatalf("images prune: code=%d calls=%q", w.Code, rec.Calls())
	}
	got := decode[struct {
		ImagesDeleted  []map[string]string
		SpaceReclaimed int64
	}](t, w)
	if len(got.ImagesDeleted) != 3 || got.ImagesDeleted[0]["Untagged"] != "example/app:1.0" ||
		got.ImagesDeleted[1]["Deleted"] != "sha256:abcdef" || got.ImagesDeleted[2]["Deleted"] != "sha256:123456" ||
		got.SpaceReclaimed != 50_000_000 {
		t.Errorf("images prune decoded = %+v", got)
	}
	for _, bad := range []string{`{"all":["true"]}`, `{"dangling":["notabool"]}`, `{"dangling":["true","false"]}`} {
		s2, rec2 := newTestServer(t, fakewslc.Fake{})
		if w2 := do(s2, http.MethodPost, "/v1.57/images/prune?filters="+url.QueryEscape(bad), ""); w2.Code != http.StatusBadRequest || len(rec2.Calls()) != 0 {
			t.Errorf("images bad filter %s: code=%d calls=%q", bad, w2.Code, rec2.Calls())
		}
	}

	for _, tc := range []struct {
		filters        string
		wantCalls, ret int
	}{
		{`{"label":["org.testcontainers.sessionId=abc"]}`, 4, http.StatusOK},
		{`{"until":[]}`, 4, http.StatusOK},
		{`{"until":["1h"]}`, 3, http.StatusOK},
		{`{"bogus":["1"]}`, 0, http.StatusBadRequest},
	} {
		s3, rec3 := newTestServer(t, fakewslc.Fake{})
		if w3 := do(s3, http.MethodPost, "/v1.57/system/prune?filters="+url.QueryEscape(tc.filters), ""); w3.Code != tc.ret || len(rec3.Calls()) != tc.wantCalls {
			t.Errorf("system prune %s: code=%d calls=%d", tc.filters, w3.Code, len(rec3.Calls()))
		}
	}

	s4, rec4 := newTestServer(t, fakewslc.Fake{})
	w4 := do(s4, http.MethodDelete, "/v1.57/containers/web?force=true&v=true", "")
	if w4.Code != http.StatusNoContent || !slices.Equal(rec4.Last(), []string{"container", "rm", "--force", "--volumes", "web"}) {
		t.Errorf("delete?v=true: code=%d call=%q", w4.Code, rec4.Calls())
	}
}
