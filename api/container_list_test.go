package api

import (
	"maps"
	"net/http"
	"slices"
	"testing"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

const (
	appNetworkID = "268ab4cf1e1722690c89e0090e6b37ade3d5fea71f406bd1f7e86d9d2e5c4b8f"
	dbNetworkID  = "09f1178ff8c2690c89e0090e6b37ade3d5fea71f406bd1f7e86d9d2e5c4b8f00"
)

// The outputs of wslc 3.0.5. Neither container command reports a network ID, and
// `network ls` shortens it unless told not to.
var networkRoutes = map[string]fakewslc.Fake{
	"network ls": {Stdout: `{"ID":"268ab4cf1e17","Name":"shop_app"}` + "\n"},
	"network ls --no-trunc": {Stdout: `{"ID":"` + appNetworkID + `","Name":"shop_app"}` + "\n" +
		`{"ID":"` + dbNetworkID + `","Name":"shop_db"}` + "\n"},
	"container ls": {Stdout: `{"ID":"b432ab833b00","Names":"shop-web-1","Networks":"shop_app,shop_db","State":"running"}` + "\n" +
		`{"ID":"b432ab833b01","Names":"plain","Networks":"","State":"running"}` + "\n"},
	"container inspect": {Stdout: `[{"Id":"b432ab833b00","Name":"/shop-web-1","Image":"sha256:8fd81b36","Config":{"Labels":{"depends_on":"db:service_healthy,mq:service_started"}},` +
		`"Mounts":[{"Destination":"/data","Name":"shop_data","ReadWrite":true,"Source":"shop_data","Type":"volume"}],` +
		`"NetworkSettings":{"Networks":{"shop_app":{"IPAddress":"192.168.176.2"}}}}]`},
}

type endpoints struct {
	NetworkSettings struct {
		Networks map[string]struct{ NetworkID, IPAddress string }
	}
}

// Compose decides from this list whether a running container is still attached
// to the networks of its service.
func TestContainerListReportsNetworkIDs(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Routes: networkRoutes})
	got := decode[[]endpoints](t, do(s, http.MethodGet, "/v1.57/containers/json", ""))
	if len(got) != 2 {
		t.Fatalf("containers = %+v", got)
	}
	networks := got[0].NetworkSettings.Networks
	if len(networks) != 2 || networks["shop_app"].NetworkID != appNetworkID || networks["shop_db"].NetworkID != dbNetworkID {
		t.Errorf("networks = %+v", networks)
	}
	if n := got[1].NetworkSettings.Networks; len(n) != 0 {
		t.Errorf("container without a network got %+v", n)
	}
}

// Compose looks for the volumes of a service in the same list. wslc cuts their
// names short there, and labels end at the first comma.
func TestContainerListReportsMountsAndLabels(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Routes: networkRoutes})
	got := decode[[]struct {
		ImageID string
		Labels  map[string]string
		Mounts  []struct {
			Type, Name, Destination string
			RW                      bool
		}
	}](t, do(s, http.MethodGet, "/v1.57/containers/json", ""))
	if len(got) != 2 || len(got[0].Mounts) != 1 {
		t.Fatalf("containers = %+v", got)
	}
	if m := got[0].Mounts[0]; m.Type != "volume" || m.Name != "shop_data" || m.Destination != "/data" || !m.RW {
		t.Errorf("mount = %+v", m)
	}
	if got[0].ImageID != "sha256:8fd81b36" {
		t.Errorf("ImageID = %q", got[0].ImageID)
	}
	if l := got[0].Labels["depends_on"]; l != "db:service_healthy,mq:service_started" {
		t.Errorf("label = %q", l)
	}
}

// A container can go away while the list is put together.
func TestContainerListLeavesOutVanishedContainers(t *testing.T) {
	routes := maps.Clone(networkRoutes)
	routes["container inspect"] = fakewslc.Fake{
		Stdout: networkRoutes["container inspect"].Stdout, Stderr: "WSLC_E_CONTAINER_NOT_FOUND", ExitCode: 1,
	}
	s, _ := newTestServer(t, fakewslc.Fake{Routes: routes})
	w := do(s, http.MethodGet, "/v1.57/containers/json", "")
	if got := decode[[]struct{ Names []string }](t, w); w.Code != http.StatusOK || len(got) != 1 || got[0].Names[0] != "/shop-web-1" {
		t.Errorf("status %d: %s", w.Code, w.Body)
	}
}

func TestContainerInspectReportsNetworkIDs(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Routes: networkRoutes})
	got := decode[endpoints](t, do(s, http.MethodGet, "/v1.57/containers/shop-web-1/json", ""))
	ep := got.NetworkSettings.Networks["shop_app"]
	if ep.NetworkID != appNetworkID || ep.IPAddress != "192.168.176.2" {
		t.Errorf("endpoint = %+v", ep)
	}
}

// With a part missing, Compose would replace, and thereby lose, running
// containers.
func TestContainersAreNotReportedIncompletely(t *testing.T) {
	for _, tc := range []struct{ broken, path string }{
		{"network ls", "/v1.57/containers/json"},
		{"network ls", "/v1.57/containers/shop-web-1/json"},
		{"container inspect", "/v1.57/containers/json"},
	} {
		routes := maps.Clone(networkRoutes)
		delete(routes, "network ls --no-trunc")
		routes[tc.broken] = fakewslc.Fake{Stderr: "broken", ExitCode: 1}
		s, rec := newTestServer(t, fakewslc.Fake{Routes: routes})
		if w := do(s, http.MethodGet, tc.path, ""); w.Code != http.StatusInternalServerError {
			t.Errorf("%s, %s broken: status %d, want 500: %s", tc.path, tc.broken, w.Code, w.Body)
		}
		if tc.broken != "container inspect" {
			continue
		}
		// It may have failed for a container that was just being removed.
		isList := func(call []string) bool { return call[1] == "ls" }
		if n := len(rec.Calls()) - len(slices.DeleteFunc(rec.Calls(), isList)); n != 2 {
			t.Errorf("listed %d times, want a second try: %q", n, rec.Calls())
		}
	}
}
