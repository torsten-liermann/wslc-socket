package api

import (
	"net/http"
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
	"container inspect": {Stdout: `[{"Id":"b432ab833b00","Name":"/shop-web-1","NetworkSettings":{"Networks":{"shop_app":{"IPAddress":"192.168.176.2"}}}}]`},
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

func TestContainerInspectReportsNetworkIDs(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Routes: networkRoutes})
	got := decode[endpoints](t, do(s, http.MethodGet, "/v1.57/containers/shop-web-1/json", ""))
	ep := got.NetworkSettings.Networks["shop_app"]
	if ep.NetworkID != appNetworkID || ep.IPAddress != "192.168.176.2" {
		t.Errorf("endpoint = %+v", ep)
	}
}

// Without the IDs Compose would replace, and thereby lose, running containers.
func TestContainersAreNotReportedWithoutNetworkIDs(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Routes: map[string]fakewslc.Fake{
		"network ls":        {Stderr: "broken", ExitCode: 1},
		"container ls":      networkRoutes["container ls"],
		"container inspect": networkRoutes["container inspect"],
	}})
	for _, path := range []string{"/v1.57/containers/json", "/v1.57/containers/shop-web-1/json"} {
		if w := do(s, http.MethodGet, path, ""); w.Code != http.StatusInternalServerError {
			t.Errorf("%s = %d, want 500: %s", path, w.Code, w.Body)
		}
	}
}
