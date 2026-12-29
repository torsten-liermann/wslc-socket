package api

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

// The body Compose sends for a service with two networks.
const twoNetworksBody = `{"Image":"alpine","HostConfig":{"NetworkMode":"shop_front"},"NetworkingConfig":{"EndpointsConfig":{
	"shop_front":{"Aliases":["shop-web-1","web"]},
	"shop_back":{"Aliases":["shop-web-1","backend"],"IPAMConfig":{"IPv4Address":"10.77.2.50"}}}}}`

func wslcCalls(rec *fakewslc.Recorder) (lines []string) {
	for _, call := range rec.Calls() {
		lines = append(lines, strings.Join(call, " "))
	}
	return lines
}

// Each network keeps its own aliases. The second one used to be dropped, and
// its aliases ended up on the first.
func TestCreateConnectsEveryNetwork(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	if w := do(s, http.MethodPost, "/v1.57/containers/create?name=shop-web-1", twoNetworksBody); w.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", w.Code, w.Body)
	}
	want := []string{
		"container create --name shop-web-1 --network shop_front --network-alias shop-web-1 --network-alias web alpine",
		"network connect --network-alias shop-web-1 --network-alias backend --ip 10.77.2.50 shop_back shop-web-1",
	}
	if got := wslcCalls(rec); !slices.Equal(got, want) {
		t.Errorf("wslc calls\n got %q\nwant %q", got, want)
	}
}

// A container that lacks one of its networks must not look like a success.
func TestCreateFailsAsAWholeWhenANetworkIsMissing(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Routes: map[string]fakewslc.Fake{
		"network connect": {Stderr: "WSLC_E_NETWORK_NOT_FOUND", ExitCode: 1},
	}})
	if w := do(s, http.MethodPost, "/v1.57/containers/create?name=shop-web-1", twoNetworksBody); w.Code < 400 {
		t.Errorf("create = %d, want an error", w.Code)
	}
	if !slices.ContainsFunc(wslcCalls(rec), func(line string) bool {
		return strings.HasPrefix(line, "container rm") && strings.Contains(line, "--volumes") && strings.HasSuffix(line, " shop-web-1")
	}) {
		t.Errorf("container was left behind: %q", wslcCalls(rec))
	}
}

func TestCreateRejectsOptionsAsNetworkNames(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	body := `{"Image":"alpine","HostConfig":{"NetworkMode":"a"},"NetworkingConfig":{"EndpointsConfig":{"a":{},"--session=x":{}}}}`
	if w := do(s, http.MethodPost, "/v1.57/containers/create?name=web", body); w.Code != http.StatusBadRequest {
		t.Errorf("create = %d, want 400", w.Code)
	}
	if got := wslcCalls(rec); len(got) != 0 {
		t.Errorf("wslc was called: %q", got)
	}
}

// wslc names the option --network-alias; it rejects Docker's --alias.
func TestNetworkConnectPassesAliasAndAddress(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{})
	body := `{"Container":"web","EndpointConfig":{"Aliases":["www"],"IPAMConfig":{"IPv4Address":"10.77.1.9"}}}`
	if w := do(s, http.MethodPost, "/v1.57/networks/front/connect", body); w.Code != http.StatusOK {
		t.Fatalf("connect = %d: %s", w.Code, w.Body)
	}
	if got, want := wslcCalls(rec), []string{"network connect --network-alias www --ip 10.77.1.9 front web"}; !slices.Equal(got, want) {
		t.Errorf("wslc calls\n got %q\nwant %q", got, want)
	}
}
