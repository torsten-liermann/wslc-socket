package api

import (
	"bufio"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
)

// A row as wslc 3.0.5 formats it, for a container that keeps one CPU busy.
const wslcStats = `{"BlockIO":"1.5MB / 0B","CPUPerc":"100.81%","ID":"90c4fe0259a6","MemPerc":"0.01%","MemUsage":"916KiB / 15.32GiB","Name":"web","NetIO":"736B / 1e+03kB","PIDs":3}` + "\n"

// statsFrame has the fields that `docker stats` reads.
type statsFrame struct {
	CPU      cpuFrame                      `json:"cpu_stats"`
	PreCPU   cpuFrame                      `json:"precpu_stats"`
	Memory   struct{ Usage, Limit uint64 } `json:"memory_stats"`
	Pids     struct{ Current uint64 }      `json:"pids_stats"`
	Networks map[string]struct {
		Rx uint64 `json:"rx_bytes"`
		Tx uint64 `json:"tx_bytes"`
	}
	Blkio struct {
		Bytes []struct {
			Op    string
			Value uint64
		} `json:"io_service_bytes_recursive"`
	} `json:"blkio_stats"`
}

type cpuFrame struct {
	Usage struct {
		Total uint64 `json:"total_usage"`
	} `json:"cpu_usage"`
	System uint64 `json:"system_cpu_usage"`
	Online uint64 `json:"online_cpus"`
}

// cpuPercent is the formula of the Docker CLI.
func (f statsFrame) cpuPercent(pre cpuFrame) float64 {
	return float64(f.CPU.Usage.Total-pre.Usage.Total) / float64(f.CPU.System-pre.System) * float64(f.CPU.Online) * 100
}

func TestStatsReportUsage(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Routes: map[string]fakewslc.Fake{
		"container stats --format json": {Stdout: wslcStats},
	}})
	id := s.Store.Register("web")
	w := do(s, http.MethodGet, "/v1.57/containers/"+id+"/stats?stream=0", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	got := decode[statsFrame](t, w)
	if p := got.cpuPercent(got.PreCPU); math.Abs(p-100.81) > 0.01 {
		t.Errorf("CPU = %.2f%%, want 100.81%%", p)
	}
	if got.Memory.Usage != 916<<10 || got.Memory.Limit>>20 != 15687 {
		t.Errorf("memory = %+v", got.Memory)
	}
	if got.Pids.Current != 3 {
		t.Errorf("pids = %d", got.Pids.Current)
	}
	if n := got.Networks["eth0"]; n.Rx != 736 || n.Tx != 1_000_000 {
		t.Errorf("networks = %+v", got.Networks)
	}
	if b := got.Blkio.Bytes; len(b) != 2 || b[0].Op != "read" || b[0].Value != 1_500_000 || b[1].Value != 0 {
		t.Errorf("block I/O = %+v", b)
	}
}

// Some clients compare a frame with the one before instead of precpu_stats.
func TestStatsStreamCountsUp(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: wslcStats})
	srv := httptest.NewServer(s.engine)
	defer srv.Close()

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(srv.URL + "/v1.57/containers/web/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var frames [2]statsFrame
	sc := bufio.NewScanner(resp.Body)
	for i := range frames {
		if !sc.Scan() {
			t.Fatalf("stream ended after %d frames: %v", i, sc.Err())
		}
		if err := json.Unmarshal(sc.Bytes(), &frames[i]); err != nil {
			t.Fatal(err)
		}
	}
	if p := frames[1].cpuPercent(frames[0].CPU); math.Abs(p-100.81) > 0.01 {
		t.Errorf("CPU between two frames = %.2f%%, want 100.81%%", p)
	}
}

// The Docker CLI shows "--" for a container after two seconds without a frame.
// Sampling takes longer than that with many containers.
func TestStatsStreamKeepsPaceWithSlowSamples(t *testing.T) {
	s, _ := newTestServer(t, fakewslc.Fake{Stdout: wslcStats, Delay: 2500 * time.Millisecond})
	srv := httptest.NewServer(s.engine)
	defer srv.Close()

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Get(srv.URL + "/v1.57/containers/web/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Scan()
	for i := range 4 {
		began := time.Now()
		if !sc.Scan() {
			t.Fatalf("stream ended: %v", sc.Err())
		}
		if gap := time.Since(began); gap > 1800*time.Millisecond {
			t.Errorf("frame %d came after %v", i+2, gap)
		}
	}
}

// `docker stats` asks for every container at the same moment.
func TestStatsOfManyContainersShareOneRun(t *testing.T) {
	s, rec := newTestServer(t, fakewslc.Fake{Stdout: wslcStats, Delay: time.Second})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if w := do(s, http.MethodGet, "/v1.57/containers/web/stats?stream=0", ""); w.Code != http.StatusOK {
				t.Errorf("status %d: %s", w.Code, w.Body)
			}
		})
	}
	wg.Wait()
	if n := len(rec.Calls()); n != 1 {
		t.Errorf("wslc ran %d times, want 1: %q", n, rec.Calls())
	}
}

func TestStatsWithoutUsage(t *testing.T) {
	routes := map[string]fakewslc.Fake{
		"container stats":            {Stdout: wslcStats},
		"container inspect stopped":  {Stdout: `[{"Id":"c1","Name":"/stopped"}]`},
		"container inspect 90c4fe02": {Stdout: `[{"Id":"90c4fe0259a6","Name":"/web"}]`},
		"container inspect missing":  {Stderr: "WSLC_E_CONTAINER_NOT_FOUND", ExitCode: 1},
	}
	s, _ := newTestServer(t, fakewslc.Fake{Routes: routes})
	w := do(s, http.MethodGet, "/v1.57/containers/stopped/stats?stream=0", "")
	if w.Code != http.StatusOK || decode[statsFrame](t, w).Memory.Usage != 0 {
		t.Errorf("stopped container: status %d: %s", w.Code, w.Body)
	}
	w = do(s, http.MethodGet, "/v1.57/containers/90c4fe02/stats?stream=0", "")
	if w.Code != http.StatusOK || decode[statsFrame](t, w).Memory.Usage != 916<<10 {
		t.Errorf("container by wslc's ID: status %d: %s", w.Code, w.Body)
	}
	if w := do(s, http.MethodGet, "/v1.57/containers/missing/stats", ""); w.Code != http.StatusNotFound {
		t.Errorf("missing container: status %d, want 404", w.Code)
	}

	s, _ = newTestServer(t, fakewslc.Fake{Stderr: "broken", ExitCode: 1})
	if w := do(s, http.MethodGet, "/v1.57/containers/web/stats?stream=0", ""); w.Code != http.StatusInternalServerError {
		t.Errorf("failing wslc: status %d, want 500", w.Code)
	}
}
