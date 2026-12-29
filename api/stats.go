package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
)

// statsMaxAge is how long a finished sample answers new requests.
const statsMaxAge = 500 * time.Millisecond

// statsSampler lets clients share a run of `wslc container stats`. One run
// covers all containers, while `docker stats` sends a request for each.
type statsSampler struct {
	mu      sync.Mutex
	running *statsSample
	last    *statsSample // the latest finished one
}

type statsSample struct {
	done     chan struct{} // closed when the fields below are set
	usage    map[string]containerUsage
	err      error
	finished time.Time
}

// refreshStats returns the latest finished sample, or nil, and the one in
// progress. It starts a new one if there is none.
func (s *Server) refreshStats() (last, running *statsSample) {
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	if s.stats.running == nil {
		s.stats.running = &statsSample{done: make(chan struct{})}
		s.startMu.Lock()
		if !s.closed {
			s.bgWG.Add(1)
			go s.sampleStats(s.stats.running)
		}
		s.startMu.Unlock()
	}
	return s.stats.last, s.stats.running
}

func (s *Server) sampleStats(sample *statsSample) {
	defer s.bgWG.Done()
	out, err := s.WSL.ContainerStats("--format", "json")
	if err == nil {
		sample.usage, err = parseUsage(out)
	}
	sample.err, sample.finished = err, time.Now()

	s.stats.mu.Lock()
	s.stats.running, s.stats.last = nil, sample
	s.stats.mu.Unlock()
	close(sample.done)
}

// currentStats waits for a sample unless there is a fresh one.
func (s *Server) currentStats(ctx context.Context) (map[string]containerUsage, error) {
	s.stats.mu.Lock()
	sample := s.stats.last
	s.stats.mu.Unlock()
	if sample == nil || time.Since(sample.finished) > statsMaxAge {
		_, sample = s.refreshStats()
	}
	select {
	case <-sample.done:
		return sample.usage, sample.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// containerUsage is a row of `wslc container stats`, in bytes and percent of one
// CPU. wslc rounds sizes to three or four digits.
type containerUsage struct {
	cpuPercent            float64
	memory, memoryLimit   uint64
	netRx, netTx          uint64
	blockRead, blockWrite uint64
	pids                  uint64
}

func parseUsage(out string) (map[string]containerUsage, error) {
	rows, err := parseJSONLines(out)
	if err != nil {
		return nil, err
	}
	usage := make(map[string]containerUsage, len(rows))
	for _, row := range rows {
		var u containerUsage
		if u.cpuPercent, err = strconv.ParseFloat(strings.TrimSuffix(str(row["CPUPerc"]), "%"), 64); err != nil {
			return nil, fmt.Errorf("wslc stats: CPUPerc: %w", err)
		}
		for key, into := range map[string][2]*uint64{
			"MemUsage": {&u.memory, &u.memoryLimit},
			"NetIO":    {&u.netRx, &u.netTx},
			"BlockIO":  {&u.blockRead, &u.blockWrite},
		} {
			first, second, _ := strings.Cut(str(row[key]), " / ")
			*into[0], *into[1] = uint64(parseHumanSize(first)), uint64(parseHumanSize(second))
		}
		u.pids, _ = strconv.ParseUint(str(row["PIDs"]), 10, 64)
		usage[strings.TrimPrefix(str(row["Name"]), "/")] = u
	}
	return usage, nil
}

func (s *Server) containerStats(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	ctx := c.Request.Context()
	name := s.lookupContainerName(c.Param("id"))
	usage, err := s.currentStats(ctx)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	if _, found := usage[name]; !found {
		// Either stopped, for which Docker reports zeros, or asked for by an ID
		// that only wslc knows.
		out, err := s.WSL.ContainerInspect(name)
		if err != nil {
			c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
			return
		}
		if obj, err := parseJSON(out); err == nil && str(obj["Name"]) != "" {
			name = strings.TrimPrefix(str(obj["Name"]), "/")
		}
	}
	var counter cpuCounter
	if stream := c.Query("stream"); stream == "0" || stream == "false" {
		c.JSON(http.StatusOK, counter.statsResponse(name, usage[name]))
		return
	}

	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	flusher, _ := c.Writer.(http.Flusher)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		// The Docker CLI blanks a container after two seconds without an answer,
		// and a sample can take longer. So send the latest one each second. After
		// a failure send nothing: the values are gone, and the CLI shows that.
		if err == nil {
			b, _ := json.Marshal(counter.statsResponse(name, usage[name]))
			if _, err := c.Writer.Write(append(b, '\n')); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if last, _ := s.refreshStats(); last != nil {
			usage, err = last.usage, last.err
		}
	}
}

// cpuCounter turns wslc's percentages back into the growing counters of the
// Docker API. Clients divide the growth of a container's CPU time by that of the
// system.
type cpuCounter struct {
	container, system uint64 // nanoseconds
}

func (n *cpuCounter) statsResponse(name string, u containerUsage) gin.H {
	const interval = time.Second
	cpus := runtime.NumCPU()
	perInterval := uint64(cpus) * uint64(interval)
	if n.system == 0 {
		n.system = perInterval
	}
	before := *n
	n.container += uint64(u.cpuPercent / 100 * float64(interval))
	n.system += perInterval

	cpu := func(n cpuCounter) gin.H {
		return gin.H{
			"cpu_usage":        gin.H{"total_usage": n.container},
			"system_cpu_usage": n.system,
			"online_cpus":      cpus,
			"throttling_data":  gin.H{},
		}
	}
	now := time.Now().UTC()
	return gin.H{
		"name":         "/" + name,
		"id":           common.Sha256Hex(name),
		"read":         now.Format(time.RFC3339Nano),
		"preread":      now.Add(-interval).Format(time.RFC3339Nano),
		"cpu_stats":    cpu(*n),
		"precpu_stats": cpu(before),
		"memory_stats": gin.H{"usage": u.memory, "limit": u.memoryLimit, "stats": gin.H{}},
		"pids_stats":   gin.H{"current": u.pids},
		// wslc adds up all interfaces and all disks.
		"networks": gin.H{"eth0": gin.H{"rx_bytes": u.netRx, "tx_bytes": u.netTx}},
		"blkio_stats": gin.H{"io_service_bytes_recursive": []gin.H{
			{"major": 0, "minor": 0, "op": "read", "value": u.blockRead},
			{"major": 0, "minor": 0, "op": "write", "value": u.blockWrite},
		}},
		"num_procs":     0,
		"storage_stats": gin.H{},
	}
}
