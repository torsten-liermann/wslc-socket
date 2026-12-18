package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
)

func (s *Server) ping(c *gin.Context) {
	if c.Request.Method == "GET" {
		c.String(http.StatusOK, "OK")
	} else if c.Request.Method != "HEAD" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
	}
}

func (s *Server) version(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	// The Engine is wslc. It doesn't report a commit, so GitCommit stays
	// empty there; the shim's own commit goes in the wslc-socket component.
	engine := s.engineVersion()
	c.JSON(http.StatusOK, gin.H{
		"Version":       engine,
		"ApiVersion":    API_VERSION,
		"MinAPIVersion": fmt.Sprintf("%d.%d", API_MAJOR_VERSION, MIN_API_MINOR_VERSION),
		"GoVersion":     runtime.Version(),
		"BuildTime":     Build.Time,
		"Os":            "linux",
		"Arch":          hostArch(),
		"KernelVersion": "wslc",
		"Components": []gin.H{
			{
				"Name":    "Engine",
				"Version": engine,
				"Details": gin.H{
					"ApiVersion":    API_VERSION,
					"MinAPIVersion": fmt.Sprintf("%d.%d", API_MAJOR_VERSION, MIN_API_MINOR_VERSION),
					"GoVersion":     runtime.Version(),
					"BuildTime":     Build.Time,
					"Os":            "linux",
					"Arch":          hostArch(),
				},
			},
			{
				"Name":    "wslc-socket",
				"Version": Build.Version,
				"Details": gin.H{
					"GitCommit": Build.Commit,
					"GoVersion": runtime.Version(),
					"BuildTime": Build.Time,
				},
			},
		},
	})
}

func (s *Server) info(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	out, _ := s.WSL.ContainerList("--format", "json")
	containers := 0
	if objs, _ := parseJSONLines(out); objs != nil {
		containers = len(objs)
	}
	imgOut, _ := s.WSL.ImageList("--format", "json")
	images := 0
	if objs, _ := parseJSONLines(imgOut); objs != nil {
		images = len(objs)
	}
	c.JSON(http.StatusOK, gin.H{
		"ID":                "WSLC:SHIM:" + common.Sha256Hex("wslc-shim")[:12],
		"Containers":        containers,
		"ContainersRunning": containers,
		"ContainersPaused":  0,
		"ContainersStopped": 0,
		"Images":            images,
		"Driver":            "wslc",
		"DriverStatus":      []gin.H{},
		"SystemStatus":      []gin.H{},
		"KernelVersion":     "wslc",
		"OperatingSystem":   "WSL Containers",
		"OSType":            "linux",
		"Architecture":      unameArch(hostArch()),
		"NCPU":              runtime.NumCPU(),
		"MemTotal":          0,
		"Name":              "wslc-shim",
		"ServerVersion":     s.engineVersion(),
		"ApiVersion":        API_VERSION,
		"Swarm":             gin.H{"NodeID": "", "LocalNodeState": "inactive"},
		"DockerRootDir":     "/var/lib/wslc",
		"Debug":             false,
		"Warnings":          []string{},
	})
}

func (s *Server) events(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		return
	}

	// wslc events streams one JSON object per line. We translate each
	// line to a Docker event shape and forward.
	// Since the WSLContainer.buildCmd buffers stdout, we exec wslc.exe
	// directly here for streaming.
	cmd := s.WSL.Command("events")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	if err := cmd.Start(); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer cmd.Wait()

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	ctx := c.Request.Context()
	go func() {
		<-ctx.Done()
		_ = cmd.Process.Kill()
	}()
	for scanner.Scan() {
		raw := scanner.Bytes()
		var wslcEvt map[string]any
		if err := json.Unmarshal(raw, &wslcEvt); err != nil {
			continue
		}
		evt := s.translateEvent(wslcEvt)
		b, _ := json.Marshal(evt)
		b = append(b, '\n')
		c.Writer.Write(b)
		flusher.Flush()
	}
}

func (s *Server) translateEvent(in map[string]any) gin.H {
	now := time.Now()
	typ := str(in["Type"])
	if typ == "" {
		typ = "container"
	}
	action := str(in["Action"])
	if action == "" {
		action = "create"
	}
	actorID := str(in["Id"])
	if actorID == "" {
		if actor, ok := in["Actor"].(map[string]any); ok {
			actorID = str(actor["ID"])
		}
	}
	if actorID == "" {
		actorID = str(in["Name"])
	}
	// If the wslc event carries a wslc name, promote it to a synthetic
	// Docker ID (sha256(name)). If it already looks like a 64-char hex
	// Docker ID, leave it alone.
	if !isHexID(actorID) && actorID != "" {
		s.Store.Register(actorID)
		actorID = common.Sha256Hex(actorID)
	}
	ts := str(in["time"])
	if ts == "" {
		ts = strconv.FormatInt(now.Unix(), 10)
	}
	return gin.H{
		"status":   action,
		"id":       actorID,
		"from":     str(in["Image"]),
		"Type":     typ,
		"Action":   action,
		"Actor":    gin.H{"ID": actorID, "Attributes": in["Attributes"]},
		"scope":    "local",
		"time":     ts,
		"timeNano": now.UnixNano(),
	}
}

// systemDf answers GET /system/df in the API's current shape (v1.53 and
// later): one usage block per object type, with the items only when
// verbose is set. `type` limits the answer to the types asked for.
func (s *Server) systemDf(c *gin.Context) {
	writeDefaultHeader(c.Header)
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	types := c.QueryArray("type")
	want := func(t string) bool { return len(types) == 0 || slices.Contains(types, t) }
	verbose := c.Query("verbose") == "1" || c.Query("verbose") == "true"
	resp := gin.H{}

	if want("image") {
		images, _ := s.imageSummaries()
		u := diskUsage{}
		for _, img := range images {
			size, _ := img["Size"].(int64)
			u.add(size, img["Containers"].(int64) > 0)
		}
		resp["ImageUsage"] = u.json(verbose, images)
	}

	if want("container") || want("volume") {
		out, _ := s.WSL.ContainerList("--all", "--size", "--format", "json")
		rows, _ := parseJSONLines(out)

		if want("container") {
			containers := make([]gin.H, 0, len(rows))
			u := diskUsage{}
			for _, row := range rows {
				ctr := normalizeContainerSummary(row)
				rw, rootFs := containerSizes(str(row["Size"]))
				ctr["SizeRw"], ctr["SizeRootFs"] = rw, rootFs
				containers = append(containers, ctr)
				u.add(rw, str(row["State"]) == "running")
			}
			resp["ContainerUsage"] = u.json(verbose, containers)
		}

		if want("volume") {
			refs := s.volumeRefCounts(rows)
			volOut, _ := s.WSL.VolumeList("--format", "json")
			rawVolumes, _ := parseJSONLines(volOut)
			volumes := make([]map[string]any, 0, len(rawVolumes))
			u := diskUsage{}
			for _, raw := range rawVolumes {
				vol := normalizeVolumeObj(raw)
				n := refs[str(vol["Name"])]
				// wslc doesn't report volume sizes; -1 is the API's "unknown".
				vol["UsageData"] = gin.H{"Size": -1, "RefCount": n}
				volumes = append(volumes, vol)
				u.add(0, n > 0)
			}
			resp["VolumeUsage"] = u.json(verbose, volumes)
		}
	}

	if want("build-cache") {
		resp["BuildCacheUsage"] = diskUsage{}.json(verbose, []any{})
	}
	c.JSON(http.StatusOK, resp)
}

// diskUsage accumulates one of /system/df's usage blocks.
type diskUsage struct {
	total, active, size, reclaimable int64
}

func (u *diskUsage) add(size int64, active bool) {
	u.total++
	u.size += size
	if active {
		u.active++
	} else {
		u.reclaimable += size
	}
}

func (u diskUsage) json(verbose bool, items any) gin.H {
	h := gin.H{
		"TotalCount":  u.total,
		"ActiveCount": u.active,
		"TotalSize":   u.size,
		"Reclaimable": u.reclaimable,
	}
	if verbose {
		h["Items"] = items
	}
	return h
}

// containerSizes reads `container ls --size`'s "0B (virtual 1.64GB)": the
// writable layer, and the whole root filesystem.
func containerSizes(s string) (rw, rootFs int64) {
	rwText, virtual, _ := strings.Cut(s, "(virtual")
	rw = parseHumanSize(rwText)
	rootFs = parseHumanSize(strings.TrimSuffix(strings.TrimSpace(virtual), ")"))
	if rootFs == 0 {
		rootFs = rw
	}
	return rw, rootFs
}

// volumeRefCounts counts the containers that mount each volume. The list
// truncates mount names, so they come from one inspect of every container.
func (s *Server) volumeRefCounts(rows []map[string]any) map[string]int {
	refs := map[string]int{}
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		if n := str(row["Names"]); n != "" {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return refs
	}
	out, err := s.WSL.ContainerInspectAll(names...)
	if err != nil {
		return refs
	}
	objs, _ := parseJSONLines(out)
	for _, o := range objs {
		mounts, _ := o["Mounts"].([]any)
		for _, m := range mounts {
			if mm, ok := m.(map[string]any); ok && str(mm["Type"]) == "volume" {
				refs[str(mm["Name"])]++
			}
		}
	}
	return refs
}

func (s *Server) systemPrune(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	parsed, err := parseFilters(c.Query("filters"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	commonFilters, err := buildPruneFilterArgs(parsed, "until", "label", "label!")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	cOut, err := s.WSL.ContainerPrune(append([]string{"--force"}, commonFilters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return
	}
	iOut, err := s.WSL.ImagePrune(append([]string{"--force"}, commonFilters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return
	}
	nOut, err := s.WSL.NetworkPrune(append([]string{"--force"}, commonFilters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return
	}
	volumesDeleted := []string{}
	var volReclaimed int64
	if _, hasUntil := parsed["until"]; !hasUntil {
		vOut, err := s.WSL.VolumePrune(append([]string{"--force"}, commonFilters...)...)
		if err != nil {
			c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
			return
		}
		volumesDeleted = parsePrunedItems(vOut)
		volReclaimed = parseReclaimedSpace(vOut)
	}
	c.JSON(http.StatusOK, gin.H{
		"ContainersDeleted": parsePrunedItems(cOut),
		"ImagesDeleted":     parsePrunedImages(iOut),
		"NetworksDeleted":   parsePrunedItems(nOut),
		"VolumesDeleted":    volumesDeleted,
		"SpaceReclaimed":    parseReclaimedSpace(cOut) + parseReclaimedSpace(iOut) + volReclaimed,
	})
}
