package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
	"github.com/jraylan/wslc-socket/storage"
)

func (s *Server) containersList(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := filterArgs(c.Query("filters"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	opts := append([]string{"--format", "json"}, filters...)
	if c.Query("all") == "1" || c.Query("all") == "true" {
		opts = append(opts, "--all")
	}
	result, err := s.listContainers(opts)
	if err != nil {
		// Inspecting fails as a whole if a container is removed at that moment.
		result, err = s.listContainers(opts)
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, result)
}

func (s *Server) listContainers(opts []string) ([]gin.H, error) {
	out, err := s.WSL.ContainerList(opts...)
	if err != nil {
		return nil, err
	}
	objs, _ := parseJSONLines(out)
	if len(objs) == 0 {
		return []gin.H{}, nil
	}
	names := make([]string, 0, len(objs))
	rows := make(map[string]gin.H, len(objs))
	for _, o := range objs {
		name := str(o["Name"])
		if name == "" {
			name = str(o["Names"])
		}
		if name == "" {
			name = str(o["ID"])
		}
		if name != "" {
			s.Store.Register(name)
		}
		names = append(names, name)
		rows[name] = normalizeContainerSummary(o)
	}
	if err := s.completeSummaries(names, rows); err != nil {
		return nil, err
	}
	result := make([]gin.H, 0, len(rows))
	for _, name := range names {
		if row, ok := rows[name]; ok {
			result = append(result, row)
		}
	}
	return result, nil
}

// completeSummaries adds what `wslc container ls` leaves out or cuts short: the
// mounts, the image ID, labels with a comma in the value and network IDs.
//
// Compose reads them to decide whether a running container still matches its
// service. If something is missing, it recreates the container on each `up`,
// which fails because wslc cannot rename containers. By then the original is
// gone, so an incomplete answer is worse than an error.
func (s *Server) completeSummaries(names []string, rows map[string]gin.H) error {
	out, err := s.WSL.ContainerInspectAll(names...)
	vanished := err != nil && wslcErrorStatus(err.Error()) == http.StatusNotFound
	if err != nil && !vanished {
		return err
	}
	inspected := map[string]map[string]any{}
	objs, _ := parseJSONLines(out)
	for _, o := range objs {
		inspected[strings.TrimPrefix(str(o["Name"]), "/")] = o
	}
	networks := make([]map[string]any, 0, len(rows))
	for name, row := range rows {
		obj, ok := inspected[name]
		if !ok && vanished {
			delete(rows, name) // removed since wslc listed it
			continue
		}
		networks = append(networks, row["NetworkSettings"].(gin.H)["Networks"].(map[string]any))
		if mounts, ok := obj["Mounts"].([]any); ok {
			row["Mounts"] = dockerMounts(mounts, s.getContainerMeta(name))
		}
		if id := str(obj["Image"]); id != "" {
			row["ImageID"] = id
		}
		if config, ok := obj["Config"].(map[string]any); ok && config["Labels"] != nil {
			row["Labels"] = config["Labels"]
		}
	}
	return s.addNetworkIDs(networks...)
}

// containerCreateRequest is the Docker Engine POST /containers/create body.
type containerCreateRequest struct {
	Hostname         string              `json:"Hostname,omitempty"`
	Domainname       string              `json:"Domainname,omitempty"`
	User             string              `json:"User,omitempty"`
	Env              []string            `json:"Env,omitempty"`
	Cmd              []string            `json:"Cmd,omitempty"`
	Entrypoint       []string            `json:"Entrypoint,omitempty"`
	Image            string              `json:"Image"`
	WorkingDir       string              `json:"WorkingDir,omitempty"`
	Labels           map[string]string   `json:"Labels,omitempty"`
	ExposedPorts     map[string]struct{} `json:"ExposedPorts,omitempty"`
	StopSignal       string              `json:"StopSignal,omitempty"`
	Healthcheck      *healthConfig       `json:"Healthcheck,omitempty"`
	HostConfig       *hostConfig         `json:"HostConfig,omitempty"`
	NetworkingConfig *networkingConfig   `json:"NetworkingConfig,omitempty"`
}

type networkingConfig struct {
	EndpointsConfig map[string]*endpointConfig `json:"EndpointsConfig,omitempty"`
}

type endpointConfig struct {
	IPAMConfig *endpointIPAMConfig `json:"IPAMConfig,omitempty"`
	Aliases    []string            `json:"Aliases,omitempty"`
}

type endpointIPAMConfig struct {
	IPv4Address string `json:"IPv4Address,omitempty"`
}

type healthConfig struct {
	Test        []string `json:"Test,omitempty"`
	Interval    int64    `json:"Interval,omitempty"`
	Timeout     int64    `json:"Timeout,omitempty"`
	StartPeriod int64    `json:"StartPeriod,omitempty"`
	Retries     int      `json:"Retries,omitempty"`
}

type hostConfig struct {
	Binds           []string                 `json:"Binds,omitempty"`
	ContainerIDFile string                   `json:"ContainerIDFile,omitempty"`
	Memory          int64                    `json:"Memory,omitempty"`
	MemorySwap      int64                    `json:"MemorySwap,omitempty"`
	NanoCpus        int64                    `json:"NanoCpus,omitempty"`
	NetworkMode     string                   `json:"NetworkMode,omitempty"`
	PidMode         string                   `json:"PidMode,omitempty"`
	PortBindings    map[string][]portBinding `json:"PortBindings,omitempty"`
	PublishAllPorts bool                     `json:"PublishAllPorts,omitempty"`
	ReadonlyRootfs  bool                     `json:"ReadonlyRootfs,omitempty"`
	RestartPolicy   restartPolicy            `json:"RestartPolicy,omitempty"`
	AutoRemove      bool                     `json:"AutoRemove,omitempty"`
	Privileged      bool                     `json:"Privileged,omitempty"`
	CapAdd          []string                 `json:"CapAdd,omitempty"`
	CapDrop         []string                 `json:"CapDrop,omitempty"`
	Mounts          []mountSpec              `json:"Mounts,omitempty"`
	Tmpfs           map[string]string        `json:"Tmpfs,omitempty"`
}

type portBinding struct {
	HostIP   string `json:"HostIp,omitempty"`
	HostPort string `json:"HostPort,omitempty"`
}

type restartPolicy struct {
	Name              string `json:"Name,omitempty"`
	MaximumRetryCount int    `json:"MaximumRetryCount,omitempty"`
}

type mountSpec struct {
	Type     string `json:"Type,omitempty"`
	Source   string `json:"Source,omitempty"`
	Target   string `json:"Target,omitempty"`
	ReadOnly bool   `json:"ReadOnly,omitempty"`
}

// parseBind splits a Docker bind ("source:target[:mode]") into its parts.
// A Windows drive letter at the start of the source ("C:\data" or "C:/data")
// stays with the source instead of being taken as the first separator.
func parseBind(b string) (src, dst, mode string, ok bool) {
	b = strings.TrimSpace(b)
	drive := ""
	if len(b) >= 3 && b[1] == ':' && (b[2] == '\\' || b[2] == '/') &&
		((b[0] >= 'a' && b[0] <= 'z') || (b[0] >= 'A' && b[0] <= 'Z')) {
		drive, b = b[:2], b[2:]
	}
	parts := strings.SplitN(b, ":", 3)
	if len(parts) < 2 {
		return "", "", "", false
	}
	src = strings.TrimSpace(drive + parts[0])
	dst = strings.TrimSpace(parts[1])
	if len(parts) == 3 {
		mode = strings.TrimSpace(parts[2])
	}
	if src == "" || dst == "" {
		return "", "", "", false
	}
	return src, dst, mode, true
}

// formatPublishArg builds a `wslc container create --publish` argument from a
// Docker PortBindings entry. wslc rejects a leading colon like ":80" when no
// host port is set, so ephemeral ports are passed as "<port>" or "<ip>::<port>".
func formatPublishArg(containerPort string, pb portBinding) string {
	port, proto, _ := strings.Cut(strings.TrimSpace(containerPort), "/")
	target := port
	if proto != "" && proto != "tcp" {
		target = port + "/" + proto
	}
	hostIP := strings.TrimSpace(pb.HostIP)
	if strings.Contains(hostIP, ":") && !(strings.HasPrefix(hostIP, "[") && strings.HasSuffix(hostIP, "]")) {
		hostIP = "[" + hostIP + "]"
	}
	hostPort := strings.TrimSpace(pb.HostPort)
	if hostPort == "0" {
		hostPort = ""
	}
	switch {
	case hostIP != "" && hostPort != "":
		return hostIP + ":" + hostPort + ":" + target
	case hostIP != "":
		return hostIP + "::" + target
	case hostPort != "":
		return hostPort + ":" + target
	default:
		return target
	}
}

func hasPortBinding(bindings map[string][]portBinding, port string) bool {
	if _, ok := bindings[port]; ok {
		return true
	}
	if !strings.Contains(port, "/") {
		_, ok := bindings[port+"/tcp"]
		return ok
	}
	if base, ok := strings.CutSuffix(port, "/tcp"); ok {
		_, found := bindings[base]
		return found
	}
	return false
}

// buildCreateArgs translates a Docker container create request into wslc
// container create flags.
func buildCreateArgs(req *containerCreateRequest) (opts []string, cmdArgs []string) {
	if req.Hostname != "" {
		opts = append(opts, "--hostname", req.Hostname)
	}
	if req.User != "" {
		opts = append(opts, "--user", req.User)
	}
	for _, e := range req.Env {
		opts = append(opts, "--env", e)
	}
	if req.WorkingDir != "" {
		opts = append(opts, "--workdir", req.WorkingDir)
	}
	if len(req.Entrypoint) > 0 {
		opts = append(opts, "--entrypoint", req.Entrypoint[0])
		if len(req.Entrypoint) > 1 {
			cmdArgs = append(cmdArgs, req.Entrypoint[1:]...)
		}
	}
	if req.StopSignal != "" {
		opts = append(opts, "--stop-signal", req.StopSignal)
	}
	for k, v := range req.Labels {
		opts = append(opts, "--label", k+"="+v)
	}
	if req.Healthcheck != nil {
		hc := req.Healthcheck
		if len(hc.Test) > 0 {
			switch hc.Test[0] {
			case "NONE":
				opts = append(opts, "--no-healthcheck")
			case "CMD-SHELL":
				if len(hc.Test) > 1 {
					opts = append(opts, "--health-cmd", hc.Test[1])
				}
			case "CMD":
				if len(hc.Test) > 1 {
					opts = append(opts, "--health-cmd", shellJoin(hc.Test[1:]))
				}
			default:
				opts = append(opts, "--health-cmd", strings.Join(hc.Test, " "))
			}
		}
		if hc.Interval > 0 {
			opts = append(opts, "--health-interval", time.Duration(hc.Interval).String())
		}
		if hc.Timeout > 0 {
			opts = append(opts, "--health-timeout", time.Duration(hc.Timeout).String())
		}
		if hc.StartPeriod > 0 {
			opts = append(opts, "--health-start-period", time.Duration(hc.StartPeriod).String())
		}
		if hc.Retries > 0 {
			opts = append(opts, "--health-retries", strconv.Itoa(hc.Retries))
		}
	}
	if req.HostConfig != nil {
		hc := req.HostConfig
		for _, b := range hc.Binds {
			src, dst, mode, ok := parseBind(b)
			if !ok || src == "/var/run/docker.sock" || strings.HasSuffix(src, ".sock") {
				continue
			}
			mountType := "volume"
			if strings.ContainsAny(src, "/\\") || (len(src) >= 2 && src[1] == ':') {
				mountType = "bind"
			}
			readOnly := slices.Contains(strings.Split(mode, ","), "ro")
			opts = append(opts, "--mount", mountArg(mountType, src, dst, readOnly))
		}
		for _, m := range hc.Mounts {
			if m.Type == "bind" && (m.Source == "/var/run/docker.sock" || strings.HasSuffix(m.Source, ".sock")) {
				continue
			}
			opts = append(opts, "--mount", mountArg(m.Type, m.Source, m.Target, m.ReadOnly))
		}
		if len(hc.PortBindings) > 0 {
			ports := make([]string, 0, len(hc.PortBindings))
			for p := range hc.PortBindings {
				ports = append(ports, p)
			}
			sort.Strings(ports)
			for _, containerPort := range ports {
				bindings := hc.PortBindings[containerPort]
				if len(bindings) == 0 {
					opts = append(opts, "--publish", formatPublishArg(containerPort, portBinding{}))
					continue
				}
				for _, pb := range bindings {
					opts = append(opts, "--publish", formatPublishArg(containerPort, pb))
				}
			}
		}
		if hc.PublishAllPorts {
			if len(req.ExposedPorts) > 0 {
				exposed := make([]string, 0, len(req.ExposedPorts))
				for p := range req.ExposedPorts {
					if !hasPortBinding(hc.PortBindings, p) {
						exposed = append(exposed, p)
					}
				}
				sort.Strings(exposed)
				for _, p := range exposed {
					opts = append(opts, "--publish", formatPublishArg(p, portBinding{}))
				}
			}
			opts = append(opts, "--publish-all")
		}
		if hc.Memory > 0 {
			opts = append(opts, "--memory", strconv.FormatInt(hc.Memory, 10))
		}
		if hc.NanoCpus > 0 {
			opts = append(opts, "--cpus", strconv.FormatFloat(float64(hc.NanoCpus)/1e9, 'f', -1, 64))
		}
		if len(hc.Tmpfs) > 0 {
			paths := make([]string, 0, len(hc.Tmpfs))
			for p := range hc.Tmpfs {
				paths = append(paths, p)
			}
			sort.Strings(paths)
			for _, p := range paths {
				val := strings.TrimSpace(hc.Tmpfs[p])
				if val != "" {
					opts = append(opts, "--tmpfs", p+":"+val)
				} else {
					opts = append(opts, "--tmpfs", p)
				}
			}
		}
		if hc.NetworkMode != "" && hc.NetworkMode != "default" && hc.NetworkMode != "host" {
			opts = append(opts, "--network", hc.NetworkMode)
		}
		if hc.RestartPolicy.Name != "" {
			r := hc.RestartPolicy.Name
			switch {
			case r == "unless-stopped":
				r = "always"
			case hc.RestartPolicy.MaximumRetryCount > 0 && r == "on-failure":
				r = fmt.Sprintf("on-failure:%d", hc.RestartPolicy.MaximumRetryCount)
			}
			opts = append(opts, "--restart", r)
		}
		// AutoRemove is handled in wslc-socket after exit and active attach
		// streams finish so short-lived `docker run --rm` containers do not
		// disappear before `wslc container logs --follow` reads their output.
		// The label lets a restarted server find them again.
		if hc.AutoRemove {
			opts = append(opts, "--label", autoRemoveLabel+"=true")
		}
		if hc.Privileged {
			slog.Debug("wslc container create has no --privileged; ignoring", "image", req.Image)
		}
		if hc.ReadonlyRootfs {
			slog.Debug("wslc container create has no --read-only; ignoring", "image", req.Image)
		}
		if hc.MemorySwap != 0 {
			slog.Debug("wslc container create has no --memory-swap; ignoring", "image", req.Image)
		}
		if hc.PidMode != "" {
			slog.Debug("wslc container create has no --pid; ignoring", "image", req.Image, "pidMode", hc.PidMode)
		}
		for _, c := range hc.CapAdd {
			opts = append(opts, "--cap-add", c)
		}
		for _, c := range hc.CapDrop {
			opts = append(opts, "--cap-drop", c)
		}
	}
	primary, _ := requestedNetworks(req)
	if primary != "" && !slices.Contains(opts, "--network") {
		opts = append(opts, "--network", primary)
	}
	if req.NetworkingConfig != nil {
		if primary == "" {
			primary = "default"
		}
		opts = append(opts, endpointOpts(req.NetworkingConfig.EndpointsConfig[primary])...)
	}
	cmdArgs = append(cmdArgs, req.Cmd...)
	return opts, cmdArgs
}

// requestedNetworks returns the network to create the container with and those
// to connect it to before it starts. `wslc container create` takes several
// networks, but then refuses aliases, which Compose sets on each of them.
func requestedNetworks(req *containerCreateRequest) (primary string, others []string) {
	builtin := func(name string) bool { return name == "" || name == "default" || name == "host" }
	if req.HostConfig != nil && !builtin(req.HostConfig.NetworkMode) {
		primary = req.HostConfig.NetworkMode
	}
	if req.NetworkingConfig == nil {
		return primary, nil
	}
	for _, name := range slices.Sorted(maps.Keys(req.NetworkingConfig.EndpointsConfig)) {
		switch {
		case builtin(name) || name == primary:
		case primary == "":
			primary = name
		default:
			others = append(others, name)
		}
	}
	return primary, others
}

// endpointOpts are the flags that `container create` and `network connect`
// share.
func endpointOpts(ep *endpointConfig) []string {
	if ep == nil {
		return nil
	}
	var opts []string
	for _, alias := range ep.Aliases {
		if alias != "" {
			opts = append(opts, "--network-alias", alias)
		}
	}
	if ep.IPAMConfig != nil && ep.IPAMConfig.IPv4Address != "" {
		opts = append(opts, "--ip", ep.IPAMConfig.IPv4Address)
	}
	return opts
}

func (s *Server) containersCreate(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	var req containerCreateRequest
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	if req.Image == "" {
		c.JSON(http.StatusBadRequest, gin.H{"message": "Image must not be empty"})
		return
	}
	if rejectOptionNames(c, req.Image) {
		return
	}
	name := c.Query("name")
	if name == "" {
		name = randomContainerName()
	}
	_, others := requestedNetworks(&req)
	if len(others) > 0 && rejectOptionNames(c, append(others, name)...) {
		return
	}
	opts, cmdArgs := buildCreateArgs(&req)
	if _, err := s.WSL.ContainerCreate(name, req.Image, cmdArgs, opts...); err != nil {
		c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
		return
	}
	for _, network := range others {
		if _, err := s.WSL.NetworkConnect(network, name, endpointOpts(req.NetworkingConfig.EndpointsConfig[network])...); err != nil {
			// Docker creates the container with all its networks or not at all.
			if _, rmErr := s.WSL.ContainerRemove(name, true, "--volumes"); rmErr != nil {
				slog.Warn("container left behind after a failed create", "name", name, "err", rmErr)
			}
			c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
			return
		}
	}
	id := s.Store.Register(name)
	s.setContainerMeta(name, req.HostConfig)
	c.JSON(http.StatusCreated, gin.H{
		"Id":       id,
		"Warnings": []string{},
	})
}

func (s *Server) containerInspect(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	id := c.Param("id")
	name := s.lookupContainerName(id)
	var opts []string
	if c.Query("size") == "1" || c.Query("size") == "true" {
		opts = append(opts, "--size")
	}
	out, err := s.WSL.ContainerInspect(name, opts...)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}
	obj, err := parseJSON(out)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	metaKey := strings.TrimPrefix(str(obj["Name"]), "/")
	if metaKey == "" {
		metaKey = name
	}
	meta := s.getContainerMeta(metaKey)
	// Advertise the same synthetic ID as list/create (sha256 of the wslc
	// name), whether the client asked by name or by ID.
	obj["Id"] = s.Store.Register(metaKey)
	if obj["Name"] == nil {
		obj["Name"] = "/" + name
	}
	if obj["Driver"] == nil {
		obj["Driver"] = "wslc"
	}
	if obj["Platform"] == nil {
		obj["Platform"] = "linux"
	}
	// wslc container inspect places port bindings under top-level "Ports"
	// instead of "NetworkSettings.Ports", where Docker clients read them.
	if ports, ok := obj["Ports"]; ok && ports != nil {
		ns, _ := obj["NetworkSettings"].(map[string]any)
		if ns == nil {
			ns = map[string]any{}
			obj["NetworkSettings"] = ns
		}
		if ns["Ports"] == nil {
			ns["Ports"] = ports
		}
	}
	if ns, ok := obj["NetworkSettings"].(map[string]any); ok {
		if networks, ok := ns["Networks"].(map[string]any); ok {
			if err := s.addNetworkIDs(networks); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
				return
			}
		}
	}
	normalizeContainerInspect(obj, meta)
	c.JSON(http.StatusOK, obj)
}

// normalizeContainerInspect fills Docker-API fields that wslc container inspect
// omits so strongly typed clients (e.g. docker-java) do not see JSON null for
// non-nullable booleans or integers. Existing values from wslc are preserved.
func normalizeContainerInspect(obj map[string]any, meta containerMeta) {
	setDefault(obj, "RestartCount", 0)
	state, _ := obj["State"].(map[string]any)
	if state == nil {
		state = map[string]any{}
		obj["State"] = state
	}
	status := strings.ToLower(str(state["Status"]))
	setDefault(state, "Running", status == "running")
	setDefault(state, "Paused", status == "paused")
	setDefault(state, "Restarting", status == "restarting")
	setDefault(state, "OOMKilled", false)
	setDefault(state, "Dead", status == "dead")
	setDefault(state, "Pid", 0)
	setDefault(state, "ExitCode", 0)
	setDefault(state, "Error", "")

	hc, _ := obj["HostConfig"].(map[string]any)
	if hc == nil {
		hc = map[string]any{}
		obj["HostConfig"] = hc
	}
	setDefault(hc, "ReadonlyRootfs", false)
	setDefault(hc, "Memory", 0)
	setDefault(hc, "MemorySwap", 0)
	setDefault(hc, "PidMode", "")
	setDefault(hc, "Privileged", false)
	setDefault(hc, "AutoRemove", meta.autoRemove)
	setDefault(hc, "PublishAllPorts", meta.publishAllPorts)
	if hc["Tmpfs"] == nil && len(meta.tmpfs) > 0 {
		hc["Tmpfs"] = meta.tmpfs
	}

	if mounts, ok := obj["Mounts"].([]any); ok {
		obj["Mounts"] = dockerMounts(mounts, meta)
	}
}

// dockerMounts turns the mounts of `wslc container inspect` into those of the
// Docker API.
func dockerMounts(mounts []any, meta containerMeta) []any {
	filtered := make([]any, 0, len(mounts))
	for _, item := range mounts {
		m, ok := item.(map[string]any)
		if !ok {
			filtered = append(filtered, item)
			continue
		}
		// dockerd exposes --tmpfs entries under HostConfig.Tmpfs rather than Mounts.
		if str(m["Type"]) == "tmpfs" && len(meta.tmpfs) > 0 {
			if _, fromTmpfs := meta.tmpfs[str(m["Destination"])]; fromTmpfs {
				continue
			}
		}
		if m["RW"] == nil && m["ReadWrite"] != nil {
			m["RW"] = m["ReadWrite"]
		}
		filtered = append(filtered, m)
	}
	return filtered
}

func setDefault(m map[string]any, key string, val any) {
	if m[key] == nil {
		m[key] = val
	}
}

type containerMeta struct {
	autoRemove      bool
	publishAllPorts bool
	tmpfs           map[string]string
	attaching       int
	attachDone      chan struct{}
	watching        bool // a removeOnExit goroutine is following it
}

func (s *Server) setContainerMeta(name string, hc *hostConfig) {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	m := &containerMeta{}
	if hc != nil {
		m.autoRemove = hc.AutoRemove
		m.publishAllPorts = hc.PublishAllPorts
		m.tmpfs = maps.Clone(hc.Tmpfs)
	}
	if s.meta == nil {
		s.meta = map[string]*containerMeta{}
	}
	s.meta[name] = m
}

func (s *Server) getContainerMeta(name string) containerMeta {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	m := s.meta[name]
	if m == nil {
		return containerMeta{}
	}
	return containerMeta{
		autoRemove:      m.autoRemove,
		publishAllPorts: m.publishAllPorts,
		tmpfs:           maps.Clone(m.tmpfs),
	}
}

func (s *Server) forgetContainer(name string) {
	name = strings.TrimPrefix(strings.TrimSpace(name), "/")
	if name == "" {
		return
	}
	s.startMu.Lock()
	delete(s.meta, name)
	s.startMu.Unlock()
	s.Store.Forget(common.Sha256Hex(name))
}

func (s *Server) beginAttach(name string) func() {
	s.startMu.Lock()
	m := s.meta[name]
	if m != nil {
		m.attaching++
		if m.attachDone == nil {
			m.attachDone = make(chan struct{})
		}
	}
	s.startMu.Unlock()
	if m == nil {
		return func() {}
	}
	return func() {
		s.startMu.Lock()
		m.attaching--
		if m.attaching == 0 && m.attachDone != nil {
			close(m.attachDone)
			m.attachDone = nil
		}
		s.startMu.Unlock()
	}
}

func (s *Server) waitAttachDone(ctx context.Context, m *containerMeta) bool {
	for {
		s.startMu.Lock()
		ch := m.attachDone
		s.startMu.Unlock()
		if ch == nil {
			return true
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return false
		}
	}
}

func (s *Server) watchStart(name string) (<-chan bool, func()) {
	ch := make(chan bool, 1)
	s.startMu.Lock()
	if s.startWait == nil {
		s.startWait = map[string][]chan bool{}
	}
	s.startWait[name] = append(s.startWait[name], ch)
	s.startMu.Unlock()
	return ch, func() {
		s.startMu.Lock()
		defer s.startMu.Unlock()
		list := s.startWait[name]
		for i, w := range list {
			if w == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(s.startWait, name)
		} else {
			s.startWait[name] = list
		}
	}
}

func (s *Server) notifyStart(name string, ok bool) {
	s.startMu.Lock()
	waiters := slices.Clone(s.startWait[name])
	s.startMu.Unlock()
	for _, ch := range waiters {
		select {
		case ch <- ok:
		default:
		}
	}
}

func (s *Server) containerStart(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	_, err := s.WSL.ContainerStart(name)
	s.startMu.Lock()
	m := s.meta[name]
	s.startMu.Unlock()
	autoRm := m != nil && m.autoRemove
	s.notifyStart(name, err == nil)
	if err != nil {
		// Mirror dockerd: an AutoRemove (--rm) container that fails to start
		// is removed immediately so `docker run --rm` (waiting on condition=removed)
		// unblocks and prints the runtime error instead of hanging in "created".
		// Without --force, so that a container which is up after all survives.
		if autoRm {
			if _, rmErr := s.WSL.ContainerRemove(name, false, "--volumes"); rmErr != nil {
				slog.Debug("could not remove a --rm container that failed to start", "container", name, "err", rmErr)
			} else {
				s.forgetContainer(name)
			}
		}
		c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
		return
	}
	if autoRm {
		s.watchAutoRemove(name, m)
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) containerStop(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	opts := []string{}
	if t := c.Query("t"); t != "" {
		opts = append(opts, "--time", t)
	}
	if _, err := s.WSL.ContainerStop(name, opts...); err != nil {
		c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) containerRestart(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	if _, err := s.WSL.ContainerRestart(name); err != nil {
		c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
		return
	}
	// A restart also starts a container that wasn't running.
	s.startMu.Lock()
	m := s.meta[name]
	s.startMu.Unlock()
	if m != nil && m.autoRemove {
		s.watchAutoRemove(name, m)
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) containerKill(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	signal := c.Query("signal")
	if _, err := s.WSL.ContainerKill(name, signal); err != nil {
		c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) containerPause(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	if _, err := s.WSL.ContainerPause(name); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) containerUnpause(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	if _, err := s.WSL.ContainerUnpause(name); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

var waitPollInterval = 200 * time.Millisecond

func matchesContainerEvent(actorID, actorName, containerID, containerName string) bool {
	if containerID != "" {
		return actorID == containerID
	}
	return actorName == containerName || actorID == containerName
}

func eventSince(state, obj map[string]any) time.Time {
	for _, raw := range []string{str(state["StartedAt"]), str(obj["Created"])} {
		if t, err := time.Parse(time.RFC3339Nano, raw); err == nil && t.Year() > 1 {
			return t
		}
	}
	return time.Now().Add(-time.Second)
}

func (s *Server) containerWait(c *gin.Context) {
	writeDefaultHeader(c.Header)
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	condition := c.Query("condition")
	if condition == "" {
		condition = "not-running"
	}
	switch condition {
	case "not-running", "next-exit", "removed":
	default:
		c.JSON(http.StatusBadRequest, gin.H{"message": "Invalid wait condition: " + condition})
		return
	}

	name := s.lookupContainerName(c.Param("id"))
	out, err := s.WSL.ContainerInspect(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}

	obj, _ := parseJSON(out)
	state, _ := obj["State"].(map[string]any)
	running, _ := state["Running"].(bool)
	status := strings.ToLower(str(state["Status"]))
	exitCode := 0
	if v, ok := state["ExitCode"].(float64); ok {
		exitCode = int(v)
	}
	containerID := str(obj["Id"])
	containerName := strings.TrimPrefix(str(obj["Name"]), "/")
	if containerName == "" {
		containerName = name
	}

	done := func(code int) {
		_ = json.NewEncoder(c.Writer).Encode(gin.H{"StatusCode": code, "Error": nil})
		c.Writer.Flush()
	}
	sendHeaders := func() {
		// Like dockerd, send the headers as soon as the container is known:
		// the Docker client blocks in ContainerWait until they arrive and
		// only then starts the container (docker run).
		c.Header("Content-Type", "application/json")
		c.Writer.WriteHeader(http.StatusOK)
		c.Writer.WriteHeaderNow()
		c.Writer.Flush()
	}

	if (condition == "not-running" && !running) ||
		(condition == "next-exit" && !running && (status == "exited" || status == "dead")) {
		sendHeaders()
		done(exitCode)
		return
	}

	// Subscribe to native container events before flushing headers so an
	// auto-removed (--rm) container's die event (carrying exitCode) is never
	// lost between inspect polls.
	code, hasCode, destroyed, started, errMsg := s.waitContainerEvents(
		c.Request.Context(), containerID, containerName, eventSince(state, obj), condition == "removed", sendHeaders,
	)
	if !started {
		c.JSON(http.StatusInternalServerError, gin.H{"message": errMsg})
		return
	}
	if c.Request.Context().Err() != nil {
		return
	}
	if errMsg != "" {
		_ = json.NewEncoder(c.Writer).Encode(gin.H{"StatusCode": 0, "Error": gin.H{"Message": errMsg}})
		c.Writer.Flush()
		return
	}
	if hasCode {
		exitCode = code
	}
	if destroyed {
		s.forgetContainer(containerName)
	}
	done(exitCode)
}

// waitContainerEvents streams native container events from since until die
// (when waitRemoved is false) or destroy (when waitRemoved is true).
func (s *Server) waitContainerEvents(ctx context.Context, containerID, containerName string, since time.Time, waitRemoved bool, onReady func()) (exitCode int, hasCode, destroyed, started bool, errMsg string) {
	eventTarget := containerName
	if containerID != "" {
		eventTarget = containerID
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := s.WSL.CommandContext(waitCtx, "events", "--format", "json",
		"--since", strconv.FormatInt(since.Unix(), 10),
		"--filter", "type=container",
		"--filter", "container="+eventTarget)
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, false, false, false, err.Error()
	}
	if err := cmd.Start(); err != nil {
		return 0, false, false, false, err.Error()
	}
	waited := false
	defer func() {
		cancel()
		if !waited {
			_ = cmd.Wait()
		}
	}()
	started = true
	if onReady != nil {
		onReady()
	}

	sinceNano := since.UnixNano()
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		var evt struct {
			Action   string `json:"Action"`
			TimeNano int64  `json:"timeNano"`
			Actor    struct {
				ID         string            `json:"ID"`
				Attributes map[string]string `json:"Attributes"`
			} `json:"Actor"`
		}
		if json.Unmarshal(scanner.Bytes(), &evt) != nil {
			continue
		}
		if !matchesContainerEvent(evt.Actor.ID, evt.Actor.Attributes["name"], containerID, containerName) {
			continue
		}
		if evt.TimeNano < sinceNano {
			continue
		}
		switch evt.Action {
		case "die":
			if code, perr := strconv.Atoi(evt.Actor.Attributes["exitCode"]); perr == nil {
				exitCode, hasCode = code, true
			}
			if !waitRemoved {
				return exitCode, hasCode, false, true, ""
			}
		case "destroy":
			return exitCode, hasCode, true, true, ""
		}
	}
	scanErr := scanner.Err()
	if scanErr != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	waited = true
	if ctx.Err() != nil {
		return exitCode, hasCode, false, true, ""
	}
	msg := "event stream ended before container exited"
	if detail := strings.TrimSpace(errBuf.String()); detail != "" {
		msg = detail
	} else if scanErr != nil {
		msg = scanErr.Error()
	} else if waitErr != nil {
		msg = waitErr.Error()
	}
	return exitCode, hasCode, false, true, msg
}

func (s *Server) containerRename(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	// wslc (3.0.5) has no `container rename`.
	c.JSON(http.StatusNotImplemented, gin.H{"message": ERROR_RENAME_UNSUPPORTED})
}

func isTruthy(v string) bool {
	return v == "1" || strings.EqualFold(v, "true")
}

func (s *Server) containerLogs(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	wantStdout, wantStderr := isTruthy(c.Query("stdout")), isTruthy(c.Query("stderr"))
	if !wantStdout && !wantStderr {
		c.JSON(http.StatusBadRequest, gin.H{"message": "You must choose at least one stream"})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	if _, err := s.WSL.ContainerInspect(name); err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}
	args := []string{"container", "logs"}
	if isTruthy(c.Query("follow")) {
		args = append(args, "--follow")
	}
	if t := c.Query("since"); t != "" {
		args = append(args, "--since", t)
	}
	if t := c.Query("until"); t != "" {
		args = append(args, "--until", t)
	}
	if t := c.Query("tail"); t != "" && t != "all" {
		args = append(args, "--tail", t)
	}
	if isTruthy(c.Query("timestamps")) {
		args = append(args, "--timestamps")
	}
	if isTruthy(c.Query("details")) {
		args = append(args, "--details")
	}
	args = append(args, name)

	cmd := s.WSL.CommandContext(c.Request.Context(), args...)
	flusher, _ := c.Writer.(http.Flusher)
	var mu sync.Mutex
	if wantStdout {
		cmd.Stdout = stdFrameWriter{mu: &mu, w: c.Writer, stream: 1, flusher: flusher}
	}
	if wantStderr {
		cmd.Stderr = stdFrameWriter{mu: &mu, w: c.Writer, stream: 2, flusher: flusher}
	}
	// wslc reports its own failures on stderr as well, so keep the end of it
	// when the client didn't ask for that stream.
	var errTail tailBuffer
	if !wantStderr {
		cmd.Stderr = &errTail
	}

	// Hold mu across cmd.Start and header flush so early output from the child
	// process cannot race ahead of setting Content-Type and HTTP 200.
	mu.Lock()
	if err := cmd.Start(); err != nil {
		mu.Unlock()
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Header("Content-Type", multiplexedStream)
	c.Status(http.StatusOK)
	c.Writer.WriteHeaderNow()
	if flusher != nil {
		flusher.Flush()
	}
	mu.Unlock()

	if err := cmd.Wait(); err != nil && c.Request.Context().Err() == nil {
		slog.Debug("logs ended", "container", name, "err", err)
		if !wantStderr {
			// The 200 is long gone. Like dockerd, report the failure as a
			// stderr frame instead of ending as if the log were complete.
			msg := fmt.Sprintf("Error grabbing logs: %v: %s\n", err, errTail.String())
			_, _ = stdFrameWriter{mu: &mu, w: c.Writer, stream: 2, flusher: flusher}.Write([]byte(msg))
		}
	}
}

func (s *Server) containerStats(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	stream := c.Query("stream") != "0" && c.Query("stream") != "false"
	if !stream {
		c.JSON(http.StatusOK, s.synthesizeStats(name))
		return
	}
	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	flusher, _ := c.Writer.(http.Flusher)
	// Loop until client disconnects, emitting a stats frame per second.
	ctx := c.Request.Context()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b, _ := json.Marshal(s.synthesizeStats(name))
			b = append(b, '\n')
			c.Writer.Write(b)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (s *Server) synthesizeStats(name string) gin.H {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return gin.H{
		"read":          now,
		"preread":       now,
		"pids_stats":    gin.H{"current": 0},
		"blkio_stats":   gin.H{},
		"num_procs":     0,
		"storage_stats": gin.H{},
		"cpu_stats": gin.H{
			"cpu_usage":        gin.H{"total_usage": 0, "percpu_usage": []int64{}},
			"system_cpu_usage": 0,
			"online_cpus":      runtime.NumCPU(),
			"throttling_data":  gin.H{},
		},
		"precpu_stats": gin.H{
			"cpu_usage":       gin.H{"total_usage": 0},
			"throttling_data": gin.H{},
		},
		"memory_stats": gin.H{"usage": 0, "max_usage": 0, "limit": 0, "stats": gin.H{}},
		"name":         "/" + name,
		"id":           common.Sha256Hex(name),
		"networks":     gin.H{},
	}
}

func (s *Server) containerChanges(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	out, err := s.WSL.ContainerDiff(name)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	objs, _ := parseJSONLines(out)
	if objs == nil {
		c.JSON(http.StatusOK, []any{})
		return
	}
	c.JSON(http.StatusOK, objs)
}

func (s *Server) containerExport(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	out, err := s.WSL.ContainerExport(name)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Header("Content-Type", "application/x-tar")
	c.Status(http.StatusOK)
	c.Writer.WriteString(out)
}

func (s *Server) containerTop(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	psArgs := c.Query("ps_args")
	if psArgs == "" {
		psArgs = "-ef"
	}
	psCmd := append([]string{"ps"}, strings.Fields(psArgs)...)
	startOut, err := s.WSL.ContainerExec(name, psCmd)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	lines := strings.Split(strings.TrimSpace(startOut), "\n")
	if len(lines) == 0 {
		c.JSON(http.StatusOK, gin.H{
			"Titles":    []string{},
			"Processes": [][]string{},
		})
		return
	}
	titles := strings.Fields(lines[0])
	procs := make([][]string, 0, len(lines)-1)
	for _, l := range lines[1:] {
		if strings.TrimSpace(l) == "" {
			continue
		}
		procs = append(procs, strings.Fields(l))
	}
	c.JSON(http.StatusOK, gin.H{
		"Titles":    titles,
		"Processes": procs,
	})
}

func (s *Server) containerExec(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	var req struct {
		Cmd          []string `json:"Cmd,omitempty"`
		User         string   `json:"User,omitempty"`
		Privileged   bool     `json:"Privileged,omitempty"`
		Tty          bool     `json:"Tty,omitempty"`
		AttachStdin  bool     `json:"AttachStdin,omitempty"`
		AttachStdout bool     `json:"AttachStdout,omitempty"`
		AttachStderr bool     `json:"AttachStderr,omitempty"`
		Detach       bool     `json:"Detach,omitempty"`
		WorkingDir   string   `json:"WorkingDir,omitempty"`
		Env          []string `json:"Env,omitempty"`
	}
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	if len(req.Cmd) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"message": "No exec command specified"})
		return
	}
	// wslc has no exec instances; keep the request and run it on start.
	execID := s.Store.RegisterExec(storage.ExecConfig{
		Container:    name,
		Cmd:          req.Cmd,
		User:         req.User,
		WorkingDir:   req.WorkingDir,
		Env:          req.Env,
		Tty:          req.Tty,
		AttachStdin:  req.AttachStdin,
		AttachStdout: req.AttachStdout,
		AttachStderr: req.AttachStderr,
		Privileged:   req.Privileged,
	})
	c.JSON(http.StatusCreated, gin.H{"Id": execID})
}

func (s *Server) containerAttach(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	conn, bufrw, err := hijack(c)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	var mu sync.Mutex
	connClosed := false
	defer func() {
		mu.Lock()
		connClosed = true
		_ = conn.Close()
		mu.Unlock()
	}()

	// Register before sending 101 so a fast containerStart failure or immediate
	// auto-remove triggered by docker run after the attach header cannot race.
	startCh, stopWatch := s.watchStart(name)
	defer stopWatch()
	endAttach := s.beginAttach(name)
	defer endAttach()

	// Containers are created without a TTY (create never passes --tty), so
	// the Docker client demultiplexes the stream; raw bytes make it fail with
	// "unrecognized stream". Frame stdout and stderr like exec does.
	writeHijackHeader(c, bufrw, multiplexedStream)

	wantStdin := isTruthy(c.Query("stdin"))
	wantStdout, wantStderr := isTruthy(c.Query("stdout")), isTruthy(c.Query("stderr"))

	attachCtx, cancelAttach := context.WithCancel(context.Background())
	defer cancelAttach()

	// Spawn `wslc container attach NAME` and pipe conn <-> process.
	waited, started := s.awaitStart(attachCtx, name, startCh)
	if !started {
		closeWrite(conn)
		return
	}
	cmd := s.WSL.CommandContext(attachCtx, "container", "attach", name)
	if waited {
		// wslc attaches only to running containers, but docker run attaches
		// before it starts the container. Follow the logs from the beginning
		// instead, so a short-lived container loses no output (no stdin).
		cmd = s.WSL.CommandContext(attachCtx, "container", "logs", "--follow", name)
	}
	if wantStdout {
		cmd.Stdout = stdFrameWriter{mu: &mu, w: conn, stream: 1}
	}
	if wantStderr {
		cmd.Stderr = stdFrameWriter{mu: &mu, w: conn, stream: 2}
	}

	// Feed stdin from our own goroutine instead of cmd.Stdin: exec.Cmd waits
	// for its stdin copier, so a client that never closes its write side
	// (such as `docker run --rm`) would hang after the process exits.
	// On a broken connection or a Windows named pipe disconnect after EOF,
	// cancel the child so silent containers do not leak wslc processes.
	var stdinPipe io.WriteCloser
	if !waited && wantStdin {
		if p, err := cmd.StdinPipe(); err == nil {
			stdinPipe = p
		}
	}
	if err := cmd.Start(); err != nil {
		slog.Debug("attach start failed", "container", name, "err", err)
		return
	}
	go func() {
		dst := io.Discard
		if stdinPipe != nil {
			dst = stdinPipe
		}
		_, copyErr := io.Copy(dst, bufrw)
		if stdinPipe != nil {
			_ = stdinPipe.Close()
		}
		if copyErr != nil {
			cancelAttach()
			return
		}
		watchPipeDisconnect(attachCtx, conn, &mu, &connClosed, cancelAttach)
	}()
	if err := cmd.Wait(); err != nil && attachCtx.Err() == nil {
		slog.Debug("attach ended", "container", name, "err", err)
	}
	closeWrite(conn)
}

// awaitStart waits while the container is still in the "created" state and
// reports whether it waited and whether the container actually started.
// A failed containerStart wakes it immediately so `docker run --rm` does not
// hang when the entrypoint cannot be started.
func (s *Server) awaitStart(ctx context.Context, name string, startCh <-chan bool) (waited, started bool) {
	deadline := time.Now().Add(time.Minute)
	for time.Now().Before(deadline) {
		select {
		case ok := <-startCh:
			return true, ok
		default:
		}
		out, err := s.WSL.ContainerInspect(name)
		if err != nil {
			select {
			case ok := <-startCh:
				return true, ok
			default:
				return waited, !waited
			}
		}
		obj, perr := parseJSON(out)
		if perr != nil {
			return waited, !waited
		}
		state, _ := obj["State"].(map[string]any)
		if strings.ToLower(str(state["Status"])) != "created" {
			return waited, true
		}
		waited = true
		select {
		case ok := <-startCh:
			return true, ok
		case <-ctx.Done():
			return waited, false
		case <-time.After(waitPollInterval):
		}
	}
	return waited, false
}

func (s *Server) containerResize(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	h, _ := strconv.Atoi(c.Query("h"))
	w, _ := strconv.Atoi(c.Query("w"))
	// wslc may not support container resize directly; emulate via exec resize
	// against a per-container exec instance would require state. For now,
	// we issue a best-effort call to the CLI.
	_, _ = s.WSL.ContainerStart(name, "--resize", fmt.Sprintf("%dx%d", h, w))
	c.Status(http.StatusOK)
}

func (s *Server) containerArchiveHead(c *gin.Context) {
	writeDefaultHeader(c.Header)
	if c.Request.Method != "HEAD" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	path := c.Query("path")
	if path == "" {
		c.JSON(http.StatusBadRequest, gin.H{"message": "path parameter required"})
		return
	}
	st, found := s.statInContainer(name, path)
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"message": fmt.Sprintf("Could not find the file %s in container %s", path, name)})
		return
	}
	setPathStatHeader(c, st)
	c.Status(http.StatusOK)
}

func (s *Server) containerArchiveGet(c *gin.Context) {
	writeDefaultHeader(c.Header)
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	path := c.Query("path")
	if path == "" {
		c.JSON(http.StatusBadRequest, gin.H{"message": "path parameter required"})
		return
	}
	// wslc container cp streams a tar to stdout when source is "name:path".
	out, err := s.WSL.ContainerCp(name+":"+path, "-")
	if err != nil {
		msg := err.Error()
		if strings.Contains(msg, "ERROR_PATH_NOT_FOUND") || strings.Contains(msg, "Could not find the file") {
			c.JSON(http.StatusNotFound, gin.H{"message": fmt.Sprintf("Could not find the file %s in container %s", path, name)})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"message": msg})
		return
	}
	st, err := statFromTar([]byte(out), path)
	if err != nil {
		// The archive is still usable; fall back to asking the container.
		slog.Debug("no stat from archive", "container", name, "path", path, "err", err)
		st, _ = s.statInContainer(name, path)
	}
	setPathStatHeader(c, st)
	c.Header("Content-Type", "application/x-tar")
	c.Status(http.StatusOK)
	_, _ = c.Writer.Write([]byte(out))
}

func (s *Server) containerArchivePut(c *gin.Context) {
	if c.Request.Method != "PUT" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	path := c.Query("path")
	if path == "" {
		c.JSON(http.StatusBadRequest, gin.H{"message": "path parameter required"})
		return
	}
	spool, cleanup, err := spoolTempFile("wslc-socket-put-*.tar", c.Request.Body)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer cleanup()
	if _, err := s.WSL.ContainerCpFromTar(spool, name+":"+path); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusOK)
}

func (s *Server) containerDelete(c *gin.Context) {
	if c.Request.Method != "DELETE" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	id := c.Param("id")
	name := s.lookupContainerName(id)
	force := c.Query("force") == "1" || c.Query("force") == "true"
	var opts []string
	if v := c.Query("v"); v == "1" || strings.EqualFold(v, "true") {
		opts = append(opts, "--volumes")
	}
	if _, err := s.WSL.ContainerRemove(name, force, opts...); err != nil {
		c.JSON(wslcErrorStatus(err.Error()), gin.H{"message": err.Error()})
		return
	}
	s.forgetContainer(name)
	c.Status(http.StatusNoContent)
}

func (s *Server) containersPrune(c *gin.Context) {
	out, ok := s.runPrune(c, []string{"until", "label", "label!"}, s.WSL.ContainerPrune)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"ContainersDeleted": parsePrunedItems(out),
		"SpaceReclaimed":    parseReclaimedSpace(out),
	})
}
