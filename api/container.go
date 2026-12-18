package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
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
	out, err := s.WSL.ContainerList(opts...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	objs, _ := parseJSONLines(out)
	if objs == nil {
		c.JSON(http.StatusOK, []any{})
		return
	}
	result := make([]gin.H, 0, len(objs))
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
		result = append(result, normalizeContainerSummary(o))
	}
	c.JSON(http.StatusOK, result)
}

// containerCreateRequest is the Docker Engine POST /containers/create body.
type containerCreateRequest struct {
	Hostname     string              `json:"Hostname,omitempty"`
	Domainname   string              `json:"Domainname,omitempty"`
	User         string              `json:"User,omitempty"`
	Env          []string            `json:"Env,omitempty"`
	Cmd          []string            `json:"Cmd,omitempty"`
	Entrypoint   []string            `json:"Entrypoint,omitempty"`
	Image        string              `json:"Image"`
	WorkingDir   string              `json:"WorkingDir,omitempty"`
	Labels       map[string]string   `json:"Labels,omitempty"`
	ExposedPorts map[string]struct{} `json:"ExposedPorts,omitempty"`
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
	NanoCpus        int64                    `json:"NanoCpus,omitempty"`
	NetworkMode     string                   `json:"NetworkMode,omitempty"`
	PortBindings    map[string][]portBinding `json:"PortBindings,omitempty"`
	PublishAllPorts bool                     `json:"PublishAllPorts,omitempty"`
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
					opts = append(opts, "--health-cmd", strings.Join(hc.Test[1:], " "))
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
			spec := "type=" + mountType + ",source=" + src + ",target=" + dst
			if slices.Contains(strings.Split(mode, ","), "ro") {
				spec += ",readonly"
			}
			opts = append(opts, "--mount", spec)
		}
		for _, m := range hc.Mounts {
			if m.Type == "bind" && (m.Source == "/var/run/docker.sock" || strings.HasSuffix(m.Source, ".sock")) {
				continue
			}
			spec := "type=" + m.Type + ",source=" + m.Source + ",target=" + m.Target
			if m.ReadOnly {
				spec += ",readonly"
			}
			opts = append(opts, "--mount", spec)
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
		if hc.AutoRemove {
			opts = append(opts, "--rm")
		}
		if hc.Privileged {
			slog.Debug("wslc container create has no --privileged; ignoring", "image", req.Image)
		}
		for _, c := range hc.CapAdd {
			opts = append(opts, "--cap-add", c)
		}
		for _, c := range hc.CapDrop {
			opts = append(opts, "--cap-drop", c)
		}
	}
	if req.NetworkingConfig != nil && len(req.NetworkingConfig.EndpointsConfig) > 0 {
		netNames := make([]string, 0, len(req.NetworkingConfig.EndpointsConfig))
		for k := range req.NetworkingConfig.EndpointsConfig {
			netNames = append(netNames, k)
		}
		sort.Strings(netNames)
		hasNetworkFlag := slices.Contains(opts, "--network")
		for _, netName := range netNames {
			ep := req.NetworkingConfig.EndpointsConfig[netName]
			if ep == nil {
				continue
			}
			if !hasNetworkFlag && netName != "" && netName != "default" && netName != "host" {
				opts = append(opts, "--network", netName)
				hasNetworkFlag = true
			}
			for _, alias := range ep.Aliases {
				if alias != "" {
					opts = append(opts, "--network-alias", alias)
				}
			}
			if ep.IPAMConfig != nil && ep.IPAMConfig.IPv4Address != "" {
				opts = append(opts, "--ip", ep.IPAMConfig.IPv4Address)
			}
		}
	}
	cmdArgs = append(cmdArgs, req.Cmd...)
	return opts, cmdArgs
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
	name := c.Query("name")
	if name == "" {
		name = "wslc-" + common.Sha256Hex(time.Now().String())[:12]
	}
	opts, cmdArgs := buildCreateArgs(&req)
	out, err := s.WSL.ContainerCreate(name, req.Image, cmdArgs, opts...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	// Try to extract the real name from wslc output; fall back to the requested one.
	resolved := name
	var parsed struct {
		Id   string `json:"Id"`
		Name string `json:"Name"`
	}
	if json.Unmarshal([]byte(strings.TrimSpace(out)), &parsed) == nil {
		if parsed.Name != "" {
			resolved = parsed.Name
		}
	} else if trimmed := strings.TrimSpace(out); trimmed != "" {
		lines := strings.Split(trimmed, "\n")
		resolved = strings.TrimSpace(lines[len(lines)-1])
	}
	id := s.Store.Register(resolved)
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
	// Advertise the same synthetic ID as list/create (sha256 of the wslc
	// name), whether the client asked by name or by ID.
	obj["Id"] = s.Store.Register(name)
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
	c.JSON(http.StatusOK, obj)
}

func (s *Server) containerStart(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
	if _, err := s.WSL.ContainerStart(name); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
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
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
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
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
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
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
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
	ctx := c.Request.Context()
	seen := false
	seenRunning := false
	lastExitCode := 0

	done := func(code int) {
		_ = json.NewEncoder(c.Writer).Encode(gin.H{"StatusCode": code, "Error": nil})
		c.Writer.Flush()
	}

	for {
		out, err := s.WSL.ContainerInspect(name)
		if err != nil {
			if !seen {
				c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
				return
			}
			// Container disappeared after we saw it (e.g. --rm or removed).
			done(lastExitCode)
			return
		}
		if !seen {
			// Like dockerd, send the headers as soon as the container is known:
			// the Docker client blocks in ContainerWait until they arrive and
			// only then starts the container (docker run). Holding them back
			// until the container exits deadlocks.
			c.Header("Content-Type", "application/json")
			c.Writer.WriteHeader(http.StatusOK)
			c.Writer.WriteHeaderNow()
			c.Writer.Flush()
		}
		seen = true

		if obj, perr := parseJSON(out); perr == nil {
			state, _ := obj["State"].(map[string]any)
			running, _ := state["Running"].(bool)
			status := strings.ToLower(str(state["Status"]))
			if running {
				seenRunning = true
			}
			exitCode := 0
			if v, ok := state["ExitCode"].(float64); ok {
				exitCode = int(v)
			}
			lastExitCode = exitCode
			switch condition {
			case "not-running":
				if !running {
					done(exitCode)
					return
				}
			case "next-exit":
				if !running && (seenRunning || status == "exited" || status == "dead") {
					done(exitCode)
					return
				}
			}
		}

		timer := time.NewTimer(waitPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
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

func streamSelection(c *gin.Context) (wantStdout, wantStderr bool) {
	so, hasStdout := c.GetQuery("stdout")
	se, hasStderr := c.GetQuery("stderr")
	if !hasStdout && !hasStderr {
		return true, true
	}
	return isTruthy(so), isTruthy(se)
}

func (s *Server) containerLogs(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	wantStdout, wantStderr := streamSelection(c)
	if !wantStdout && !wantStderr {
		c.JSON(http.StatusBadRequest, gin.H{"message": "You must choose at least one stream"})
		return
	}
	name := s.lookupContainerName(c.Param("id"))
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

	cmd := s.WSL.Command(args...)
	flusher, _ := c.Writer.(http.Flusher)
	var mu sync.Mutex
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if wantStdout {
		cmd.Stdout = stdFrameWriter{mu: &mu, w: c.Writer, stream: 1, flusher: flusher}
	}
	if wantStderr {
		cmd.Stderr = stdFrameWriter{mu: &mu, w: c.Writer, stream: 2, flusher: flusher}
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

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-c.Request.Context().Done():
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
		case <-done:
		}
	}()

	if err := cmd.Wait(); err != nil && c.Request.Context().Err() == nil {
		slog.Debug("logs ended", "container", name, "err", err)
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
	defer conn.Close()

	// Containers are created without a TTY (create never passes --tty), so
	// the Docker client demultiplexes the stream; raw bytes make it fail with
	// "unrecognized stream". Frame stdout and stderr like exec does.
	writeHijackHeader(c, bufrw, multiplexedStream)

	wantStdin := isTruthy(c.Query("stdin"))
	wantStdout, wantStderr := streamSelection(c)

	// Spawn `wslc container attach NAME` and pipe conn <-> process.
	var mu sync.Mutex
	waited := s.awaitStart(c.Request.Context(), name)
	cmd := s.WSL.Command("container", "attach", name)
	if waited {
		// wslc attaches only to running containers, but docker run attaches
		// before it starts the container. Follow the logs from the beginning
		// instead, so a short-lived container loses no output (no stdin).
		cmd = s.WSL.Command("container", "logs", "--follow", name)
	}
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if wantStdout {
		cmd.Stdout = stdFrameWriter{mu: &mu, w: conn, stream: 1}
	}
	if wantStderr {
		cmd.Stderr = stdFrameWriter{mu: &mu, w: conn, stream: 2}
	}

	// Feed stdin from our own goroutine instead of cmd.Stdin: exec.Cmd waits
	// for its stdin copier, so a client that never closes its write side
	// (such as `docker run --rm`) would hang after the process exits.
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
	if stdinPipe != nil {
		go func() {
			_, _ = io.Copy(stdinPipe, bufrw)
			_ = stdinPipe.Close()
		}()
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-c.Request.Context().Done():
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
		case <-done:
		}
	}()
	if err := cmd.Wait(); err != nil {
		slog.Debug("attach ended", "container", name, "err", err)
	}
}

// awaitStart waits while the container is still in the "created" state and
// reports whether it had to wait. It gives up after a minute or when the
// client goes away.
func (s *Server) awaitStart(ctx context.Context, name string) bool {
	waited := false
	deadline := time.Now().Add(time.Minute)
	for time.Now().Before(deadline) {
		out, err := s.WSL.ContainerInspect(name)
		if err != nil {
			return waited
		}
		obj, perr := parseJSON(out)
		if perr != nil {
			return waited
		}
		state, _ := obj["State"].(map[string]any)
		if strings.ToLower(str(state["Status"])) != "created" {
			return waited
		}
		waited = true
		select {
		case <-ctx.Done():
			return waited
		case <-time.After(waitPollInterval):
		}
	}
	return waited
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
	// The body is a tar archive to extract under path. wslc only extracts
	// when the archive arrives on stdin ("cp - name:path"); given a .tar file
	// as source it would copy the archive file itself into the container.
	//
	// It has to be a real file handle, though: wslc reading stdin from a pipe
	// fails with "unexpected EOF" on larger archives (a 22 MB tar did; the
	// same bytes from a file went through). Go only passes the handle
	// straight to the child when Stdin is an *os.File, so spool it first.
	spool, err := os.CreateTemp("", "wslc-socket-put-*.tar")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer func() {
		spool.Close()
		os.Remove(spool.Name())
	}()
	if _, err := io.Copy(spool, c.Request.Body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "read archive: " + err.Error()})
		return
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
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
	if isTruthy(c.Query("v")) {
		opts = append(opts, "--volumes")
	}
	if _, err := s.WSL.ContainerRemove(name, force, opts...); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	s.Store.Forget(id)
	c.Status(http.StatusNoContent)
}

func (s *Server) containersPrune(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := pruneFilterArgs(c.Query("filters"), "until", "label", "label!")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	out, err := s.WSL.ContainerPrune(append([]string{"--force"}, filters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"ContainersDeleted": parsePrunedItems(out),
		"SpaceReclaimed":    parseReclaimedSpace(out),
	})
}
