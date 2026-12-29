package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/storage"
	"github.com/jraylan/wslc-socket/wslc"
)

// BuildInfo describes this binary; main fills it in at startup.
type BuildInfo struct {
	Version string // release version, e.g. "v1.1.0"
	Commit  string // git commit the binary was built from
	Time    string // build time, RFC 3339
}

// Build is reported by /version (Git commit, Built) and as the
// "wslc-socket" component.
var Build = BuildInfo{Version: "dev"}

type Server struct {
	engine *gin.Engine
	Store  *storage.Store
	WSL    *wslc.WSLContainer
	reaper *sessionReaper
	stats  statsSampler

	versionOnce sync.Once
	engineVer   string

	startMu   sync.Mutex
	startWait map[string][]chan bool
	meta      map[string]*containerMeta
	closed    bool
	ctx       context.Context
	cancel    context.CancelFunc
	bgWG      sync.WaitGroup

	autoRemoveRetry time.Duration // first pause before looking again
	resumeMu        sync.Mutex
	resumePending   bool // leftovers of an earlier run still to be picked up
	resumeNext      time.Time
}

// engineVersion is the version of wslc on this machine (what `wsl --version`
// calls the WSL version), read once. Docker clients show it as the server
// version. If wslc can't tell, the shim's own version stands in.
func (s *Server) engineVersion() string {
	s.versionOnce.Do(func() {
		v, err := s.WSL.Version()
		if err != nil {
			slog.Warn("could not read the wslc version", "err", err)
			v = "wslc-socket/" + Build.Version
		}
		s.engineVer = v
	})
	return s.engineVer
}

func CreateServer(wslBin string, opts ...gin.OptionFunc) (s *Server) {
	engine := gin.New(opts...)
	engine.Use(requestLogger(), gin.CustomRecoveryWithWriter(io.Discard, func(c *gin.Context, err any) {
		slog.Error("panic in handler", "path", c.Request.URL.Path, "panic", err, "stack", string(debug.Stack()))
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"message": ERROR_500})
	}))
	ctx, cancel := context.WithCancel(context.Background())
	s = &Server{
		engine: engine,
		Store:  storage.NewStore(),
		WSL:    wslc.NewWSLContainer(wslBin),
		ctx:    ctx,
		cancel: cancel,

		autoRemoveRetry: autoRemoveRetryMin,
	}

	s.engine.Use(func(c *gin.Context) {
		writeDefaultHeader(c.Header)
		if checkRequestNames(c); c.IsAborted() {
			return
		}
		s.resumeAutoRemove(c.Request.URL.Path)
		if s.reaper != nil {
			if sid := strings.TrimSpace(c.GetHeader(testcontainersSessionHeader)); sid != "" {
				if pid, ok := clientPIDFromContext(c.Request.Context()); ok {
					defer s.reaper.Observe(sid, pid, isResourceCreate(c.Request.Method, c.Request.URL.Path))()
				}
			}
		}
		c.Next()
	})

	s.engine.GET("/_ping", s.ping)
	s.engine.HEAD("/_ping", s.ping)

	if MIN_API_MINOR_VERSION > CURRENT_API_MINOR_VERSION {
		panic("MIN_API_MINOR_VERSION must be less than or equal to CURRENT_API_MINOR_VERSION")
	}

	for v := MIN_API_MINOR_VERSION; v <= CURRENT_API_MINOR_VERSION; v++ {
		s.createApiRouter(API_MAJOR_VERSION, v)
	}

	s.engine.NoRoute(s.handleNoRoute)

	return
}

func (s *Server) createApiRouter(major int, minor int) {
	r := s.engine.Group(fmt.Sprintf("/v%d.%d", major, minor))
	r.GET("/_ping", s.ping)
	r.HEAD("/_ping", s.ping)
	r.GET("/version", s.version)
	r.GET("/info", s.info)
	r.GET("/events", s.events)
	r.GET("/system/df", s.systemDf)
	r.POST("/system/prune", checkPruneFilters, s.systemPrune)

	r.GET("/images/json", s.imagesList)
	r.POST("/images/create", s.imagesCreate)
	r.GET("/images/:name/json", s.imageInspect)
	r.GET("/images/:name/history", s.imageHistory)
	r.POST("/images/:name/tag", s.imageTag)
	r.POST("/images/:name/push", s.imagePush)
	r.DELETE("/images/:name", s.imageDelete)
	r.GET("/images/search", s.imageSearch)
	r.POST("/images/load", s.imageLoad)
	r.GET("/images/:name/get", s.imageGet)
	r.GET("/images/get", s.imagesGetAll)
	r.POST("/images/prune", checkPruneFilters, s.imagePrune)

	r.GET("/containers/json", s.containersList)
	r.POST("/containers/create", s.containersCreate)
	r.GET("/containers/:id/json", s.containerInspect)
	r.POST("/containers/:id/start", s.containerStart)
	r.POST("/containers/:id/stop", s.containerStop)
	r.POST("/containers/:id/restart", s.containerRestart)
	r.POST("/containers/:id/kill", s.containerKill)
	r.POST("/containers/:id/pause", s.containerPause)
	r.POST("/containers/:id/unpause", s.containerUnpause)
	r.POST("/containers/:id/wait", s.containerWait)
	r.POST("/containers/:id/rename", s.containerRename)
	r.GET("/containers/:id/logs", s.containerLogs)
	r.GET("/containers/:id/stats", s.containerStats)
	r.GET("/containers/:id/changes", s.containerChanges)
	r.GET("/containers/:id/export", s.containerExport)
	r.GET("/containers/:id/top", s.containerTop)
	r.POST("/containers/:id/exec", s.containerExec)
	r.POST("/containers/:id/attach", s.containerAttach)
	r.POST("/containers/:id/resize", s.containerResize)
	r.HEAD("/containers/:id/archive", s.containerArchiveHead)
	r.GET("/containers/:id/archive", s.containerArchiveGet)
	r.PUT("/containers/:id/archive", s.containerArchivePut)
	r.DELETE("/containers/:id", s.containerDelete)
	r.POST("/containers/prune", checkPruneFilters, s.containersPrune)

	r.POST("/exec/:id/start", s.execStart)
	r.POST("/exec/:id/resize", s.execResize)
	r.GET("/exec/:id/json", s.execInspect)

	r.GET("/volumes", s.volumesList)
	r.POST("/volumes/create", s.volumeCreate)
	r.GET("/volumes/:name", s.volumeInspect)
	r.DELETE("/volumes/:name", s.volumeDelete)
	r.POST("/volumes/prune", checkPruneFilters, s.volumesPrune)

	r.GET("/networks", s.networksList)
	r.GET("/networks/:id", s.networkInspect)
	r.POST("/networks/create", s.networkCreate)
	r.DELETE("/networks/:id", s.networkDelete)
	r.POST("/networks/:id/connect", s.networkConnect)
	r.POST("/networks/:id/disconnect", s.networkDisconnect)
	r.POST("/networks/prune", checkPruneFilters, s.networksPrune)

	r.GET("/distribution/:name/json", s.distributionInspect)
	r.POST("/build", s.build)
	r.POST("/build/prune", s.buildPrune)
	r.POST("/commit", s.commit)
}

func (s *Server) Listen(listener net.Listener) error {
	srv := &http.Server{
		Handler: s.engine.Handler(),
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if pid, ok := clientProcessID(c); ok {
				return withClientPID(ctx, pid)
			}
			return ctx
		},
	}
	return srv.Serve(listener)
}

// EnableSessionReaper enables cleanup of Testcontainers session resources
// when their named-pipe client process exits. Call before Listen.
func (s *Server) EnableSessionReaper() {
	if s.reaper == nil {
		s.reaper = newSessionReaper(s.cleanupSession)
	}
}

// Close releases background resources held by the server: Testcontainers
// session watchers and active auto-remove watchers.
func (s *Server) Close() {
	if s.reaper != nil {
		s.reaper.Close()
	}
	s.startMu.Lock()
	s.closed = true
	s.startMu.Unlock()
	s.cancel()
	s.bgWG.Wait()
}

// handleNoRoute dispatches versioned routes whose entity name contains slashes
// (e.g. /v1.57/images/moby/buildkit:buildx-stable-1/json), which Gin's
// single-segment :name parameter cannot match.
func (s *Server) handleNoRoute(c *gin.Context) {
	rel, ok := stripAPIVersion(c.Request.URL.Path)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}
	if strings.HasPrefix(rel, "/images/") {
		rest := strings.TrimPrefix(rel, "/images/")
		switch rest {
		case "", "json", "create", "search", "load", "get", "prune":
			c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
			return
		}
		for _, suffix := range []struct {
			ext string
			fn  func(*gin.Context, string)
		}{
			{"/json", s.imageInspectByName},
			{"/history", s.imageHistoryByName},
			{"/tag", s.imageTagByName},
			{"/push", s.imagePushByName},
			{"/get", s.imageGetByName},
		} {
			if strings.HasSuffix(rest, suffix.ext) {
				if name := strings.TrimSuffix(rest, suffix.ext); name != "" {
					suffix.fn(c, name)
					return
				}
			}
		}
		s.imageDeleteByName(c, rest)
		return
	}
	if strings.HasPrefix(rel, "/distribution/") && strings.HasSuffix(rel, "/json") {
		if name := strings.TrimSuffix(strings.TrimPrefix(rel, "/distribution/"), "/json"); name != "" {
			s.distributionInspectByName(c, name)
			return
		}
	}
	c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
}

func stripAPIVersion(path string) (string, bool) {
	prefix := fmt.Sprintf("/v%d.", API_MAJOR_VERSION)
	if !strings.HasPrefix(path, prefix) {
		return "", false
	}
	rest := strings.TrimPrefix(path, prefix)
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return "", false
	}
	minor, err := strconv.Atoi(rest[:slash])
	if err != nil || minor < MIN_API_MINOR_VERSION || minor > CURRENT_API_MINOR_VERSION {
		return "", false
	}
	return rest[slash:], true
}
