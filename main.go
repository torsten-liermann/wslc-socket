package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/Microsoft/go-winio"
	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/api"
	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/svc"
)

// Set at build time via -ldflags "-X main.version=... -X main.buildTime=...".
var (
	version   = "dev"
	buildTime = ""
)

// buildInfo collects what /version reports. The commit comes from the VCS
// stamp Go embeds when building inside a git checkout; a build from a tree
// with uncommitted changes is marked "-dirty". Without -X main.buildTime the
// commit time stands in for the build time.
func buildInfo() api.BuildInfo {
	b := api.BuildInfo{Version: version, Time: buildTime}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return b
	}
	var modified bool
	for _, kv := range info.Settings {
		switch kv.Key {
		case "vcs.revision":
			b.Commit = kv.Value
			if len(b.Commit) > 7 {
				b.Commit = b.Commit[:7]
			}
		case "vcs.time":
			if b.Time == "" {
				b.Time = kv.Value
			}
		case "vcs.modified":
			modified = kv.Value == "true"
		}
	}
	if modified && b.Commit != "" {
		b.Commit += "-dirty"
	}
	return b
}

const defaultPipeURI = `\\.\pipe\docker_engine`
const dockerDesktopLinuxEngineURI = `\\.\pipe\dockerDesktopLinuxEngine`

// pipeSDDL is the security descriptor for the named pipes: full access for
// SYSTEM, Administrators and the account this process runs as. Without it
// the pipe gets the token's default DACL, which for a service names the
// service's logon session instead of the user, so the user's own terminal
// is denied. go-winio already rejects remote clients.
func pipeSDDL() (string, error) {
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return "", fmt.Errorf("read process user: %w", err)
	}
	return fmt.Sprintf("D:P(A;;GA;;;SY)(A;;GA;;;BA)(A;;GA;;;%s)", tu.User.Sid.String()), nil
}

func listenPipe(path string) (net.Listener, error) {
	sddl, err := pipeSDDL()
	if err != nil {
		return nil, err
	}
	return winio.ListenPipe(path, &winio.PipeConfig{SecurityDescriptor: sddl, MessageMode: true})
}

func listenEndpoint(endpoint string) (net.Listener, string, error) {
	switch {
	case strings.HasPrefix(endpoint, `npipe:////./pipe/`):
		pipePath := `\\.\pipe\` + strings.TrimPrefix(endpoint, `npipe:////./pipe/`)
		ln, err := listenPipe(pipePath)
		return ln, pipePath, err

	case strings.HasPrefix(endpoint, `\\.\pipe\`):
		ln, err := listenPipe(endpoint)
		return ln, endpoint, err

	case strings.HasPrefix(endpoint, `tcp://`):
		tcpAddr := strings.TrimPrefix(endpoint, `tcp://`)
		ln, err := net.Listen("tcp", tcpAddr)
		return ln, tcpAddr, err

	default:
		// Assume host:port, e.g. 127.0.0.1:2375 or :2375
		ln, err := net.Listen("tcp", endpoint)
		return ln, endpoint, err
	}
}

// options are the server flags, shared by the console run and the service.
type options struct {
	addr               string
	linuxEngine        bool
	wsl                string
	session            string
	reapTestcontainers bool
	debug              bool
}

func newFlagSet(name string, o *options) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.StringVar(&o.addr, "addr", defaultPipeURI,
		fmt.Sprintf("Named pipe path or URI (e.g. %q)", defaultPipeURI))
	fs.BoolVar(&o.linuxEngine, "linux-engine", false,
		fmt.Sprintf("Listen to %q", dockerDesktopLinuxEngineURI))
	fs.StringVar(&o.wsl, "wsl", "", "WSL path or executable (default: wslc.exe)")
	fs.StringVar(&o.session, "session", "",
		"wslc session to use, e.g. wslc-cli-<user> (default: wslc picks one by elevation)")
	fs.BoolVar(&o.reapTestcontainers, "reap-testcontainers", false,
		"Clean up Testcontainers session resources when their named-pipe client process exits")
	fs.BoolVar(&o.debug, "debug", false, "Log every request and wslc call, plus gin's debug output")
	return fs
}

// args turns the options back into flags, so the service gets exactly what
// was validated at install time.
func (o options) args() []string {
	args := []string{"-addr", o.addr}
	if o.linuxEngine {
		args = append(args, "-linux-engine")
	}
	if o.wsl != "" {
		args = append(args, "-wsl", o.wsl)
	}
	if o.session != "" {
		args = append(args, "-session", o.session)
	}
	if o.reapTestcontainers {
		args = append(args, "-reap-testcontainers")
	}
	if o.debug {
		args = append(args, "-debug")
	}
	return args
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "service" {
		if err := serviceCommand(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		return
	}

	var o options
	fs := newFlagSet(os.Args[0], &o)
	versionArg := fs.Bool("version", false, "Print version and exit")
	fs.Usage = func() {
		name := filepath.Base(os.Args[0])
		fmt.Fprintf(fs.Output(), "Usage:\n  %s [flags]\n  %s service <install|uninstall|start|stop> [...]\n\nFlags:\n", name, name)
		fs.PrintDefaults()
	}
	if err := fs.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		os.Exit(2)
	}
	if *versionArg {
		fmt.Println(version)
		return
	}

	if isService, err := svc.IsWindowsService(); err == nil && isService {
		if err := runAsService(o); err != nil {
			os.Exit(1)
		}
		return
	}

	level := setupLogging(o.debug)
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, o); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

// setupLogging configures gin for the chosen verbosity and returns the slog
// level to use; the caller picks where the logs go.
func setupLogging(debug bool) slog.Level {
	if !debug {
		gin.SetMode(gin.ReleaseMode)
		return slog.LevelInfo
	}
	gin.SetMode(gin.DebugMode)
	gin.DebugPrintFunc = func(format string, values ...any) {
		slog.Debug(strings.TrimSpace(fmt.Sprintf(format, values...)), "component", "gin")
	}
	gin.DebugPrintRouteFunc = func(method, path, handler string, _ int) {
		slog.Debug("route", "component", "gin", "method", method, "path", path)
	}
	return slog.LevelDebug
}

// run serves until ctx is cancelled or a listener fails.
func run(ctx context.Context, o options) error {
	api.Build = buildInfo()
	server := api.CreateServer(o.wsl)
	defer server.Close()
	if o.reapTestcontainers {
		server.EnableSessionReaper()
	}
	server.WSL.Session = o.session
	bin := server.WSL.BinaryOrDefault()
	slog.Info("starting", "version", version, "wslc", bin, "session", o.session)
	if resolved, err := exec.LookPath(bin); err != nil {
		slog.Warn("wslc not found; every container call will fail", "wslc", bin, "err", err)
	} else {
		slog.Debug("wslc resolved", "path", resolved)
	}

	endpoints := []string{o.addr}
	if o.linuxEngine {
		endpoints = append(endpoints, dockerDesktopLinuxEngineURI)
	}

	var listeners []net.Listener
	defer func() {
		for _, ln := range listeners {
			ln.Close()
		}
	}()
	for _, ep := range endpoints {
		ln, resolved, err := listenEndpoint(ep)
		if err != nil {
			return fmt.Errorf("listen on %s: %w", ep, err)
		}
		listeners = append(listeners, ln)
		slog.Info("listening", "endpoint", resolved)
	}

	errChan := make(chan error, len(listeners))
	for _, ln := range listeners {
		go func() { errChan <- server.Listen(ln) }()
	}

	select {
	case <-ctx.Done():
		slog.Info("shutting down")
		return nil
	case err := <-errChan:
		return err
	}
}
