package api

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os/exec"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/storage"
)

// Content types Docker uses for hijacked streams.
const (
	rawStream         = "application/vnd.docker.raw-stream"
	multiplexedStream = "application/vnd.docker.multiplexed-stream"
)

// writeHijackHeader answers a hijacked request. Docker clients send
// "Upgrade: tcp" and expect 101; requests without it get 200.
func writeHijackHeader(c *gin.Context, w *bufio.ReadWriter, contentType string) {
	if strings.EqualFold(c.GetHeader("Upgrade"), "tcp") {
		fmt.Fprintf(w, "HTTP/1.1 101 UPGRADED\r\nContent-Type: %s\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n", contentType)
	} else {
		fmt.Fprintf(w, "HTTP/1.1 200 OK\r\nContent-Type: %s\r\n\r\n", contentType)
	}
	_ = w.Flush()
}

// stdFrameWriter wraps every write in Docker's multiplexed stream header so
// clients can tell stdout from stderr (stdcopy.StdCopy on their side).
type stdFrameWriter struct {
	mu      *sync.Mutex
	w       io.Writer
	stream  byte
	flusher http.Flusher
}

func (f stdFrameWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.w.Write(dockerStdioFrame(f.stream, p)); err != nil {
		return 0, err
	}
	if f.flusher != nil {
		f.flusher.Flush()
	}
	return len(p), nil
}

// execOpts maps an exec config to `wslc container exec` flags. wslc has no
// --privileged, so that field is dropped.
func execOpts(cfg storage.ExecConfig) []string {
	var opts []string
	if cfg.Tty {
		opts = append(opts, "--tty")
	}
	if cfg.AttachStdin {
		opts = append(opts, "--interactive")
	}
	if cfg.User != "" {
		opts = append(opts, "--user", cfg.User)
	}
	if cfg.WorkingDir != "" {
		opts = append(opts, "--workdir", cfg.WorkingDir)
	}
	for _, e := range cfg.Env {
		opts = append(opts, "--env", e)
	}
	return opts
}

// exitCodeOf turns a Run error into the exit code Docker would report. 126
// is what Docker uses when the command can't be run at all.
func exitCodeOf(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return 126
}

func (s *Server) execStart(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	execID := c.Param("id")
	cfg, state, ok := s.Store.Exec(execID)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"message": "No such exec instance: " + execID})
		return
	}
	if state.Running {
		c.JSON(http.StatusConflict, gin.H{"message": "Exec instance " + execID + " is already running"})
		return
	}
	var req struct {
		Detach bool `json:"Detach,omitempty"`
		Tty    bool `json:"Tty,omitempty"`
	}
	_ = json.NewDecoder(c.Request.Body).Decode(&req)
	if req.Tty {
		cfg.Tty = true
	}
	if cfg.Privileged {
		slog.Debug("wslc exec has no --privileged; ignoring", "exec", execID)
	}

	if req.Detach {
		cmd := s.WSL.ContainerExecCommand(cfg.Container, cfg.Cmd, execOpts(cfg)...)
		if err := cmd.Start(); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
			return
		}
		s.Store.SetExecRunning(execID)
		go func() {
			code := exitCodeOf(cmd.Wait())
			s.Store.SetExecExited(execID, code)
			slog.Debug("detached exec ended", "exec", execID, "exit", code)
		}()
		c.Status(http.StatusOK)
		return
	}

	conn, bufrw, err := hijack(c)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer conn.Close()

	contentType := multiplexedStream
	if cfg.Tty {
		contentType = rawStream
	}
	writeHijackHeader(c, bufrw, contentType)

	code := s.runExec(execID, cfg, bufrw, conn)
	closeWrite(conn)
	slog.Debug("exec ended", "exec", execID, "container", cfg.Container, "exit", code)
}

// runExec runs the exec with stdin from in and output to out, records its
// state and returns the exit code. With a TTY the output goes out raw;
// otherwise each write is framed as stdout or stderr.
func (s *Server) runExec(execID string, cfg storage.ExecConfig, in io.Reader, out io.Writer) int {
	cmd := s.WSL.ContainerExecCommand(cfg.Container, cfg.Cmd, execOpts(cfg)...)

	var mu sync.Mutex
	var stdout, stderr io.Writer = io.Discard, io.Discard
	if cfg.Tty {
		if cfg.AttachStdout || cfg.AttachStderr {
			stdout, stderr = out, out
		}
	} else {
		if cfg.AttachStdout {
			stdout = stdFrameWriter{mu: &mu, w: out, stream: 1}
		}
		if cfg.AttachStderr {
			stderr = stdFrameWriter{mu: &mu, w: out, stream: 2}
		}
	}
	cmd.Stdout, cmd.Stderr = stdout, stderr

	// Feed stdin from our own goroutine instead of cmd.Stdin: exec.Cmd waits
	// for its stdin copier, so a client that never closes its write side
	// would keep Wait from returning after the process has exited.
	var stdinPipe io.WriteCloser
	if cfg.AttachStdin {
		if p, err := cmd.StdinPipe(); err == nil {
			stdinPipe = p
		}
	}

	s.Store.SetExecRunning(execID)
	if err := cmd.Start(); err != nil {
		_, _ = stderr.Write([]byte(err.Error() + "\n"))
		code := exitCodeOf(err)
		s.Store.SetExecExited(execID, code)
		return code
	}
	if stdinPipe != nil {
		go func() {
			_, _ = io.Copy(stdinPipe, in)
			_ = stdinPipe.Close()
		}()
	}
	code := exitCodeOf(cmd.Wait())
	s.Store.SetExecExited(execID, code)
	return code
}

// execResize is a no-op: wslc can't resize the TTY of a running exec.
func (s *Server) execResize(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	if _, _, ok := s.Store.Exec(c.Param("id")); !ok {
		c.JSON(http.StatusNotFound, gin.H{"message": "No such exec instance: " + c.Param("id")})
		return
	}
	c.Status(http.StatusOK)
}

func (s *Server) execInspect(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	execID := c.Param("id")
	cfg, state, ok := s.Store.Exec(execID)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"message": "No such exec instance: " + execID})
		return
	}
	entrypoint, args := "", []string{}
	if len(cfg.Cmd) > 0 {
		entrypoint, args = cfg.Cmd[0], cfg.Cmd[1:]
	}
	c.JSON(http.StatusOK, gin.H{
		"ID":       execID,
		"Running":  state.Running,
		"ExitCode": state.ExitCode,
		"ProcessConfig": gin.H{
			"tty":        cfg.Tty,
			"entrypoint": entrypoint,
			"arguments":  args,
			"privileged": cfg.Privileged,
			"user":       cfg.User,
		},
		"OpenStdin":   cfg.AttachStdin,
		"OpenStdout":  cfg.AttachStdout,
		"OpenStderr":  cfg.AttachStderr,
		"CanRemove":   false,
		"ContainerID": s.Store.Register(cfg.Container),
		"DetachKeys":  "",
		"Pid":         0,
	})
}
