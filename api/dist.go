package api

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

func (s *Server) distributionInspect(c *gin.Context) {
	s.distributionInspectByName(c, c.Param("name"))
}

func (s *Server) distributionInspectByName(c *gin.Context, name string) {
	if c.Request.Method == "GET" {
		_ = name
		c.JSON(http.StatusOK, gin.H{})
	} else {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
	}
}

// jsonStreamWriter wraps writes as Docker build JSON stream events in bounded
// UTF-8-safe chunks and flushes immediately, avoiding scanner line-length limits.
type jsonStreamWriter struct {
	mu      sync.Mutex
	w       io.Writer
	flusher http.Flusher
	pending []byte
}

func (sw *jsonStreamWriter) writeEventLocked(payload gin.H) error {
	b, _ := json.Marshal(payload)
	b = append(b, '\n')
	if _, err := sw.w.Write(b); err != nil {
		return err
	}
	if sw.flusher != nil {
		sw.flusher.Flush()
	}
	return nil
}

func (sw *jsonStreamWriter) writeEvent(payload gin.H) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.writeEventLocked(payload)
}

func utf8SafeCut(b []byte) int {
	for i := len(b) - 1; i >= 0 && i >= len(b)-3; i-- {
		if utf8.RuneStart(b[i]) {
			if !utf8.FullRune(b[i:]) {
				return i
			}
			return len(b)
		}
	}
	return len(b)
}

func (sw *jsonStreamWriter) Write(p []byte) (int, error) {
	const maxChunk = 32 * 1024
	sw.mu.Lock()
	defer sw.mu.Unlock()
	buf := p
	if len(sw.pending) > 0 {
		buf = append(sw.pending, p...)
		sw.pending = nil
	}
	for len(buf) > 0 {
		n := utf8SafeCut(buf[:min(len(buf), maxChunk)])
		if n == 0 {
			sw.pending = append([]byte(nil), buf...)
			break
		}
		if err := sw.writeEventLocked(gin.H{"stream": string(buf[:n])}); err != nil {
			return 0, err
		}
		buf = buf[n:]
	}
	return len(p), nil
}

func (sw *jsonStreamWriter) Flush() error {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if len(sw.pending) == 0 {
		return nil
	}
	rem := sw.pending
	sw.pending = nil
	return sw.writeEventLocked(gin.H{"stream": string(rem)})
}

func appendMapQueryFlags(opts []string, raw, flag string) ([]string, error) {
	if raw == "" {
		return opts, nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return nil, err
	}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		opts = append(opts, flag, k+"="+m[k])
	}
	return opts, nil
}

func (s *Server) build(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	var opts []string
	for _, tag := range c.QueryArray("t") {
		if tag != "" {
			opts = append(opts, "--tag", tag)
		}
	}
	if df := c.Query("dockerfile"); df != "" {
		opts = append(opts, "--file", df)
	}
	if target := c.Query("target"); target != "" {
		opts = append(opts, "--target", target)
	}
	if isTruthy(c.Query("nocache")) {
		opts = append(opts, "--no-cache")
	}
	if pull := c.Query("pull"); pull != "" && pull != "0" && pull != "false" {
		opts = append(opts, "--pull")
	}
	var err error
	if opts, err = appendMapQueryFlags(opts, c.Query("buildargs"), "--build-arg"); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	if opts, err = appendMapQueryFlags(opts, c.Query("labels"), "--label"); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}

	spool, cleanup, err := spoolTempFile("wslc-build-*.tar", c.Request.Body)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer cleanup()

	args := append([]string{"image", "build", "--progress", "plain"}, opts...)
	args = append(args, "-")
	cmd := s.WSL.CommandContext(c.Request.Context(), args...)
	cmd.Stdin = spool
	flusher, _ := c.Writer.(http.Flusher)
	sw := &jsonStreamWriter{w: c.Writer, flusher: flusher}
	cmd.Stdout = sw
	cmd.Stderr = sw

	sw.mu.Lock()
	if err := cmd.Start(); err != nil {
		sw.mu.Unlock()
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	c.Writer.WriteHeaderNow()
	if flusher != nil {
		flusher.Flush()
	}
	sw.mu.Unlock()

	waitErr := cmd.Wait()
	_ = sw.Flush()
	if waitErr != nil && c.Request.Context().Err() == nil {
		_ = sw.writeEvent(gin.H{
			"errorDetail": gin.H{"message": waitErr.Error()},
			"error":       waitErr.Error(),
		})
	}
}

func (s *Server) buildPrune(c *gin.Context) {
	if c.Request.Method == "POST" {
		c.JSON(http.StatusOK, gin.H{
			"CachesDeleted":  []string{},
			"SpaceReclaimed": 0,
		})
	} else {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
	}
}

func (s *Server) commit(c *gin.Context) {
	if c.Request.Method == "POST" {
		container := c.Query("container")
		_ = container
		// TODO: wslc image commit
		c.JSON(http.StatusCreated, gin.H{"Id": ""})
	} else {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
	}
}
