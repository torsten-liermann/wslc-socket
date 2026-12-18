package api

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"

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
	if nc := c.Query("nocache"); nc == "1" || nc == "true" {
		opts = append(opts, "--no-cache")
	}
	if pull := c.Query("pull"); pull != "" && pull != "0" && pull != "false" {
		opts = append(opts, "--pull")
	}
	if raw := c.Query("buildargs"); raw != "" {
		var args map[string]string
		if err := json.Unmarshal([]byte(raw), &args); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
			return
		}
		keys := make([]string, 0, len(args))
		for k := range args {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			opts = append(opts, "--build-arg", k+"="+args[k])
		}
	}
	if raw := c.Query("labels"); raw != "" {
		var labels map[string]string
		if err := json.Unmarshal([]byte(raw), &labels); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
			return
		}
		keys := make([]string, 0, len(labels))
		for k := range labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			opts = append(opts, "--label", k+"="+labels[k])
		}
	}

	// Spool the build context tar to a real file handle: wslc reading stdin
	// from a pipe fails with unexpected EOF on larger archives on Windows.
	spool, err := os.CreateTemp("", "wslc-build-*.tar")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer func() {
		spool.Close()
		os.Remove(spool.Name())
	}()
	if _, err := io.Copy(spool, c.Request.Body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "read build context: " + err.Error()})
		return
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}

	args := append([]string{"image", "build", "--progress", "plain"}, opts...)
	args = append(args, "-")
	cmd := s.WSL.Command(args...)
	cmd.Stdin = spool

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	if err := cmd.Start(); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}

	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	c.Writer.WriteHeaderNow()
	flusher, _ := c.Writer.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	var mu sync.Mutex
	writeEvent := func(payload gin.H) {
		b, _ := json.Marshal(payload)
		b = append(b, '\n')
		mu.Lock()
		_, _ = c.Writer.Write(b)
		if flusher != nil {
			flusher.Flush()
		}
		mu.Unlock()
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

	var wg sync.WaitGroup
	streamLines := func(r io.Reader) {
		defer wg.Done()
		scanner := bufio.NewScanner(r)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			writeEvent(gin.H{"stream": line + "\n"})
		}
	}
	wg.Add(2)
	go streamLines(stdoutPipe)
	go streamLines(stderrPipe)
	wg.Wait()

	if err := cmd.Wait(); err != nil {
		writeEvent(gin.H{
			"errorDetail": gin.H{"message": err.Error()},
			"error":       err.Error(),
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
