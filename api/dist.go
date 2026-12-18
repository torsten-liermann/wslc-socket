package api

import (
	"bufio"
	"encoding/json"
	"maps"
	"net/http"
	"slices"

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
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	cmd.Stderr = cmd.Stdout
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

	reader := bufio.NewReader(stdoutPipe)
	for {
		line, readErr := reader.ReadString('\n')
		if line != "" {
			writeJSONEvent(c.Writer, flusher, gin.H{"stream": line})
		}
		if readErr != nil {
			break
		}
	}

	if waitErr := cmd.Wait(); waitErr != nil && c.Request.Context().Err() == nil {
		writeJSONEvent(c.Writer, flusher, gin.H{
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
