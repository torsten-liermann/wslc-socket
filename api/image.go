package api

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
)

func (s *Server) imagesList(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := filterArgs(c.Query("filters"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	opts := filters
	if c.Query("all") == "1" || c.Query("all") == "true" {
		opts = append(opts, "--all")
	}
	result, err := s.imageSummaries(opts...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, result)
}

// formatImageRef combines the Docker /images/create fromImage and tag query
// parameters into the reference expected by `wslc image pull`. Docker clients
// pass image digests (such as "sha256:...") in the tag parameter, which must be
// joined with "@" instead of ":".
func formatImageRef(image, tag string) string {
	if tag == "" || strings.Contains(image, "@") {
		return image
	}
	if strings.Contains(tag, ":") {
		return image + "@" + tag
	}
	return image + ":" + tag
}

func (s *Server) imagesCreate(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	ref := formatImageRef(c.Query("fromImage"), c.Query("tag"))
	cmd := s.WSL.CommandContext(c.Request.Context(), "image", "pull", ref)
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	stdoutPipe, err := cmd.StdoutPipe()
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

	writeEvent := func(payload gin.H) {
		b, _ := json.Marshal(payload)
		b = append(b, '\n')
		_, _ = c.Writer.Write(b)
		if flusher != nil {
			flusher.Flush()
		}
	}

	reader := bufio.NewReader(stdoutPipe)
	for {
		line, readErr := reader.ReadString('\n')
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			writeEvent(gin.H{"status": trimmed, "id": ref})
		}
		if readErr != nil {
			break
		}
	}

	if err := cmd.Wait(); err != nil {
		msg := strings.TrimSpace(errBuf.String())
		if msg == "" {
			msg = err.Error()
		}
		writeEvent(gin.H{
			"errorDetail": gin.H{"message": msg},
			"error":       msg,
			"id":          ref,
		})
		return
	}
	// Emit a standard Docker completion status so clients such as docker-java
	// recognize a finished pull regardless of wslc's output text or locale.
	writeEvent(gin.H{"status": "Download complete", "id": ref})
}

func (s *Server) imageInspect(c *gin.Context) {
	s.imageInspectByName(c, c.Param("name"))
}

func (s *Server) imageInspectByName(c *gin.Context, name string) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	out, err := s.WSL.ImageInspect(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}
	obj, err := parseJSON(out)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	// Ensure the Id field is set; if missing, derive from name.
	if obj["Id"] == nil {
		obj["Id"] = "sha256:" + common.Sha256Hex(name)
	}
	c.JSON(http.StatusOK, obj)
}

func (s *Server) imageHistory(c *gin.Context) {
	s.imageHistoryByName(c, c.Param("name"))
}

func (s *Server) imageHistoryByName(c *gin.Context, name string) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	out, err := s.WSL.ImageHistory(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": err.Error()})
		return
	}
	objs, _ := parseJSONLines(out)
	if objs == nil {
		c.JSON(http.StatusOK, []any{})
		return
	}
	c.JSON(http.StatusOK, objs)
}

func (s *Server) imageTag(c *gin.Context) {
	s.imageTagByName(c, c.Param("name"))
}

func (s *Server) imageTagByName(c *gin.Context, name string) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	repo := c.Query("repo")
	tag := c.Query("tag")
	dst := repo
	if tag != "" {
		dst = repo + ":" + tag
	}
	if _, err := s.WSL.ImageTag(name, dst); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusCreated)
}

func (s *Server) imagePush(c *gin.Context) {
	s.imagePushByName(c, c.Param("name"))
}

func (s *Server) imagePushByName(c *gin.Context, name string) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	out, err := s.WSL.ImagePush(name)
	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	flusher, _ := c.Writer.(http.Flusher)
	scanner := bufio.NewScanner(strings.NewReader(out))
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		b := scanner.Bytes()
		b = append(b, '\n')
		c.Writer.Write(b)
		if flusher != nil {
			flusher.Flush()
		}
	}
	if err != nil {
		b, _ := json.Marshal(gin.H{"error": err.Error()})
		b = append(b, '\n')
		c.Writer.Write(b)
		if flusher != nil {
			flusher.Flush()
		}
	}
}

func (s *Server) imageDelete(c *gin.Context) {
	s.imageDeleteByName(c, c.Param("name"))
}

func (s *Server) imageDeleteByName(c *gin.Context, name string) {
	if c.Request.Method != "DELETE" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	force := c.Query("force") == "1" || c.Query("force") == "true"
	if _, err := s.WSL.ImageRemove(name, force); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, []gin.H{{"Untagged": name}, {"Deleted": name}})
}

func (s *Server) imageSearch(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	term := c.Query("term")
	limit := c.Query("limit")
	opts := []string{}
	if limit != "" {
		opts = append(opts, "--limit", limit)
	}
	out, err := s.WSL.ImageSearch(term, opts...)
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

func (s *Server) imageLoad(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	tmp, err := os.CreateTemp("", "wslc-load-*.tar")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer os.Remove(tmp.Name())
	if _, err := io.Copy(tmp, c.Request.Body); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	tmp.Close()
	out, err := s.WSL.ImageLoad(tmp.Name())
	c.Header("Content-Type", "application/json")
	c.Status(http.StatusOK)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		b, _ := json.Marshal(gin.H{"stream": line})
		b = append(b, '\n')
		c.Writer.Write(b)
	}
	if err != nil {
		b, _ := json.Marshal(gin.H{"error": err.Error()})
		b = append(b, '\n')
		c.Writer.Write(b)
	}
}

func (s *Server) imageGet(c *gin.Context) {
	s.imageGetByName(c, c.Param("name"))
}

func (s *Server) imageGetByName(c *gin.Context, name string) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	// Stream to a temp file then send: wslc image save writes the tarball
	// to --output, so we can't pipe directly without buffering here.
	tmp, err := os.CreateTemp("", "wslc-save-*.tar")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer os.Remove(tmp.Name())
	tmp.Close()
	if _, err := s.WSL.ImageSave(name, tmp.Name()); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	f, err := os.Open(tmp.Name())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer f.Close()
	c.Header("Content-Type", "application/x-tar")
	c.Status(http.StatusOK)
	io.Copy(c.Writer, f)
}

func (s *Server) imagesGetAll(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	// wslc may not support "save all"; fall back to saving each image.
	out, _ := s.WSL.ImageList("--format", "json")
	objs, _ := parseJSONLines(out)
	tmp, err := os.CreateTemp("", "wslc-all-*.tar")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	defer os.Remove(tmp.Name())
	tmp.Close()
	for _, o := range objs {
		ref := str(o["Id"])
		if rt, ok := o["RepoTags"].([]any); ok && len(rt) > 0 {
			ref = str(rt[0])
		}
		if ref == "" {
			continue
		}
		_, _ = s.WSL.ImageSave(ref, tmp.Name())
	}
	f, _ := os.Open(tmp.Name())
	defer f.Close()
	c.Header("Content-Type", "application/x-tar")
	c.Status(http.StatusOK)
	io.Copy(c.Writer, f)
}

func (s *Server) imagePrune(c *gin.Context) {
	out, ok := s.runPrune(c, []string{"dangling", "until", "label", "label!"}, s.WSL.ImagePrune)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"ImagesDeleted":  parsePrunedImages(out),
		"SpaceReclaimed": parseReclaimedSpace(out),
	})
}
