package api

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"time"

	"github.com/gin-gonic/gin"
)

func (s *Server) volumesList(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := filterArgs(c.Query("filters"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	out, err := s.WSL.VolumeList(append([]string{"--format", "json"}, filters...)...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	rawObjs, _ := parseJSONLines(out)
	objs := make([]map[string]any, 0, len(rawObjs))
	for _, o := range rawObjs {
		objs = append(objs, normalizeVolumeObj(o))
	}
	c.JSON(http.StatusOK, gin.H{
		"Volumes":  objs,
		"Warnings": []string{},
	})
}

func (s *Server) volumeCreate(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	var req struct {
		Name       string            `json:"Name,omitempty"`
		Driver     string            `json:"Driver,omitempty"`
		DriverOpts map[string]string `json:"DriverOpts,omitempty"`
		Labels     map[string]string `json:"Labels,omitempty"`
	}
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	opts := []string{}
	if req.Driver != "" && req.Driver != "local" {
		opts = append(opts, "--driver", req.Driver)
	}
	for k, v := range req.Labels {
		opts = append(opts, "--label", k+"="+v)
	}
	for k, v := range req.DriverOpts {
		opts = append(opts, "--opt", k+"="+v)
	}
	out, err := s.WSL.VolumeCreate(req.Name, opts...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	obj, _ := parseJSON(out)
	if obj == nil {
		obj = map[string]any{}
	}
	if obj["Name"] == nil {
		obj["Name"] = req.Name
	}
	if obj["Driver"] == nil {
		obj["Driver"] = "local"
	}
	if obj["Mountpoint"] == nil {
		obj["Mountpoint"] = filepath.Join("/var/lib/wslc/volumes", str(obj["Name"]))
	}
	if obj["CreatedAt"] == nil {
		obj["CreatedAt"] = time.Now().UTC().Format(time.RFC3339)
	}
	c.JSON(http.StatusCreated, obj)
}

func (s *Server) volumeInspect(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := c.Param("name")
	out, err := s.WSL.VolumeInspect(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}
	obj, err := parseJSON(out)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, obj)
}

func (s *Server) volumeDelete(c *gin.Context) {
	if c.Request.Method != "DELETE" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := c.Param("name")
	force := c.Query("force") == "1" || c.Query("force") == "true"
	if _, err := s.WSL.VolumeRemove(name, force); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) volumesPrune(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := pruneFilterArgs(c.Query("filters"), "label", "label!", "all")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	out, err := s.WSL.VolumePrune(append([]string{"--force"}, filters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"VolumesDeleted": parsePrunedItems(out),
		"SpaceReclaimed": parseReclaimedSpace(out),
	})
}
