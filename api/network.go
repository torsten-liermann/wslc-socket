package api

import (
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
)

func (s *Server) networksList(c *gin.Context) {
	writeDefaultHeader(c.Header)
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := filterArgs(c.Query("filters"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	out, err := s.WSL.NetworkList(append([]string{"--format", "json"}, filters...)...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	rawObjs, _ := parseJSONLines(out)
	// `ls` gives only the CLI's summary (short ID, no IPAM or Options);
	// `inspect` has the whole Network object, so ask for all of them at once.
	// If that fails (a network went away in between), the summary will do.
	names := make([]string, 0, len(rawObjs))
	for _, o := range rawObjs {
		if n := str(o["Name"]); n != "" {
			names = append(names, n)
		}
	}
	if len(names) > 0 {
		if full, err := s.WSL.NetworkInspectAll(names...); err == nil {
			if fullObjs, err := parseJSONLines(full); err == nil && len(fullObjs) == len(names) {
				rawObjs = fullObjs
			}
		}
	}
	objs := make([]map[string]any, 0, len(rawObjs))
	for _, o := range rawObjs {
		objs = append(objs, normalizeNetworkObj(o))
	}
	c.JSON(http.StatusOK, objs)
}

func (s *Server) networkInspect(c *gin.Context) {
	if c.Request.Method != "GET" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := c.Param("id")
	out, err := s.WSL.NetworkInspect(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"message": ERROR_404})
		return
	}
	obj, err := parseJSON(out)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, normalizeNetworkObj(obj))
}

func (s *Server) networkCreate(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	var req struct {
		Name       string            `json:"Name"`
		Driver     string            `json:"Driver,omitempty"`
		Internal   bool              `json:"Internal,omitempty"`
		Attachable bool              `json:"Attachable,omitempty"`
		IPAM       *ipam             `json:"IPAM,omitempty"`
		Options    map[string]string `json:"Options,omitempty"`
		Labels     map[string]string `json:"Labels,omitempty"`
	}
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	opts := []string{}
	if req.Driver != "" && req.Driver != "bridge" {
		opts = append(opts, "--driver", req.Driver)
	}
	if req.Internal {
		opts = append(opts, "--internal")
	}
	if req.Attachable {
		opts = append(opts, "--attachable")
	}
	for k, v := range req.Options {
		opts = append(opts, "--opt", k+"="+v)
	}
	for k, v := range req.Labels {
		opts = append(opts, "--label", k+"="+v)
	}
	if req.IPAM != nil {
		for _, cfg := range req.IPAM.Config {
			if cfg.Subnet != "" {
				opts = append(opts, "--subnet", cfg.Subnet)
			}
			if cfg.Gateway != "" {
				opts = append(opts, "--gateway", cfg.Gateway)
			}
		}
	}
	out, err := s.WSL.NetworkCreate(req.Name, opts...)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	// wslc prints just the name; the ID comes from inspect.
	id := ""
	if obj, err := parseJSON(out); err == nil {
		id = str(obj["Id"])
	}
	if id == "" {
		if full, err := s.WSL.NetworkInspect(req.Name); err == nil {
			if obj, err := parseJSON(full); err == nil {
				id = str(obj["Id"])
			}
		}
	}
	if id == "" {
		id = common.Sha256Hex(req.Name)
	}
	c.JSON(http.StatusCreated, gin.H{
		"Id":      id,
		"Warning": "",
	})
}

type ipam struct {
	Config []ipamConfig `json:"Config,omitempty"`
}

type ipamConfig struct {
	Subnet  string `json:"Subnet,omitempty"`
	Gateway string `json:"Gateway,omitempty"`
}

func (s *Server) networkDelete(c *gin.Context) {
	if c.Request.Method != "DELETE" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	name := c.Param("id")
	if _, err := s.WSL.NetworkRemove(name); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) networkConnect(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	network := c.Param("id")
	var req struct {
		Container      string         `json:"Container"`
		EndpointConfig map[string]any `json:"EndpointConfig,omitempty"`
	}
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	containerName := s.lookupContainerName(req.Container)
	opts := []string{}
	if aliases, ok := req.EndpointConfig["Aliases"].([]any); ok {
		for _, a := range aliases {
			opts = append(opts, "--alias", str(a))
		}
	}
	if _, err := s.WSL.NetworkConnect(network, containerName, opts...); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusOK)
}

func (s *Server) networkDisconnect(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	network := c.Param("id")
	var req struct {
		Container string `json:"Container"`
		Force     bool   `json:"Force,omitempty"`
	}
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	containerName := s.lookupContainerName(req.Container)
	opts := []string{}
	if req.Force {
		opts = append(opts, "--force")
	}
	if _, err := s.WSL.NetworkDisconnect(network, containerName, opts...); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": err.Error()})
		return
	}
	c.Status(http.StatusOK)
}

func (s *Server) networksPrune(c *gin.Context) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return
	}
	filters, err := pruneFilterArgs(c.Query("filters"), "until", "label", "label!")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return
	}
	out, err := s.WSL.NetworkPrune(append([]string{"--force"}, filters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"NetworksDeleted": parsePrunedItems(out),
	})
}
