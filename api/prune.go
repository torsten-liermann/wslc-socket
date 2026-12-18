package api

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

func (s *Server) runPrune(c *gin.Context, allowed []string, fn func(...string) (string, error)) (string, bool) {
	if c.Request.Method != "POST" {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"message": ERROR_405})
		return "", false
	}
	parsed, err := parseFilters(c.Query("filters"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return "", false
	}
	filters, err := buildPruneFilterArgs(parsed, allowed...)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": err.Error()})
		return "", false
	}
	out, err := fn(append([]string{"--force"}, filters...)...)
	if err != nil {
		c.JSON(pruneErrorStatus(err), gin.H{"message": err.Error()})
		return "", false
	}
	return out, true
}

func buildPruneFilterArgs(parsed map[string][]string, allowed ...string) ([]string, error) {
	var args []string
	for _, k := range slices.Sorted(maps.Keys(parsed)) {
		if !slices.Contains(allowed, k) {
			return nil, fmt.Errorf("invalid filter '%s'", k)
		}
		values := parsed[k]
		switch k {
		case "dangling", "all":
			var chosen string
			for _, v := range values {
				b, err := strconv.ParseBool(strings.TrimSpace(v))
				if err != nil {
					return nil, fmt.Errorf("invalid filter '%s=%s'", k, v)
				}
				if norm := strconv.FormatBool(b); chosen != "" && chosen != norm {
					return nil, fmt.Errorf("invalid filter '%s=%s'", k, v)
				} else {
					chosen = norm
				}
			}
			if chosen != "" {
				args = append(args, "--filter", k+"="+chosen)
			}
		case "until":
			unique := slices.Compact(slices.Clone(values))
			if len(unique) > 1 {
				return nil, fmt.Errorf("more than one until filter specified")
			}
			for _, v := range unique {
				args = append(args, "--filter", k+"="+v)
			}
		default:
			for _, v := range values {
				args = append(args, "--filter", k+"="+v)
			}
		}
	}
	return args, nil
}

func pruneErrorStatus(err error) int {
	msg := strings.ToLower(err.Error())
	for _, tok := range []string{"invalid filter", "failed to parse value as time or duration", "more than one until filter", "e_invalidarg"} {
		if strings.Contains(msg, tok) {
			return http.StatusBadRequest
		}
	}
	return http.StatusInternalServerError
}

func parsePrunedItems(out string) []string {
	items := []string{}
	inBlock := false
	for _, raw := range strings.Split(strings.ReplaceAll(out, "\r\n", "\n"), "\n") {
		line := strings.TrimSpace(raw)
		if !inBlock {
			inBlock = strings.HasSuffix(line, ":")
			continue
		}
		if line == "" {
			break
		}
		items = append(items, line)
	}
	return items
}

func parsePrunedImages(out string) []gin.H {
	items := []gin.H{}
	for _, line := range parsePrunedItems(out) {
		if strings.HasPrefix(line, "sha256:") {
			items = append(items, gin.H{"Deleted": line})
			continue
		}
		prefix, val, ok := strings.Cut(line, ":")
		if !ok {
			items = append(items, gin.H{"Deleted": line})
			continue
		}
		if val = strings.TrimSpace(val); val == "" {
			continue
		}
		key := "Deleted"
		if strings.Contains(strings.ToLower(strings.TrimSpace(prefix)), "untag") ||
			(!strings.HasPrefix(val, "sha256:") && strings.Contains(val, ":")) {
			key = "Untagged"
		}
		items = append(items, gin.H{key: val})
	}
	return items
}

func parseReclaimedSpace(out string) int64 {
	lines := strings.Split(strings.ReplaceAll(out, "\r\n", "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if line := strings.TrimSpace(lines[i]); line != "" {
			if _, val, ok := strings.Cut(line, ":"); ok {
				return parseHumanSize(strings.ReplaceAll(strings.TrimSpace(val), ",", "."))
			}
			return 0
		}
	}
	return 0
}
