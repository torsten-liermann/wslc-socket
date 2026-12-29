package api

import (
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
)

// imageSummaries lists images in the shape of the API's ImageSummary, for
// /images/json and /system/df. opts are extra `wslc image ls` options.
//
// `wslc image ls --format json` is the CLI's view: one row per tag, a short
// ID, and Size and Containers as human text ("8.43MB", "3"). So the rows are
// grouped by ID, and the full ID, exact size, digests and labels come from a
// single `image inspect` of every ID. If inspect fails, the rows alone still
// make a usable summary.
func (s *Server) imageSummaries(opts ...string) ([]gin.H, error) {
	out, err := s.WSL.ImageList(append([]string{"--format", "json"}, opts...)...)
	if err != nil {
		return nil, err
	}
	rows, _ := parseJSONLines(out)

	type image struct {
		row  map[string]any
		tags []string
	}
	var order []string
	byID := map[string]*image{}
	for _, row := range rows {
		id := str(row["ID"])
		if id == "" {
			id = str(row["Id"])
		}
		tag := rowTag(row)
		if id == "" {
			id = common.Sha256Hex(tag)
		}
		img, ok := byID[id]
		if !ok {
			img = &image{row: row}
			byID[id] = img
			order = append(order, id)
		}
		if tag != "" {
			img.tags = append(img.tags, tag)
		}
	}

	inspected := map[string]map[string]any{}
	if len(order) > 0 {
		if full, err := s.WSL.ImageInspectAll(order...); err == nil {
			objs, _ := parseJSONLines(full)
			for _, o := range objs {
				inspected[shortImageID(str(o["Id"]))] = o
			}
		}
	}

	result := make([]gin.H, 0, len(order))
	for _, id := range order {
		img := byID[id]
		result = append(result, imageSummary(img.row, img.tags, inspected[shortImageID(id)]))
	}
	return result, nil
}

// imageSummary builds one ImageSummary from a list row, the tags of all its
// rows, and the image's inspect object (nil if there is none).
func imageSummary(row map[string]any, tags []string, insp map[string]any) gin.H {
	id := str(row["ID"])
	if id == "" {
		id = str(row["Id"])
	}
	size := sizeValue(row["Size"])
	created := createdUnix(row)
	digests := []string{}
	labels := map[string]string{}
	parent := str(row["ParentId"])
	if insp != nil {
		if full := str(insp["Id"]); full != "" {
			id = full
		}
		if n, ok := insp["Size"].(float64); ok {
			size = int64(n)
		}
		if t, err := time.Parse(time.RFC3339Nano, str(insp["Created"])); err == nil {
			created = t.Unix()
		}
		if rd, ok := insp["RepoDigests"].([]any); ok {
			for _, d := range rd {
				digests = append(digests, str(d))
			}
		}
		if rt, ok := insp["RepoTags"].([]any); ok && len(rt) > 0 {
			tags = tags[:0]
			for _, t := range rt {
				tags = append(tags, str(t))
			}
		}
		if cfg, ok := insp["Config"].(map[string]any); ok {
			labels = normalizeStringMap(cfg["Labels"])
		}
		parent = str(insp["Parent"])
	}
	if len(tags) == 0 {
		tags = []string{"<none>:<none>"}
	}
	containers := int64(-1)
	if n, err := strconv.ParseInt(str(row["Containers"]), 10, 64); err == nil {
		containers = n
	}
	return gin.H{
		"Id":          id,
		"ParentId":    parent,
		"RepoTags":    tags,
		"RepoDigests": digests,
		"Created":     created,
		"Size":        size,
		"SharedSize":  -1,
		"VirtualSize": size,
		"Labels":      labels,
		"Containers":  containers,
	}
}

// rowTag is "repo:tag" for a list row, or "" for an untagged image.
func rowTag(row map[string]any) string {
	repo, tag := str(row["Repository"]), str(row["Tag"])
	if repo == "" || repo == "<none>" || tag == "" || tag == "<none>" {
		return ""
	}
	return repo + ":" + tag
}

// shortImageID reduces "sha256:3ea06e4cb95e72..." or "3ea06e4cb95e" to the
// 12-character form the list prints.
func shortImageID(id string) string {
	id = strings.TrimPrefix(id, "sha256:")
	if len(id) > 12 {
		id = id[:12]
	}
	return id
}

// sizeValue reads a size given either as a number of bytes or as the CLI's
// human text, which uses decimal units ("8.43MB" is 8,430,000 bytes).
func sizeValue(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case string:
		return parseHumanSize(x)
	}
	return 0
}

func parseHumanSize(s string) int64 {
	s = strings.TrimSpace(s)
	s = strings.Replace(s, "e+03", "000", 1) // wslc rounds 999.9kB to "1e+03kB"
	i := strings.IndexFunc(s, func(r rune) bool { return (r < '0' || r > '9') && r != '.' })
	num, unit := s, ""
	if i >= 0 {
		num, unit = s[:i], strings.ToLower(strings.TrimSpace(s[i:]))
	}
	n, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0
	}
	mult := map[string]float64{
		"": 1, "b": 1, "kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12, "pb": 1e15,
		"kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
	}[unit]
	return int64(n * mult)
}
