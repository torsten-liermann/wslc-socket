package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

// parseFilters decodes Docker's JSON `filters` query parameter into a map from
// filter key to its sorted active values. Keys present in the JSON object are
// always retained in the returned map (even when their value set is empty) so
// callers can reject unknown filter keys before invoking wslc.
func parseFilters(raw string) (map[string][]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var byKey map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &byKey); err != nil {
		return nil, fmt.Errorf("invalid filters: %w", err)
	}
	parsed := make(map[string][]string, len(byKey))
	for k, rawVal := range byKey {
		var values []string
		var set map[string]bool
		if err := json.Unmarshal(rawVal, &set); err == nil {
			for v, on := range set {
				if on {
					values = append(values, v)
				}
			}
		} else if err := json.Unmarshal(rawVal, &values); err != nil {
			return nil, fmt.Errorf("invalid filters: %q is neither an object nor a list", k)
		}
		sort.Strings(values)
		parsed[k] = values
	}
	return parsed, nil
}

// pruneFilterArgs validates Docker's `filters` query parameter against allowed
// filter keys and turns it into `wslc ... prune --filter key=value` options.
// Unknown keys or invalid boolean/until values return an error so the handler
// responds with 400 Bad Request instead of pruning unfiltered resources.
func pruneFilterArgs(raw string, allowed ...string) ([]string, error) {
	parsed, err := parseFilters(raw)
	if err != nil {
		return nil, err
	}
	return buildPruneFilterArgs(parsed, allowed...)
}

func buildPruneFilterArgs(parsed map[string][]string, allowed ...string) ([]string, error) {
	if len(parsed) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(parsed))
	for k := range parsed {
		if !slices.Contains(allowed, k) {
			return nil, fmt.Errorf("invalid filter '%s'", k)
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var args []string
	for _, k := range keys {
		values := parsed[k]
		switch k {
		case "dangling", "all":
			var chosen string
			for _, v := range values {
				b, err := strconv.ParseBool(strings.TrimSpace(v))
				if err != nil {
					return nil, fmt.Errorf("invalid filter '%s=%s'", k, v)
				}
				norm := strconv.FormatBool(b)
				if chosen != "" && chosen != norm {
					return nil, fmt.Errorf("invalid filter '%s=%s'", k, v)
				}
				chosen = norm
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

// pruneErrorStatus maps wslc/dockerd filter-validation errors to 400 Bad Request
// and all other prune failures to 500 Internal Server Error.
func pruneErrorStatus(err error) int {
	msg := strings.ToLower(err.Error())
	for _, token := range []string{
		"invalid filter",
		"failed to parse value as time or duration",
		"more than one until filter",
		"e_invalidarg",
	} {
		if strings.Contains(msg, token) {
			return http.StatusBadRequest
		}
	}
	return http.StatusInternalServerError
}

// parsePrunedItems reads the deleted resource names/IDs emitted by `wslc
// container/network/volume prune` (lines between a trailing-colon header and
// the following blank line). Always returns a non-nil slice.
func parsePrunedItems(out string) []string {
	items := []string{}
	lines := strings.Split(strings.ReplaceAll(out, "\r\n", "\n"), "\n")
	inBlock := false
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if !inBlock {
			if strings.HasSuffix(line, ":") {
				inBlock = true
			}
			continue
		}
		if line == "" {
			break
		}
		items = append(items, line)
	}
	return items
}

// parsePrunedImages reads the untagged/deleted entries emitted by `wslc image
// prune`. Always returns a non-nil slice.
func parsePrunedImages(out string) []gin.H {
	items := []gin.H{}
	for _, line := range parsePrunedItems(out) {
		prefix, val, ok := strings.Cut(line, ":")
		if !ok {
			items = append(items, gin.H{"Deleted": line})
			continue
		}
		val = strings.TrimSpace(val)
		if val == "" {
			continue
		}
		key := "Deleted"
		lowerPrefix := strings.ToLower(strings.TrimSpace(prefix))
		if strings.Contains(lowerPrefix, "untag") || (!strings.HasPrefix(val, "sha256:") && strings.Contains(val, ":")) {
			key = "Untagged"
		}
		items = append(items, gin.H{key: val})
	}
	return items
}

// parseReclaimedSpace reads the trailing reclaimed-space line printed by
// `wslc container/volume/image prune` (regardless of CLI locale).
func parseReclaimedSpace(out string) int64 {
	lines := strings.Split(strings.ReplaceAll(out, "\r\n", "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		_, val, ok := strings.Cut(line, ":")
		if !ok {
			return 0
		}
		val = strings.ReplaceAll(strings.TrimSpace(val), ",", ".")
		return parseHumanSize(val)
	}
	return 0
}
