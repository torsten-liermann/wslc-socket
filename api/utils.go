package api

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jraylan/wslc-socket/common"
)

var apiHeader = map[string]string{
	"Api-Version":         API_VERSION,
	"Build-Version":       BUILD_VERSION,
	"Builder-Version":     BUILD_VERSION,
	"Cache-Control":       CACHE_CONTROL,
	"Docker-Experimental": DOCKER_EXPERIMENTAL,
	"Pragma":              PRAGMA,
	"Swarm":               SWARM,
}

func writeDefaultHeader(w func(string, string)) {
	for k := range apiHeader {
		w(k, apiHeader[k])
	}
}

// dockerStdioFrame wraps payload with the Docker stream multiplex header:
//
//	[1B stream type][3B zero][4B big-endian length][payload]
//
// streamType: 1=stdout, 2=stderr.
func dockerStdioFrame(streamType byte, payload []byte) []byte {
	hdr := make([]byte, 8)
	hdr[0] = streamType
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	return append(hdr, payload...)
}

// isHexID reports whether s is a 64-character lowercase hex string, which
// is the shape of Docker container/image IDs.
func isHexID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

// parseJSONLines parses either a JSON array or newline-delimited JSON
// objects from a wslc `ls --format json` output buffer.
func parseJSONLines(out string) ([]map[string]any, error) {
	trimmed := strings.TrimSpace(out)
	if trimmed == "" {
		return nil, nil
	}
	if trimmed[0] == '[' {
		var arr []map[string]any
		if err := json.Unmarshal([]byte(trimmed), &arr); err != nil {
			return nil, err
		}
		return arr, nil
	}
	var objs []map[string]any
	for _, line := range strings.Split(trimmed, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err == nil {
			objs = append(objs, obj)
		}
	}
	return objs, nil
}

// parseJSON parses a single object. `wslc ... inspect` prints a JSON array
// (like `docker inspect`), so an array yields its first element.
func parseJSON(out string) (map[string]any, error) {
	trimmed := strings.TrimSpace(out)
	if strings.HasPrefix(trimmed, "[") {
		var arr []map[string]any
		if err := json.Unmarshal([]byte(trimmed), &arr); err != nil {
			return nil, err
		}
		if len(arr) == 0 {
			return nil, fmt.Errorf("empty inspect result")
		}
		return arr[0], nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return nil, err
	}
	return obj, nil
}

// str returns v as a string regardless of underlying JSON type.
func str(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case nil:
		return ""
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

// lookupContainerName resolves a hex Docker ID to the wslc container name.
// If the ID isn't in the Store, we optimistically treat it as a literal
// wslc name (some clients pass names directly).
func (s *Server) lookupContainerName(id string) string {
	if name, ok := s.Store.Name(id); ok {
		return name
	}
	return id
}

// hijack takes over the underlying TCP/Unix connection for raw streaming
// (attach/exec). After hijack, gin no longer owns the connection.
func hijack(c *gin.Context) (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := c.Writer.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("hijack not supported")
	}
	conn, bufrw, err := hj.Hijack()
	if err != nil {
		return nil, nil, err
	}
	return conn, bufrw, nil
}

func normalizeLabels(v any) map[string]string {
	out := make(map[string]string)
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if s := str(val); s != "" || val != nil {
				out[k] = s
			}
		}
	case map[string]string:
		for k, val := range x {
			out[k] = val
		}
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" {
			return out
		}
		// A JSON object serialized as a string, e.g. "{\"a\":\"b\"}"
		if strings.HasPrefix(raw, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				return normalizeLabels(m)
			}
		}
		// A comma- or newline-separated list, e.g. "a=1,b=2"
		for _, part := range strings.FieldsFunc(raw, func(r rune) bool {
			return r == ',' || r == '\n'
		}) {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if k, val, ok := strings.Cut(part, "="); ok {
				out[strings.TrimSpace(k)] = strings.TrimSpace(val)
			}
		}
	}
	return out
}

func normalizeMounts(v any) []map[string]any {
	out := make([]map[string]any, 0)
	switch x := v.(type) {
	case []any:
		for _, item := range x {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
	case []map[string]any:
		out = append(out, x...)
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "[]" {
			return out
		}
		if strings.HasPrefix(raw, "[") {
			var arr []map[string]any
			if err := json.Unmarshal([]byte(raw), &arr); err == nil {
				return arr
			}
		}
	}
	return out
}

func normalizePorts(v any) []map[string]any {
	out := make([]map[string]any, 0)
	switch x := v.(type) {
	case []any:
		for _, item := range x {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
	case []map[string]any:
		out = append(out, x...)
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "[]" {
			return out
		}
		if strings.HasPrefix(raw, "[") {
			var arr []map[string]any
			if err := json.Unmarshal([]byte(raw), &arr); err == nil {
				return arr
			}
		}
	}
	return out
}

func normalizeNetworks(v any) map[string]any {
	out := make(map[string]any)
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if m, ok := val.(map[string]any); ok {
				out[k] = m
			} else {
				out[k] = map[string]any{}
			}
		}
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "{}" {
			return out
		}
		if strings.HasPrefix(raw, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				return normalizeNetworks(m)
			}
		}
	}
	return out
}
func normalizeStatus(v any) map[string]any {
	out := make(map[string]any)
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			out[k] = val
		}
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "{}" {
			return out
		}
		if strings.HasPrefix(raw, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				return m
			}
		}
	}
	return out
}
func normalizeVolumeObj(o map[string]any) map[string]any {
	if o == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(o))
	for k, v := range o {
		out[k] = v
	}
	out["Labels"] = normalizeStringMap(o["Labels"])
	out["Status"] = normalizeObjectMap(o["Status"])
	out["Options"] = normalizeStringMap(o["Options"])
	return out
}

// normalizeStringMap converts a map[string]any, map[string]string, JSON-encoded
// object string, or comma/newline-separated "k=v" string into map[string]string.
func normalizeStringMap(v any) map[string]string {
	out := make(map[string]string)
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if s := str(val); s != "" || val != nil {
				out[k] = s
			}
		}
	case map[string]string:
		for k, val := range x {
			out[k] = val
		}
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "{}" {
			return out
		}
		if strings.HasPrefix(raw, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				return normalizeStringMap(m)
			}
		}
		for _, part := range strings.FieldsFunc(raw, func(r rune) bool {
			return r == ',' || r == '\n'
		}) {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if k, val, ok := strings.Cut(part, "="); ok {
				out[strings.TrimSpace(k)] = strings.TrimSpace(val)
			}
		}
	}
	return out
}

// normalizeObjectMap ensures an arbitrary map field (such as Status, Options,
// IPAM, Networks, or Containers) is always a valid JSON object, never a string or nil.
func normalizeObjectMap(v any) map[string]any {
	out := make(map[string]any)
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			out[k] = val
		}
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "{}" {
			return out
		}
		if strings.HasPrefix(raw, "{") {
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				return m
			}
		}
	}
	return out
}

// normalizeObjectSlice ensures an array of objects (such as Mounts or Ports)
// is always a valid JSON array, never a string or nil.
func normalizeObjectSlice(v any) []map[string]any {
	out := make([]map[string]any, 0)
	switch x := v.(type) {
	case []any:
		for _, item := range x {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
	case []map[string]any:
		out = append(out, x...)
	case string:
		raw := strings.TrimSpace(x)
		if raw == "" || raw == "null" || raw == "[]" {
			return out
		}
		if strings.HasPrefix(raw, "[") {
			var arr []map[string]any
			if err := json.Unmarshal([]byte(raw), &arr); err == nil {
				return arr
			}
		}
	}
	return out
}

// createdUnix reads the creation time from a wslc list entry: either a
// numeric "Created" or a "CreatedAt" string like "2026-12-03 23:55:05 -0300 BRT".
func createdUnix(o map[string]any) int64 {
	if n, ok := o["Created"].(float64); ok {
		return int64(n)
	}
	s := str(o["CreatedAt"])
	for _, layout := range []string{"2006-01-02 15:04:05 -0700 MST", "2006-01-02 15:04:05 -0700", time.RFC3339Nano} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.Unix()
		}
	}
	return 0
}

// unquoteCommand drops the quotes wslc puts around Command in list output;
// Docker clients add their own when printing it.
func unquoteCommand(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if u, err := strconv.Unquote(s); err == nil {
			return u
		}
		return s[1 : len(s)-1]
	}
	return s
}

// parseContainerPorts converts wslc container list Ports into Docker API Port
// objects. wslc container ls --format json emits a comma-separated summary
// string such as "127.0.0.1:18091->80/tcp, 8080/tcp" rather than JSON objects.
func parseContainerPorts(v any) []map[string]any {
	if arr := normalizeObjectSlice(v); len(arr) > 0 {
		return arr
	}
	raw, ok := v.(string)
	if !ok {
		return []map[string]any{}
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" || raw == "[]" {
		return []map[string]any{}
	}
	out := make([]map[string]any, 0)
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if hostPart, containerPart, hasArrow := strings.Cut(entry, "->"); hasArrow {
			hostIP, hostRange, ok := splitHostPortRange(strings.TrimSpace(hostPart))
			if !ok {
				continue
			}
			privRange, proto := splitPortProto(strings.TrimSpace(containerPart))
			pubStart, pubEnd, ok1 := parsePortRange(hostRange)
			privStart, privEnd, ok2 := parsePortRange(privRange)
			if !ok1 || !ok2 || (pubEnd-pubStart) != (privEnd-privStart) {
				continue
			}
			for i := 0; i <= privEnd-privStart; i++ {
				p := map[string]any{
					"PrivatePort": privStart + i,
					"PublicPort":  pubStart + i,
					"Type":        proto,
				}
				if hostIP != "" {
					p["IP"] = hostIP
				}
				out = append(out, p)
			}
		} else {
			privRange, proto := splitPortProto(entry)
			privStart, privEnd, ok := parsePortRange(privRange)
			if !ok {
				continue
			}
			for port := privStart; port <= privEnd; port++ {
				out = append(out, map[string]any{
					"PrivatePort": port,
					"Type":        proto,
				})
			}
		}
	}
	return out
}

func splitHostPortRange(s string) (ip, portRange string, ok bool) {
	if strings.HasPrefix(s, "[") {
		end := strings.IndexByte(s, ']')
		if end < 0 || end+2 > len(s) || s[end+1] != ':' {
			return "", "", false
		}
		return s[1:end], s[end+2:], true
	}
	idx := strings.LastIndexByte(s, ':')
	if idx < 0 {
		return "", s, true
	}
	return s[:idx], s[idx+1:], true
}

func splitPortProto(s string) (portRange, proto string) {
	portRange, proto, hasProto := strings.Cut(s, "/")
	if !hasProto || proto == "" {
		proto = "tcp"
	}
	return strings.TrimSpace(portRange), strings.TrimSpace(proto)
}

func parsePortRange(s string) (start, end int, ok bool) {
	s = strings.TrimSpace(s)
	if a, b, isRange := strings.Cut(s, "-"); isRange {
		p1, err1 := strconv.Atoi(strings.TrimSpace(a))
		p2, err2 := strconv.Atoi(strings.TrimSpace(b))
		if err1 != nil || err2 != nil || p1 < 0 || p2 < p1 || p2 > 65535 {
			return 0, 0, false
		}
		return p1, p2, true
	}
	p, err := strconv.Atoi(s)
	if err != nil || p < 0 || p > 65535 {
		return 0, 0, false
	}
	return p, p, true
}

func normalizeContainerSummary(o map[string]any) gin.H {
	name := str(o["Name"])
	if name == "" {
		name = str(o["Names"])
	}
	if name == "" {
		name = str(o["ID"])
	}
	id := common.Sha256Hex(name)
	names := []string{"/" + name}
	if list, ok := o["Names"].([]any); ok && len(list) > 0 {
		names = names[:0]
		for _, n := range list {
			names = append(names, str(n))
		}
	}
	networks := normalizeObjectMap(o["Networks"])
	for k, v := range networks {
		if _, ok := v.(map[string]any); !ok {
			networks[k] = map[string]any{}
		}
	}
	return gin.H{
		"Id":       id,
		"Names":    names,
		"Image":    str(o["Image"]),
		"ImageID":  str(o["ImageID"]),
		"Command":  unquoteCommand(str(o["Command"])),
		"Created":  createdUnix(o),
		"Status":   str(o["Status"]),
		"State":    str(o["State"]),
		"Ports":    parseContainerPorts(o["Ports"]),
		"Labels":   normalizeStringMap(o["Labels"]),
		"Networks": networks,
		"Mounts":   normalizeObjectSlice(o["Mounts"]),
	}
}

// networkSummaryKeys maps the fields of `wslc network ls --format json`, the
// CLI's summary, to their names in the API's Network object.
var networkSummaryKeys = map[string]string{
	"ID":        "Id",
	"CreatedAt": "Created",
	"IPv4":      "EnableIPv4",
	"IPv6":      "EnableIPv6",
}

// networkBoolKeys are the API's boolean Network fields. The CLI summary
// prints them as "true"/"false", which Docker clients refuse to decode.
var networkBoolKeys = []string{"Internal", "Attachable", "Ingress", "ConfigOnly", "EnableIPv4", "EnableIPv6"}

// normalizeNetworkObj turns either a `network inspect` object or a
// `network ls` summary line into the API's Network object.
func normalizeNetworkObj(o map[string]any) map[string]any {
	if o == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(o))
	for k, v := range o {
		out[k] = v
	}
	for from, to := range networkSummaryKeys {
		if v, ok := out[from]; ok {
			delete(out, from)
			if _, has := out[to]; !has {
				out[to] = v
			}
		}
	}
	for _, k := range networkBoolKeys {
		if v, ok := out[k]; ok {
			out[k] = boolValue(v)
		}
	}
	if s, ok := out["Created"].(string); ok {
		out["Created"] = rfc3339(s)
	}
	out["Labels"] = normalizeStringMap(o["Labels"])
	out["Options"] = normalizeStringMap(o["Options"])
	out["IPAM"] = normalizeObjectMap(o["IPAM"])
	out["Containers"] = normalizeObjectMap(o["Containers"])
	return out
}

// boolValue reads a JSON bool that may arrive as a string.
func boolValue(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		b, _ := strconv.ParseBool(strings.TrimSpace(x))
		return b
	}
	return false
}

// rfc3339 rewrites a CLI timestamp such as "2026-12-04 03:56:26.517740956
// +0000 UTC" in the RFC 3339 form the API uses; anything else is returned
// as is.
func rfc3339(s string) string {
	for _, layout := range []string{"2006-01-02 15:04:05.999999999 -0700 MST", "2006-01-02 15:04:05.999999999 -0700"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.Format(time.RFC3339Nano)
		}
	}
	return s
}

// filterArgs turns the API's `filters` query parameter into wslc
// `--filter key=value` options. Docker sends {"key":{"value":true}}; old
// clients send {"key":["value"]}. Repeating a key means OR in both.
func filterArgs(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var byKey map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &byKey); err != nil {
		return nil, fmt.Errorf("invalid filters: %w", err)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var args []string
	for _, k := range keys {
		var values []string
		var set map[string]bool
		if err := json.Unmarshal(byKey[k], &set); err == nil {
			for v, on := range set {
				if on {
					values = append(values, v)
				}
			}
		} else if err := json.Unmarshal(byKey[k], &values); err != nil {
			return nil, fmt.Errorf("invalid filters: %q is neither an object nor a list", k)
		}
		sort.Strings(values)
		for _, v := range values {
			args = append(args, "--filter", k+"="+v)
		}
	}
	return args, nil
}
