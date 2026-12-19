package api

import (
	"bufio"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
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

func writeJSONEvent(w io.Writer, flusher http.Flusher, payload gin.H) {
	b, _ := json.Marshal(payload)
	b = append(b, '\n')
	_, _ = w.Write(b)
	if flusher != nil {
		flusher.Flush()
	}
}

func randomContainerName() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "wslc-" + hex.EncodeToString(b[:])
}

func closeWrite(conn net.Conn) {
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

// wslcErrorStatus maps WSLC's language-independent Win32/WSLC error codes
// to the corresponding Docker Engine HTTP status code.
func wslcErrorStatus(msg string) int {
	switch {
	case strings.Contains(msg, "WSLC_E_IMAGE_NOT_FOUND"),
		strings.Contains(msg, "WSLC_E_CONTAINER_NOT_FOUND"),
		strings.Contains(msg, "ERROR_PATH_NOT_FOUND"):
		return http.StatusNotFound
	case strings.Contains(msg, "ERROR_ALREADY_EXISTS"),
		strings.Contains(msg, "ERROR_SHARING_VIOLATION"):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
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

// spoolTempFile copies r into a temporary file rewound to offset 0. wslc
// fails with unexpected EOF on larger tar streams when reading stdin from a
// pipe on Windows; passing an *os.File hands a real file handle to the child.
func spoolTempFile(pattern string, r io.Reader) (*os.File, func(), error) {
	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() {
		f.Close()
		os.Remove(f.Name())
	}
	if _, err := io.Copy(f, r); err != nil {
		cleanup()
		return nil, nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, nil, err
	}
	return f, cleanup, nil
}

// containerRowName returns the container name or ID from a wslc list row.
func containerRowName(o map[string]any) string {
	if list, ok := o["Names"].([]any); ok && len(list) > 0 {
		if n := strings.TrimPrefix(str(list[0]), "/"); n != "" {
			return n
		}
	}
	for _, key := range []string{"Names", "Name", "ID", "Id"} {
		if s, ok := o[key].(string); ok {
			if n := strings.TrimPrefix(s, "/"); n != "" {
				return n
			}
		}
	}
	return ""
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
		for _, part := range splitTopLevelLabels(raw) {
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

// splitTopLevelLabels splits a comma- or newline-separated label string while
// ignoring commas inside JSON objects/arrays or quoted strings (such as
// com.microsoft.wsl.container.metadata={...}).
func splitTopLevelLabels(raw string) []string {
	var parts []string
	start, depth := 0, 0
	inQuotes, escaped := false, false
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if escaped {
			escaped = false
			continue
		}
		if inQuotes {
			if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inQuotes = false
			}
			continue
		}
		switch ch {
		case '"':
			inQuotes = true
		case '{', '[':
			depth++
		case '}', ']':
			if depth > 0 {
				depth--
			}
		case ',', '\n':
			if depth == 0 {
				parts = append(parts, raw[start:i])
				start = i + 1
			}
		}
	}
	if start <= len(raw) {
		parts = append(parts, raw[start:])
	}
	return parts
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
		for _, part := range splitTopLevelLabels(raw) {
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
	raw, _ := v.(string)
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
		hostPart, containerPart, hasArrow := strings.Cut(entry, "->")
		if !hasArrow {
			containerPart, hostPart = entry, ""
		}
		privRange, proto, hasProto := strings.Cut(strings.TrimSpace(containerPart), "/")
		if !hasProto || proto == "" {
			proto = "tcp"
		}
		privStart, privEnd, ok := parsePortRange(privRange)
		if !ok {
			continue
		}
		if !hasArrow {
			for port := privStart; port <= privEnd; port++ {
				out = append(out, map[string]any{"PrivatePort": port, "Type": proto})
			}
			continue
		}
		hostIP, hostRange := "", strings.TrimSpace(hostPart)
		if strings.Contains(hostRange, ":") {
			var err error
			if hostIP, hostRange, err = net.SplitHostPort(hostRange); err != nil {
				continue
			}
		}
		pubStart, pubEnd, ok := parsePortRange(hostRange)
		if !ok || (pubEnd-pubStart) != (privEnd-privStart) {
			continue
		}
		for i := 0; i <= privEnd-privStart; i++ {
			p := map[string]any{"PrivatePort": privStart + i, "PublicPort": pubStart + i, "Type": proto}
			if hostIP != "" {
				p["IP"] = hostIP
			}
			out = append(out, p)
		}
	}
	return out
}

func parsePortRange(s string) (start, end int, ok bool) {
	a, b, isRange := strings.Cut(strings.TrimSpace(s), "-")
	p1, err := strconv.Atoi(strings.TrimSpace(a))
	if err != nil || p1 < 0 || p1 > 65535 {
		return 0, 0, false
	}
	if !isRange {
		return p1, p1, true
	}
	p2, err := strconv.Atoi(strings.TrimSpace(b))
	if err != nil || p2 < p1 || p2 > 65535 {
		return 0, 0, false
	}
	return p1, p2, true
}

func normalizeContainerSummary(o map[string]any) gin.H {
	name := containerRowName(o)
	id := common.Sha256Hex(name)
	names := []string{"/" + name}
	if list, ok := o["Names"].([]any); ok && len(list) > 0 {
		names = names[:0]
		for _, n := range list {
			names = append(names, str(n))
		}
	}
	networks := parseContainerNetworks(o["Networks"])
	labels := normalizeStringMap(o["Labels"])
	imageID := str(o["ImageID"])
	if imageID == "" {
		imageID = labels["com.docker.compose.image"]
	}
	return gin.H{
		"Id":              id,
		"Names":           names,
		"Image":           str(o["Image"]),
		"ImageID":         imageID,
		"Command":         unquoteCommand(str(o["Command"])),
		"Created":         createdUnix(o),
		"Status":          str(o["Status"]),
		"State":           str(o["State"]),
		"Ports":           parseContainerPorts(o["Ports"]),
		"Labels":          labels,
		"Networks":        networks,
		"NetworkSettings": map[string]any{"Networks": networks},
		"Mounts":          normalizeObjectSlice(o["Mounts"]),
	}
}

// parseContainerNetworks turns wslc container list Networks (either a map or a
// comma-separated list of network names like "proj_default,extra") into the
// Docker API map of network name -> endpoint summary object.
func parseContainerNetworks(v any) map[string]any {
	networks := normalizeObjectMap(v)
	if len(networks) == 0 {
		if raw, ok := v.(string); ok {
			for _, part := range strings.Split(raw, ",") {
				n := strings.TrimSpace(part)
				if n != "" && n != "null" && n != "{}" && !strings.HasPrefix(n, "{") {
					networks[n] = map[string]any{}
				}
			}
		}
	}
	for k, val := range networks {
		if _, ok := val.(map[string]any); !ok {
			networks[k] = map[string]any{}
		}
	}
	return networks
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

// parseFilters decodes Docker's JSON `filters` query parameter into a map from
// filter key to its sorted active values. Keys present in the JSON object are
// retained even when their value set is empty so callers can reject unknown keys.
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

// filterArgs turns the API's `filters` query parameter into wslc
// `--filter key=value` options. Docker sends {"key":{"value":true}}; old
// clients send {"key":["value"]}. Repeating a key means OR in both.
func filterArgs(raw string) ([]string, error) {
	parsed, err := parseFilters(raw)
	if err != nil || len(parsed) == 0 {
		return nil, err
	}
	var args []string
	for _, k := range slices.Sorted(maps.Keys(parsed)) {
		for _, v := range parsed[k] {
			args = append(args, "--filter", k+"="+v)
		}
	}
	return args, nil
}
