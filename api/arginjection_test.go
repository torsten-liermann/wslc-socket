package api

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jraylan/wslc-socket/internal/fakewslc"
	"github.com/jraylan/wslc-socket/storage"
)

// These tests send a value that looks like an option through every input of
// every route and check where it ends up on the wslc command line. Routes and
// query parameters are discovered, so new ones are covered without being
// listed here.

const canary = "--canary"

// spaced would become several arguments, one of them an option, if anything
// on the way to wslc split it or mishandled its quotes.
const spaced = `web --canary" --canary \`

// wslcFlags are the options the server passes, by whether they take a value.
// wslc 3.0.5 was checked to consume the next argument as the value even if it
// starts with a dash. Check that again before adding an option here.
var wslcFlags = map[string]bool{
	"--build-arg": true, "--cap-add": true, "--cap-drop": true, "--cpus": true,
	"--driver": true, "--entrypoint": true, "--env": true, "--file": true, "--filter": true,
	"--format": true, "--gateway": true, "--health-cmd": true, "--health-interval": true,
	"--health-retries": true, "--health-start-period": true, "--health-timeout": true,
	"--hostname": true, "--input": true, "--ip": true, "--label": true, "--limit": true,
	"--memory": true, "--mount": true, "--name": true, "--network": true, "--network-alias": true,
	"--opt": true, "--output": true, "--progress": true, "--publish": true, "--resize": true,
	"--restart": true, "--session": true, "--signal": true, "--since": true, "--stop-signal": true,
	"--subnet": true, "--tag": true, "--tail": true, "--target": true, "--time": true,
	"--tmpfs": true, "--until": true, "--user": true, "--workdir": true,

	"--all": false, "--attachable": false, "--details": false, "--follow": false, "--force": false,
	"--interactive": false, "--internal": false, "--no-cache": false, "--no-healthcheck": false,
	"--publish-all": false, "--pull": false, "--size": false, "--timestamps": false, "--tty": false,
	"--version": false, "--volumes": false,
}

// injectedOption reads a command line the way wslc does and returns the first
// argument it would take for an option the server never meant to pass.
func injectedOption(args []string) string {
	opt, _ := scanArgs(args)
	return opt
}

// brokenValue returns an argument that holds only a part of the spaced value.
func brokenValue(args []string) string {
	_, end := scanArgs(args)
	for _, arg := range args[:end] {
		inCSV := strings.ReplaceAll(spaced, `"`, `""`)
		if strings.Contains(arg, canary) && !strings.Contains(arg, spaced) && !strings.Contains(arg, inCSV) {
			return arg
		}
	}
	return ""
}

// scanArgs also returns where the arguments meant for wslc itself end.
func scanArgs(args []string) (injected string, end int) {
	runsCommand := len(args) > 1 && args[0] == "container" && (args[1] == "create" || args[1] == "exec")
	positionals := 0
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "-" || !strings.HasPrefix(arg, "-") {
			// The group and the verb count too. What follows the image or the
			// container belongs to the command that runs inside it.
			if positionals++; runsCommand && positionals == 3 {
				return "", i + 1
			}
			continue
		}
		takesValue, known := wslcFlags[arg]
		if !known {
			return arg, i + 1
		}
		if takesValue {
			i++
		}
	}
	return "", len(args)
}

func TestInjectedOptionDetector(t *testing.T) {
	for line, want := range map[string]string{
		"image save --output f alpine":                            "",
		"image save --output f --canary":                          canary,
		"image save --output --canary alpine":                     "",
		"container create --name --canary alpine":                 "",
		"container create --name web --canary alpine":             canary,
		"container create --name web alpine sh --canary":          "",
		"container exec --user --canary web ls --canary":          "",
		"container exec --canary ls":                              canary,
		"container cp - web:/x":                                   "",
		"container rm --force --canary":                           canary,
		"container logs --tail 5 web --canary":                    canary,
		"network connect --network-alias --canary net --canary=x": "--canary=x",
	} {
		if got := injectedOption(strings.Fields(line)); got != want {
			t.Errorf("%s: got %q, want %q", line, got, want)
		}
	}
}

func TestBrokenValueDetector(t *testing.T) {
	for _, tc := range []struct {
		args   []string
		broken bool
	}{
		{[]string{"container", "rm", spaced}, false},
		{[]string{"container", "create", "--name", spaced, "alpine", "sh", canary}, false},
		{[]string{"container", "create", "--mount", mountArg("bind", spaced, spaced, false), "alpine"}, false},
		{append([]string{"container", "rm"}, strings.Fields(spaced)...), true},
		{[]string{"container", "create", "--env", `web --canary`, "alpine"}, true},
	} {
		if got := brokenValue(tc.args); (got != "") != tc.broken {
			t.Errorf("%q: got %q, want broken = %v", tc.args, got, tc.broken)
		}
	}
}

// inspectSources finds the query parameters handlers read and counts the
// places that decode a request body.
func inspectSources(t *testing.T) (queryKeys []string, bodyDecoders int) {
	t.Helper()
	pkgs, err := parser.ParseDir(token.NewFileSet(), ".", func(f fs.FileInfo) bool {
		return !strings.HasSuffix(f.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range pkgs["api"].Files {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			switch sel.Sel.Name {
			case "Query", "QueryArray", "DefaultQuery", "GetQuery", "GetQueryArray":
				lit, ok := call.Args[0].(*ast.BasicLit)
				if !ok {
					t.Errorf("%s: query key is not a literal, so this test can't cover it", sel.Sel.Name)
					return true
				}
				key, _ := strconv.Unquote(lit.Value)
				queryKeys = append(queryKeys, key)
			case "NewDecoder":
				if body, ok := call.Args[0].(*ast.SelectorExpr); ok && body.Sel.Name == "Body" {
					bodyDecoders++
				}
			case "ShouldBind", "ShouldBindJSON", "BindJSON", "Bind":
				t.Errorf("%s reads a body in a way this test doesn't know", sel.Sel.Name)
			}
			return true
		})
	}
	slices.Sort(queryKeys)
	return slices.Compact(queryKeys), bodyDecoders
}

// fill sets every string reachable from v to the canary, so that fields added
// to a request type later are covered as well.
func fill(v reflect.Value) {
	switch v.Kind() {
	case reflect.String:
		v.SetString(canary)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int64:
		v.SetInt(1)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem())
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0))
	case reflect.Map:
		key, val := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fill(key)
		fill(val)
		v.Set(reflect.MakeMap(v.Type()))
		v.SetMapIndex(key, val)
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Field(i).CanSet() {
				fill(v.Field(i))
			}
		}
	}
}

func TestNoInputBecomesAWslcOption(t *testing.T) {
	for name, payload := range map[string]string{"dash": canary, "spaces and quotes": spaced} {
		t.Run(name, func(t *testing.T) { testNoInputBecomesAWslcOption(t, payload) })
	}
}

func testNoInputBecomesAWslcOption(t *testing.T, payload string) {
	inJSON, _ := json.Marshal(payload)
	escaped := string(inJSON[1 : len(inJSON)-1])
	queryKeys, bodyDecoders := inspectSources(t)

	// Values that keep a handler going where a bare canary would end in an
	// early 400 and hide what comes after it.
	query := url.Values{}
	for _, key := range queryKeys {
		if !slices.Contains(nameQueryKeys, key) {
			query.Set(key, payload)
		}
	}
	for key, value := range map[string]string{
		"filters": `{"label":["--canary"]}`, "buildargs": `{"--canary":"--canary"}`, "labels": `{"--canary":"--canary"}`,
		"stdout": "1", "stderr": "1", "stdin": "1", "follow": "1", "stream": "0", "condition": "not-running",
	} {
		if !query.Has(key) {
			t.Errorf("no handler reads the query parameter %q any more", key)
		}
		query.Set(key, strings.ReplaceAll(value, canary, escaped))
	}

	var create, createImage containerCreateRequest
	fill(reflect.ValueOf(&create).Elem())
	create.Image = "alpine"
	createImage.Image = canary
	asJSON := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	const all = `"Driver":"--canary","Labels":{"--canary":"--canary"},"Options":{"--canary":"--canary"},"DriverOpts":{"--canary":"--canary"}`
	bodies := map[string][]string{
		"/containers/create":   {asJSON(create), asJSON(createImage)},
		"/containers/:id/exec": {`{"Cmd":["--canary"],"User":"--canary","WorkingDir":"--canary","Env":["--canary"]}`},
		"/exec/:id/start":      {`{}`, `{"Detach":true}`},
		"/networks/create": {
			`{"Name":"net",` + all + `,"IPAM":{"Config":[{"Subnet":"--canary","Gateway":"--canary"}]}}`, `{"Name":"--canary"}`},
		"/networks/:id/connect":    {`{"Container":"web","EndpointConfig":{"Aliases":["--canary"],"IPAMConfig":{"IPv4Address":"--canary"}}}`, `{"Container":"--canary"}`},
		"/networks/:id/disconnect": {`{"Container":"web","Force":true}`, `{"Container":"--canary"}`},
		"/volumes/create":          {`{"Name":"vol",` + all + `}`, `{"Name":"--canary"}`},
	}
	if len(bodies) != bodyDecoders {
		t.Errorf("%d handlers decode a request body, but %d are covered here; add the new one", bodyDecoders, len(bodies))
	}

	s, rec := newTestServer(t, fakewslc.Fake{
		Stdout: `[{"Id":"cid","Name":"/web","Names":"web","State":{"Status":"exited"}}]`, SkipStdin: true})
	execID := s.Store.RegisterExec(storage.ExecConfig{Container: "web", Cmd: []string{payload}, User: payload,
		WorkingDir: payload, Env: []string{payload}, Tty: true, AttachStdin: true, AttachStdout: true, AttachStderr: true, Privileged: true})
	srv := httptest.NewServer(s.engine)
	defer srv.Close()

	// A plain connection, because attach and exec take it over.
	seen := 0
	send := func(method, path string, q url.Values, body string) (reached bool) {
		t.Helper()
		body = strings.ReplaceAll(body, canary, escaped)
		if !q.Has("stream") { // or stats would never end
			q = maps.Clone(q)
			if q == nil {
				q = url.Values{}
			}
			q.Set("stream", "0")
		}
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		fmt.Fprintf(conn, "%s %s?%s HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: %d\r\n\r\n%s",
			method, path, q.Encode(), len(body), body)
		if _, err := io.ReadAll(conn); err != nil {
			t.Errorf("%s %s: %v", method, path, err)
		}
		calls := rec.Calls()
		for _, call := range calls[seen:] {
			if opt := injectedOption(call); opt != "" {
				t.Errorf("%s %s?%s %s\n  wslc would read %q as an option: %q", method, path, q.Encode(), body, opt, call)
			}
			if payload == spaced {
				if arg := brokenValue(call); arg != "" {
					t.Errorf("%s %s?%s %s\n  value was split into %q: %q", method, path, q.Encode(), body, arg, call)
				}
			}
		}
		reached = len(calls) > seen
		seen = len(calls)
		return reached
	}

	prefix := "/v1." + strconv.Itoa(CURRENT_API_MINOR_VERSION)
	routes, reaching := 0, map[string]bool{}
	for _, route := range s.engine.Routes() {
		pattern, ok := strings.CutPrefix(route.Path, prefix)
		if !ok {
			continue
		}
		routes++
		var params []string
		for _, seg := range strings.Split(pattern, "/") {
			if strings.HasPrefix(seg, ":") {
				params = append(params, seg)
			}
		}
		// expand puts value in the given parameter and something valid in the rest.
		expand := func(param, value string) string {
			path := pattern
			for _, p := range params {
				v := "web"
				if strings.HasPrefix(pattern, "/exec/") {
					v = execID
				}
				if p == param {
					v = value
				}
				path = strings.Replace(path, p, v, 1)
			}
			return prefix + path
		}
		plain := bodies[pattern]
		if plain == nil || route.Method != http.MethodPost {
			plain = []string{""}
		}
		for _, body := range plain {
			if send(route.Method, expand("", ""), query, body) {
				reaching[route.Method+" "+pattern] = true
			}
		}
		for _, p := range params {
			for _, v := range []string{canary, "%2D%2Dcanary", "/" + canary, canary + "/a/b", canary + "=C:%5Cx", url.PathEscape(spaced)} {
				if (payload == spaced) != (v == url.PathEscape(spaced)) {
					continue
				}
				send(route.Method, expand(p, v), nil, plain[0])
			}
		}
		for _, key := range nameQueryKeys {
			send(route.Method, expand("", ""), url.Values{key: {payload, payload}}, plain[0])
		}
	}

	// Guard against the test passing because nothing got through.
	if routes < 60 || len(reaching) < 40 {
		t.Errorf("only %d routes tested, %d of them reached wslc: %v", routes, len(reaching), reaching)
	}
	for _, must := range []string{"POST /containers/create", "POST /containers/:id/attach", "GET /containers/:id/logs",
		"POST /exec/:id/start", "POST /build", "POST /networks/create", "POST /volumes/create", "GET /containers/:id/archive"} {
		if !reaching[must] {
			t.Errorf("%s never reached wslc", must)
		}
	}
}
