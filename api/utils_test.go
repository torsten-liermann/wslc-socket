package api

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jraylan/wslc-socket/common"
	"github.com/jraylan/wslc-socket/storage"
)

func TestDockerStdioFrame(t *testing.T) {
	frame := dockerStdioFrame(2, []byte("oops"))
	if len(frame) != 8+4 {
		t.Fatalf("frame length = %d, want 12", len(frame))
	}
	if frame[0] != 2 {
		t.Errorf("stream type = %d, want 2", frame[0])
	}
	if !bytes.Equal(frame[1:4], []byte{0, 0, 0}) {
		t.Errorf("padding bytes = %v, want zeros", frame[1:4])
	}
	if n := binary.BigEndian.Uint32(frame[4:8]); n != 4 {
		t.Errorf("length field = %d, want 4", n)
	}
	if string(frame[8:]) != "oops" {
		t.Errorf("payload = %q", frame[8:])
	}

	empty := dockerStdioFrame(1, nil)
	if len(empty) != 8 || binary.BigEndian.Uint32(empty[4:8]) != 0 {
		t.Errorf("empty frame = %v", empty)
	}
}

func TestIsHexID(t *testing.T) {
	cases := map[string]bool{
		common.Sha256Hex("x"):   true,
		strings.Repeat("a", 64): true,
		strings.Repeat("A", 64): false, // uppercase is not a Docker ID
		strings.Repeat("a", 63): false,
		strings.Repeat("a", 65): false,
		strings.Repeat("g", 64): false,
		"":                      false,
		"web":                   false,
	}
	for in, want := range cases {
		if got := isHexID(in); got != want {
			t.Errorf("isHexID(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestParseJSONLines(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		objs, err := parseJSONLines("  \n ")
		if err != nil || objs != nil {
			t.Fatalf("got %v, %v; want nil, nil", objs, err)
		}
	})
	t.Run("array", func(t *testing.T) {
		objs, err := parseJSONLines(`[{"Name":"a"},{"Name":"b"}]`)
		if err != nil || len(objs) != 2 || objs[1]["Name"] != "b" {
			t.Fatalf("got %v, %v", objs, err)
		}
	})
	t.Run("broken array", func(t *testing.T) {
		if _, err := parseJSONLines(`[{"Name":`); err == nil {
			t.Fatal("expected an error for truncated JSON array")
		}
	})
	t.Run("ndjson skips junk lines", func(t *testing.T) {
		out := "{\"Name\":\"a\"}\r\n\nnot json\n{\"Name\":\"b\"}\n"
		objs, err := parseJSONLines(out)
		if err != nil {
			t.Fatal(err)
		}
		if len(objs) != 2 || objs[0]["Name"] != "a" || objs[1]["Name"] != "b" {
			t.Fatalf("got %v", objs)
		}
	})
}

func TestParseJSON(t *testing.T) {
	obj, err := parseJSON(`{"Id":"x","Size":3}`)
	if err != nil || obj["Id"] != "x" || obj["Size"] != float64(3) {
		t.Fatalf("got %v, %v", obj, err)
	}
	obj, err = parseJSON(`[{"Id":"first"},{"Id":"second"}]`)
	if err != nil || obj["Id"] != "first" {
		t.Fatalf("array: got %v, %v; want the first element", obj, err)
	}
	if _, err := parseJSON("[]"); err == nil {
		t.Fatal("expected an error for an empty array")
	}
	if _, err := parseJSON("nope"); err == nil {
		t.Fatal("expected an error for invalid JSON")
	}
}

func TestStr(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{"web", "web"},
		{float64(42), "42"},
		{float64(1.5), "1.5"},
		{json.Number("7"), "7"},
		{true, "true"},
		{nil, ""},
		{[]any{"a", "b"}, `["a","b"]`},
		{map[string]any{"k": 1}, `{"k":1}`},
	}
	for _, tc := range cases {
		if got := str(tc.in); got != tc.want {
			t.Errorf("str(%#v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestLookupContainerName(t *testing.T) {
	s := &Server{Store: storage.NewStore()}
	id := s.Store.Register("web")
	if got := s.lookupContainerName(id); got != "web" {
		t.Errorf("known id resolved to %q", got)
	}
	if got := s.lookupContainerName("db"); got != "db" {
		t.Errorf("unknown id should pass through, got %q", got)
	}
}

func TestWriteDefaultHeader(t *testing.T) {
	got := map[string]string{}
	writeDefaultHeader(func(k, v string) { got[k] = v })
	if !reflect.DeepEqual(got, apiHeader) {
		t.Fatalf("headers = %v, want %v", got, apiHeader)
	}
}

func TestNormalizeStringMap(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want map[string]string
	}{
		{"nil", nil, map[string]string{}},
		{"map any", map[string]any{"a": "1", "n": float64(2), "z": nil}, map[string]string{"a": "1", "n": "2"}},
		{"map string", map[string]string{"a": "1"}, map[string]string{"a": "1"}},
		{"json string", `{"a":"1","b":true}`, map[string]string{"a": "1", "b": "true"}},
		{"kv list", " a=1, b = 2 \nc=x=y,junk", map[string]string{"a": "1", "b": "2", "c": "x=y"}},
		{"null", "null", map[string]string{}},
		{"empty object", "{}", map[string]string{}},
		{"unsupported type", 12, map[string]string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := normalizeStringMap(tc.in); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNormalizeLabelsMatchesStringMap(t *testing.T) {
	for _, in := range []any{
		map[string]any{"a": "1"},
		`{"a":"1"}`,
		"a=1,b=2",
		"",
	} {
		if a, b := normalizeLabels(in), normalizeStringMap(in); !reflect.DeepEqual(a, b) {
			t.Errorf("normalizeLabels(%v) = %v, normalizeStringMap = %v", in, a, b)
		}
	}
}

func TestNormalizeObjectMap(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want map[string]any
	}{
		{"nil", nil, map[string]any{}},
		{"map", map[string]any{"k": "v"}, map[string]any{"k": "v"}},
		{"json string", `{"k":"v"}`, map[string]any{"k": "v"}},
		{"bad json", `{"k":`, map[string]any{}},
		{"null", "null", map[string]any{}},
		{"plain string", "running", map[string]any{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeObjectMap(tc.in)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
			if a, b := normalizeStatus(tc.in), got; !reflect.DeepEqual(a, b) {
				t.Errorf("normalizeStatus disagrees: %v vs %v", a, b)
			}
		})
	}
}

func TestNormalizeObjectMapCopiesInput(t *testing.T) {
	in := map[string]any{"k": "v"}
	out := normalizeObjectMap(in)
	out["k"] = "changed"
	if in["k"] != "v" {
		t.Fatal("normalizeObjectMap returned the caller's map instead of a copy")
	}
}

func TestNormalizeObjectSlice(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want int
	}{
		{"nil", nil, 0},
		{"any slice drops non-objects", []any{map[string]any{"a": 1}, "x", 3}, 1},
		{"typed slice", []map[string]any{{"a": 1}, {"b": 2}}, 2},
		{"json string", `[{"PrivatePort":80}]`, 1},
		{"empty array string", "[]", 0},
		{"null", "null", 0},
		{"garbage", "80/tcp", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for fn, f := range map[string]func(any) []map[string]any{
				"normalizeObjectSlice": normalizeObjectSlice,
				"normalizeMounts":      normalizeMounts,
				"normalizePorts":       normalizePorts,
			} {
				got := f(tc.in)
				if got == nil {
					t.Errorf("%s returned nil; must be an empty slice so it encodes as []", fn)
				}
				if len(got) != tc.want {
					t.Errorf("%s: len = %d, want %d (%v)", fn, len(got), tc.want, got)
				}
			}
		})
	}
}

func TestNormalizeNetworks(t *testing.T) {
	got := normalizeNetworks(map[string]any{
		"bridge": map[string]any{"IPAddress": "172.17.0.2"},
		"weird":  "not an object",
	})
	if _, ok := got["weird"].(map[string]any); !ok {
		t.Errorf("non-object network value not replaced: %#v", got["weird"])
	}
	if got["bridge"].(map[string]any)["IPAddress"] != "172.17.0.2" {
		t.Errorf("bridge network lost its data: %v", got["bridge"])
	}

	fromString := normalizeNetworks(`{"host":"x"}`)
	if _, ok := fromString["host"].(map[string]any); !ok {
		t.Errorf("JSON string input not normalized: %v", fromString)
	}
	if len(normalizeNetworks("null")) != 0 {
		t.Error("null should give an empty map")
	}
}

func TestNormalizeContainerSummary(t *testing.T) {
	t.Run("from Name", func(t *testing.T) {
		got := normalizeContainerSummary(map[string]any{
			"Name":     "web",
			"Image":    "nginx",
			"State":    "running",
			"Labels":   "a=1",
			"Ports":    `[{"PrivatePort":80}]`,
			"Networks": map[string]any{"bridge": "x"},
		})
		if got["Id"] != common.Sha256Hex("web") {
			t.Errorf("Id = %v", got["Id"])
		}
		if !slices.Equal(got["Names"].([]string), []string{"/web"}) {
			t.Errorf("Names = %v", got["Names"])
		}
		if got["Labels"].(map[string]string)["a"] != "1" {
			t.Errorf("Labels = %v", got["Labels"])
		}
		if len(got["Ports"].([]map[string]any)) != 1 {
			t.Errorf("Ports = %v", got["Ports"])
		}
		if _, ok := got["Networks"].(map[string]any)["bridge"].(map[string]any); !ok {
			t.Errorf("Networks = %v", got["Networks"])
		}
		if mounts := got["Mounts"].([]map[string]any); mounts == nil || len(mounts) != 0 {
			t.Errorf("Mounts = %#v, want empty non-nil slice", mounts)
		}
	})
	t.Run("falls back to ID", func(t *testing.T) {
		got := normalizeContainerSummary(map[string]any{"ID": "abc"})
		if got["Id"] != common.Sha256Hex("abc") {
			t.Errorf("Id = %v", got["Id"])
		}
	})
	t.Run("Names list is kept", func(t *testing.T) {
		got := normalizeContainerSummary(map[string]any{
			"Name":  "web",
			"Names": []any{"/web", "/alias"},
		})
		if !slices.Equal(got["Names"].([]string), []string{"/web", "/alias"}) {
			t.Errorf("Names = %v", got["Names"])
		}
	})
	t.Run("parses wslc CLI port strings", func(t *testing.T) {
		got := normalizeContainerSummary(map[string]any{
			"Names": "web",
			"Ports": "127.0.0.1:18091->80/tcp, [::1]:8443->443/tcp, 53/udp, 0.0.0.0:8000-8001->80-81/tcp",
		})
		ports := got["Ports"].([]map[string]any)
		want := []map[string]any{
			{"IP": "127.0.0.1", "PrivatePort": 80, "PublicPort": 18091, "Type": "tcp"},
			{"IP": "::1", "PrivatePort": 443, "PublicPort": 8443, "Type": "tcp"},
			{"PrivatePort": 53, "Type": "udp"},
			{"IP": "0.0.0.0", "PrivatePort": 80, "PublicPort": 8000, "Type": "tcp"},
			{"IP": "0.0.0.0", "PrivatePort": 81, "PublicPort": 8001, "Type": "tcp"},
		}
		if !reflect.DeepEqual(ports, want) {
			t.Errorf("Ports\n got: %#v\nwant: %#v", ports, want)
		}
	})
	t.Run("fills ImageID from compose label, parses string Networks and JSON metadata label", func(t *testing.T) {
		got := normalizeContainerSummary(map[string]any{
			"Names":    "proj-db-1",
			"Image":    "mcr.microsoft.com/mssql/server:2022-latest",
			"Networks": "proj_default, proj_extra",
			"Labels":   `com.docker.compose.image=sha256:99b19660,com.microsoft.wsl.container.metadata={"V1":{"Flags":32,"Ports":[]}},vendor=Microsoft`,
		})
		if got["ImageID"] != "sha256:99b19660" {
			t.Errorf("ImageID = %v, want sha256:99b19660", got["ImageID"])
		}
		labels := got["Labels"].(map[string]string)
		if labels["vendor"] != "Microsoft" || labels["com.microsoft.wsl.container.metadata"] != `{"V1":{"Flags":32,"Ports":[]}}` {
			t.Errorf("Labels = %#v", labels)
		}
		ns := got["NetworkSettings"].(map[string]any)["Networks"].(map[string]any)
		if _, ok := ns["proj_default"]; !ok {
			t.Errorf("NetworkSettings.Networks missing proj_default: %#v", ns)
		}
		if _, ok := ns["proj_extra"]; !ok {
			t.Errorf("NetworkSettings.Networks missing proj_extra: %#v", ns)
		}
	})
}

func TestNormalizeVolumeObj(t *testing.T) {
	if got := normalizeVolumeObj(nil); got == nil || len(got) != 0 {
		t.Fatalf("nil input gave %v", got)
	}
	in := map[string]any{"Name": "data", "Labels": "a=1", "Status": "null", "Options": nil}
	got := normalizeVolumeObj(in)
	if got["Name"] != "data" {
		t.Errorf("Name = %v", got["Name"])
	}
	if got["Labels"].(map[string]string)["a"] != "1" {
		t.Errorf("Labels = %v", got["Labels"])
	}
	if _, ok := got["Status"].(map[string]any); !ok {
		t.Errorf("Status = %#v", got["Status"])
	}
	if _, ok := got["Options"].(map[string]string); !ok {
		t.Errorf("Options = %#v", got["Options"])
	}
	if in["Labels"] != "a=1" {
		t.Error("input map was modified")
	}
}

func TestNormalizeNetworkObj(t *testing.T) {
	got := normalizeNetworkObj(map[string]any{
		"Name":       "backend",
		"IPAM":       `{"Driver":"default"}`,
		"Containers": nil,
	})
	if got["IPAM"].(map[string]any)["Driver"] != "default" {
		t.Errorf("IPAM = %v", got["IPAM"])
	}
	if _, ok := got["Containers"].(map[string]any); !ok {
		t.Errorf("Containers = %#v", got["Containers"])
	}
	if _, ok := got["Labels"].(map[string]string); !ok {
		t.Errorf("Labels = %#v", got["Labels"])
	}
}

func TestParseBind(t *testing.T) {
	cases := []struct {
		in             string
		src, dst, mode string
		ok             bool
	}{
		{"/data:/app", "/data", "/app", "", true},
		{"/data:/app:ro", "/data", "/app", "ro", true},
		{"/data:/app:ro,z", "/data", "/app", "ro,z", true},
		{"named-vol:/app", "named-vol", "/app", "", true},
		{`C:\data:/app`, `C:\data`, "/app", "", true},
		{`c:\data:/app:ro`, `c:\data`, "/app", "ro", true},
		{"D:/proj/src:/src", "D:/proj/src", "/src", "", true},
		{" /a : /b ", "/a", "/b", "", true},
		{"/data", "", "", "", false},
		{`C:\data`, "", "", "", false},
		{":/app", "", "", "", false},
		{"/data:", "", "", "", false},
		{"", "", "", "", false},
	}
	for _, tc := range cases {
		src, dst, mode, ok := parseBind(tc.in)
		if src != tc.src || dst != tc.dst || mode != tc.mode || ok != tc.ok {
			t.Errorf("parseBind(%q) = %q, %q, %q, %v; want %q, %q, %q, %v",
				tc.in, src, dst, mode, ok, tc.src, tc.dst, tc.mode, tc.ok)
		}
	}
}

func TestBuildCreateArgs(t *testing.T) {
	t.Run("empty request", func(t *testing.T) {
		opts, cmd := buildCreateArgs(&containerCreateRequest{Image: "alpine"})
		if len(opts) != 0 || len(cmd) != 0 {
			t.Fatalf("opts=%q cmd=%q, want both empty", opts, cmd)
		}
	})

	t.Run("config fields", func(t *testing.T) {
		opts, cmd := buildCreateArgs(&containerCreateRequest{
			Hostname:   "box",
			User:       "1000",
			Env:        []string{"A=1", "B=2"},
			WorkingDir: "/app",
			Entrypoint: []string{"/bin/sh", "-c"},
			Cmd:        []string{"echo hi"},
			StopSignal: "SIGINT",
			Labels:     map[string]string{"team": "infra"},
		})
		want := []string{
			"--hostname", "box",
			"--user", "1000",
			"--env", "A=1", "--env", "B=2",
			"--workdir", "/app",
			"--entrypoint", "/bin/sh",
			"--stop-signal", "SIGINT",
			"--label", "team=infra",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts\n got: %q\nwant: %q", opts, want)
		}
		if !slices.Equal(cmd, []string{"-c", "echo hi"}) {
			t.Errorf("cmd = %q, want entrypoint tail followed by Cmd", cmd)
		}
	})

	t.Run("host config", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{
			Image: "nginx",
			HostConfig: &hostConfig{
				Binds: []string{
					"/data:/var/lib/data",
					"/conf:/etc/nginx:ro",
					`C:\Users\dev\site:/usr/share/nginx/html:ro,z`,
					"dev_postgres_data:/var/lib/postgresql/data",
					"/var/run/docker.sock:/var/run/docker.sock",
					"/run/user/podman.sock:/sock",
					"novolume",
				},
				Mounts: []mountSpec{
					{Type: "volume", Source: "cache", Target: "/cache", ReadOnly: true},
					{Type: "bind", Source: "/x/agent.sock", Target: "/agent.sock"},
				},
				PortBindings:  map[string][]portBinding{"80/tcp": {{HostPort: "8080"}}},
				NetworkMode:   "backend",
				RestartPolicy: restartPolicy{Name: "on-failure", MaximumRetryCount: 3},
				AutoRemove:    true,
				Privileged:    true,
				CapAdd:        []string{"NET_ADMIN"},
				CapDrop:       []string{"MKNOD"},
			},
		})
		want := []string{
			"--mount", "type=bind,source=/data,target=/var/lib/data",
			"--mount", "type=bind,source=/conf,target=/etc/nginx,readonly",
			"--mount", `type=bind,source=C:\Users\dev\site,target=/usr/share/nginx/html,readonly`,
			"--mount", "type=volume,source=dev_postgres_data,target=/var/lib/postgresql/data",
			"--mount", "type=volume,source=cache,target=/cache,readonly",
			"--publish", "8080:80",
			"--network", "backend",
			"--restart", "on-failure:3",
			"--cap-add", "NET_ADMIN",
			"--cap-drop", "MKNOD",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts\n got: %q\nwant: %q", opts, want)
		}
	})

	t.Run("networking config aliases and ip", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{
			HostConfig: &hostConfig{NetworkMode: "dev_default"},
			NetworkingConfig: &networkingConfig{
				EndpointsConfig: map[string]*endpointConfig{
					"dev_default": {
						Aliases:    []string{"dev-db-1", "db"},
						IPAMConfig: &endpointIPAMConfig{IPv4Address: "172.23.0.10"},
					},
				},
			},
		})
		want := []string{
			"--network", "dev_default",
			"--network-alias", "dev-db-1",
			"--network-alias", "db",
			"--ip", "172.23.0.10",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts = %q, want %q", opts, want)
		}
	})

	t.Run("healthcheck flags", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{
			Healthcheck: &healthConfig{
				Test:        []string{"CMD-SHELL", "pg_isready -U postgres"},
				Interval:    int64(5 * time.Second),
				Timeout:     int64(3 * time.Second),
				StartPeriod: int64(10 * time.Second),
				Retries:     5,
			},
		})
		want := []string{
			"--health-cmd", "pg_isready -U postgres",
			"--health-interval", "5s",
			"--health-timeout", "3s",
			"--health-start-period", "10s",
			"--health-retries", "5",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts = %q, want %q", opts, want)
		}
	})

	t.Run("unless-stopped maps to always", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{HostConfig: &hostConfig{RestartPolicy: restartPolicy{Name: "unless-stopped"}}})
		if want := []string{"--restart", "always"}; !slices.Equal(opts, want) {
			t.Errorf("opts = %q, want %q", opts, want)
		}
	})

	t.Run("network modes passed through only when custom", func(t *testing.T) {
		for _, mode := range []string{"", "default", "host"} {
			opts, _ := buildCreateArgs(&containerCreateRequest{HostConfig: &hostConfig{NetworkMode: mode}})
			if slices.Contains(opts, "--network") {
				t.Errorf("NetworkMode %q produced --network: %q", mode, opts)
			}
		}
	})

	t.Run("restart policy without retry count", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{HostConfig: &hostConfig{
			RestartPolicy: restartPolicy{Name: "always", MaximumRetryCount: 5},
		}})
		if !slices.Equal(opts, []string{"--restart", "always"}) {
			t.Errorf("opts = %q", opts)
		}
	})

	t.Run("ephemeral ports and host IP bindings", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{
			Image: "nginx",
			HostConfig: &hostConfig{
				PortBindings: map[string][]portBinding{
					"80/tcp":   {{HostPort: ""}},
					"443/tcp":  {{HostIP: "127.0.0.1", HostPort: ""}},
					"8080/tcp": {{HostIP: "127.0.0.1", HostPort: "18080"}},
					"8443/tcp": {{HostIP: "::1", HostPort: ""}},
					"53/udp":   {{HostPort: "0"}},
					"5432/tcp": {},
				},
			},
		})
		want := []string{
			"--publish", "127.0.0.1::443",
			"--publish", "53/udp",
			"--publish", "5432",
			"--publish", "80",
			"--publish", "127.0.0.1:18080:8080",
			"--publish", "[::1]::8443",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts\n got: %q\nwant: %q", opts, want)
		}
	})

	t.Run("publish all ports includes runtime exposed ports", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{
			Image: "postgres:16-alpine",
			ExposedPorts: map[string]struct{}{
				"5432/tcp": {},
				"8080/tcp": {},
			},
			HostConfig: &hostConfig{
				PortBindings: map[string][]portBinding{
					"8080/tcp": {{HostIP: "127.0.0.1", HostPort: "18080"}},
				},
				PublishAllPorts: true,
			},
		})
		want := []string{
			"--publish", "127.0.0.1:18080:8080",
			"--publish", "5432",
			"--publish-all",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts\n got: %q\nwant: %q", opts, want)
		}
	})

	t.Run("tmpfs, memory and cpus", func(t *testing.T) {
		opts, _ := buildCreateArgs(&containerCreateRequest{
			Image: "alpine",
			HostConfig: &hostConfig{
				Memory:   512 * 1024 * 1024,
				NanoCpus: 1_500_000_000,
				Tmpfs: map[string]string{
					"/tmp": "rw,mode=1777,size=256m",
					"/run": "",
				},
			},
		})
		want := []string{
			"--memory", "536870912",
			"--cpus", "1.5",
			"--tmpfs", "/run",
			"--tmpfs", "/tmp:rw,mode=1777,size=256m",
		}
		if !slices.Equal(opts, want) {
			t.Errorf("opts\n got: %q\nwant: %q", opts, want)
		}
	})
}

func TestCreatedUnix(t *testing.T) {
	want := time.Date(2026, 12, 4, 2, 55, 5, 0, time.UTC).Unix()
	cases := []map[string]any{
		{"CreatedAt": "2026-12-03 23:55:05 -0300 BRT"},
		{"CreatedAt": "2026-12-03 23:55:05 -0300"},
		{"CreatedAt": "2026-12-04T02:55:05Z"},
		{"Created": float64(want)},
	}
	for _, o := range cases {
		if got := createdUnix(o); got != want {
			t.Errorf("createdUnix(%v) = %d, want %d", o, got, want)
		}
	}
	if got := createdUnix(map[string]any{"CreatedAt": "yesterday"}); got != 0 {
		t.Errorf("unparseable date gave %d, want 0", got)
	}
}

func TestUnquoteCommand(t *testing.T) {
	cases := map[string]string{
		`"tail -f /dev/null"`:    "tail -f /dev/null",
		`"sh -c \"echo hi\""`:    `sh -c "echo hi"`,
		"nginx -g 'daemon off;'": "nginx -g 'daemon off;'",
		`"`:                      `"`,
		"":                       "",
	}
	for in, want := range cases {
		if got := unquoteCommand(in); got != want {
			t.Errorf("unquoteCommand(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFilterArgs(t *testing.T) {
	tests := []struct {
		raw  string
		want []string
	}{
		{"", nil},
		{`{"name":{"probe":true}}`, []string{"--filter", "name=probe"}},
		{`{"label":{"a=1":true,"b":true,"off":false},"driver":["bridge"]}`,
			[]string{"--filter", "driver=bridge", "--filter", "label=a=1", "--filter", "label=b"}},
	}
	for _, tt := range tests {
		got, err := filterArgs(tt.raw)
		if err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("filterArgs(%q) = %q, %v; want %q", tt.raw, got, err, tt.want)
		}
	}
	for _, bad := range []string{`not json`, `{"name":"probe"}`} {
		if _, err := filterArgs(bad); err == nil {
			t.Errorf("filterArgs(%q): want an error", bad)
		}
	}
}

func TestContainerRowName(t *testing.T) {
	cases := []struct {
		row  map[string]any
		want string
	}{
		{map[string]any{"Names": []any{"/web"}}, "web"},
		{map[string]any{"Names": []any{}, "Name": "/fallback"}, "fallback"},
		{map[string]any{"Names": []any{}, "ID": "abc123"}, "abc123"},
		{map[string]any{"Names": "/single"}, "single"},
		{map[string]any{}, ""},
	}
	for _, tc := range cases {
		if got := containerRowName(tc.row); got != tc.want {
			t.Errorf("containerRowName(%v) = %q, want %q", tc.row, got, tc.want)
		}
	}
}
