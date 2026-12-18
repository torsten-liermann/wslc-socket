# wslc-socket

A small Windows service that speaks the Docker Engine API and runs everything through `wslc.exe` (WSL Containers). Point the Docker CLI, Docker Compose, VS Code or any other Docker client at it, and the calls end up as `wslc` commands instead of hitting a Docker daemon.

It's a shim, not a reimplementation of Docker. Each request is translated into one `wslc` subcommand, so whatever `wslc` can't do, this can't do either.

## Requirements

- Windows 10/11 with WSL and `wslc.exe` available on `PATH` (or pass its location with `-wsl`)
- Go 1.26+ if you want to build from source

## Install

Grab `wslc-socket.exe` from the [Releases](https://github.com/jraylan/wslc-socket/releases) page. Each release ships a `.sha256` file and a GitHub build provenance attestation, so you can check the binary before running it:

```powershell
gh attestation verify .\wslc-socket.exe --repo jraylan/wslc-socket
```

Or build it yourself:

```powershell
git clone https://github.com/jraylan/wslc-socket
cd wslc-socket
go build -trimpath -ldflags "-s -w -X main.version=dev" -o wslc-socket.exe .
```

## Usage

```
wslc-socket.exe [-addr <endpoint>] [-linux-engine] [-wsl <path>] [-reap-testcontainers] [-debug] [-version]
```

| Flag | Default | What it does |
|------|---------|--------------|
| `-addr` | `\\.\pipe\docker_engine` | Where to listen. Accepts a named pipe (`\\.\pipe\name` or `npipe:////./pipe/name`), `tcp://host:port`, or a bare `host:port`. |
| `-linux-engine` | off | Also listen on `\\.\pipe\dockerDesktopLinuxEngine`, the pipe Docker Desktop's Linux context uses. |
| `-wsl` | `wslc.exe` | Path to the `wslc` executable. |
| `-reap-testcontainers` | off | Track Testcontainers sessions (`x-tc-sid`) by named-pipe client PID and remove containers, networks, and volumes matching that exact `org.testcontainers.sessionId` label when the client process exits. |
| `-debug` | off | Log every request and every `wslc` call (arguments, duration, stderr on failure), plus gin's route table. `--env` values are masked as `KEY=***`. Without it the shim logs startup, the listen addresses and requests that fail with a 5xx. |
| `-version` | | Print the build version and exit. |

The default pipe is the same one Docker Desktop uses. If Docker Desktop is running, stop it first or pick another address, since two processes can't own the same pipe.

## Example

Start the shim on the default pipe:

```powershell
.\wslc-socket.exe
# Listening in \\.\pipe\docker_engine (arg: \\.\pipe\docker_engine)
```

In another terminal, the Docker CLI picks up `\\.\pipe\docker_engine` on its own:

```powershell
docker version
docker run --rm -d --name web -p 8080:80 nginx:alpine
docker ps
docker logs web
docker rm -f web
```

To keep it off the default pipe, listen on TCP and tell the client where to look:

```powershell
.\wslc-socket.exe -addr tcp://127.0.0.1:2375
```

```powershell
$env:DOCKER_HOST = "tcp://127.0.0.1:2375"
docker images
```

Or talk to the API directly:

```powershell
curl.exe http://127.0.0.1:2375/_ping
curl.exe http://127.0.0.1:2375/v1.57/containers/json
```

The TCP listener has no TLS and no authentication. Bind it to `127.0.0.1`, never `0.0.0.0`, unless you want anyone on the network to run containers on your machine.

## Running as a Windows service

From an elevated terminal:

```powershell
.\wslc-socket.exe service install -- -linux-engine
.\wslc-socket.exe service start
```

Anything after `--` is passed to the service as its flags, checked at install time. The service starts automatically (delayed) and restarts itself after a failure.

By default it runs as **you**, and `install` asks for your password. That's deliberate: `wslc` keeps containers per user, so a service running as LocalSystem would see its own, empty set of containers instead of yours. `install` also grants your account the "Log on as a service" right. Pass `-user` to pick another account. Accounts that sign in only with Windows Hello or a PIN need a password set before Windows can start a service with them, and if you change your password later, run `uninstall` and `install` again.

Logs go to Event Viewer, under Windows Logs > Application with source `wslc-socket`.

```powershell
.\wslc-socket.exe service stop
.\wslc-socket.exe service uninstall
```

## API coverage

API versions `v1.44` through `v1.57` are routed, plus versioned and unversioned `/_ping`. Implemented groups:

- `/containers` (create, start, stop, restart, kill, pause, wait, rename, logs, stats, top, exec, attach, archive, prune and friends)
- `/images` (list, pull, inspect, history, tag, push, remove, search, load, save, prune)
- `/volumes` and `/networks`
- `/exec`, `/build`, `/commit`, `/distribution`
- `/version`, `/info`, `/events`, `/system/df`, `/system/prune`

Container and exec IDs are SHA-256 hashes of the `wslc` container name, kept in memory. Restarting the shim drops that mapping, so clients that cached an ID from a previous run won't find it again until the container gets listed once more.

`/info` and `/version` report fixed values in places where `wslc` has nothing equivalent (swarm is always inactive, the kernel version reads `wslc`). Tools that branch on those fields may behave a little differently than they would against a real daemon.

## Project layout

```
main.go     flag parsing and listeners (named pipe / TCP)
api/        Docker Engine API handlers (gin)
wslc/       thin wrapper around the wslc.exe CLI
storage/    in-memory ID -> container name map
common/     helpers
```

## Tests

```powershell
go test ./...
```

The tests don't need `wslc.exe`. The test binary re-runs itself as a fake `wslc` (see `internal/fakewslc`), records the arguments it got and prints whatever output the test asked for. They have to run on Windows, since `main` listens on named pipes through go-winio.

Pull requests that touch `.go` files, `go.mod` or `go.sum` run `go vet` and `go test -race` on a Windows runner (`.github/workflows/test.yaml`).

## Releases

Versions come from [release-please](https://github.com/googleapis/release-please). It reads [Conventional Commits](https://www.conventionalcommits.org/) on `main` and keeps a release PR open with the next version and the `CHANGELOG.md` entry. `fix:` bumps the patch version, `feat:` the minor, and a `!` after the type or a `BREAKING CHANGE:` footer the major. Merging that PR tags the release and calls the build.

The build lives in `.github/workflows/build.yaml`. It runs when release-please creates a release or when someone publishes one by hand, and it cross-compiles `wslc-socket.exe` for `windows/amd64` on Linux, stamps the tag into `main.version`, attests the binary and attaches it to the release. You can also run the workflow by hand from the Actions tab with a tag; leave the tag empty and you only get a workflow artifact.

## License

MIT. See [LICENSE](LICENSE).
