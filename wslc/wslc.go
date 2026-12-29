// Package wslc wraps the wslc.exe (WSL Containers) CLI.
//
// Each method on WSLContainer corresponds to one wslc.exe subcommand and
// returns the captured stdout of the command. Flag names follow Docker CLI
// conventions, since wslc / container.exe advertises Docker-like commands.
// If a real wslc release diverges, only the literal flag strings in this
// file need to be adjusted.
package wslc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Group identifies a wslc subcommand group.
type Group string

const (
	Container Group = "container"
	Dist      Group = "dist"
	Exec      Group = "exec"
	Image     Group = "image"
	Network   Group = "network"
	Volume    Group = "volume"
)

// WSLContainer is the entrypoint for invoking wslc.exe.
type WSLContainer struct {
	Binary string // path to wslc.exe; defaults to "wslc.exe" when empty
	// Session, when set, is passed as `--session` to every call. wslc keeps
	// separate sessions for elevated and non-elevated processes of a user
	// (wslc-cli-admin-<user> and wslc-cli-<user>); a service runs elevated
	// and would otherwise land in the admin one, away from your containers.
	Session string

	restartMu  sync.Mutex
	restarting map[string]int // containers with a restart in progress
}

// globalArgs returns the options that must come before the command group;
// wslc rejects --session anywhere else.
func (w *WSLContainer) globalArgs() []string {
	if w.Session == "" {
		return nil
	}
	return []string{"--session", w.Session}
}

func NewWSLContainer(bin string) (w *WSLContainer) {
	w = &WSLContainer{
		Binary: bin,
	}
	return
}

// BinaryOrDefault returns the configured binary path, or "wslc.exe" if empty.
// Useful when callers need to spawn wslc.exe directly (e.g. for streaming
// hijack on attach/exec) instead of going through buildCmd.
func (w *WSLContainer) BinaryOrDefault() string {
	if w.Binary == "" {
		return "wslc.exe"
	}
	return w.Binary
}

// buildCmd runs `wslc.exe <group> <args...>` and returns captured stdout.
// stderr is folded into the returned error message on failure.
func (w *WSLContainer) buildCmd(group Group, args ...string) (string, error) {
	return w.buildCmdStdin(nil, group, args...)
}

// buildCmdStdin is buildCmd with stdin wired to r (nil means no input).
func (w *WSLContainer) buildCmdStdin(r io.Reader, group Group, args ...string) (string, error) {
	full := append(w.globalArgs(), string(group))
	full = append(full, args...)
	cmd := exec.Command(w.BinaryOrDefault(), full...)
	cmd.Stdin = r
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	start := time.Now()
	err := cmd.Run()
	took := time.Since(start)
	if err != nil {
		errText := strings.TrimSpace(stderr.String())
		if w.Session != "" && strings.Contains(errText, "WSLC_E_SESSION_NOT_FOUND") {
			errText = fmt.Sprintf("wslc session %q doesn't exist yet; it is created the first time "+
				"that user runs wslc from a non-elevated terminal. %s", w.Session, errText)
		}
		// Callers turn most failures into an HTTP error, and a missing
		// container or file is routine for clients that probe, so the
		// details stay at debug level.
		slog.Debug("wslc failed", "args", RedactArgs(full), "took", took,
			"exit", exitCode(err), "stderr", errText)
		return stdout.String(), fmt.Errorf("wslc %s %s: %w: %s",
			group, strings.Join(RedactArgs(args), " "), err, errText)
	}
	slog.Debug("wslc", "args", RedactArgs(full), "took", took, "stdout_bytes", stdout.Len())
	return stdout.String(), nil
}

// Version returns the wslc version, e.g. "3.0.5.0", from `wslc --version`
// ("wslc 3.0.5.0"). It's the same number `wsl --version` reports, without
// that command's UTF-16 output and translated labels.
func (w *WSLContainer) Version() (string, error) {
	out, err := exec.Command(w.BinaryOrDefault(), "--version").Output()
	if err != nil {
		return "", fmt.Errorf("wslc --version: %w", err)
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return "", errors.New("wslc --version printed nothing")
	}
	return fields[len(fields)-1], nil
}

// Command returns an unstarted wslc command for callers that need to wire
// stdin/stdout themselves (attach, exec, events). It logs the call at debug
// level; the caller is responsible for logging how it ended.
func (w *WSLContainer) Command(args ...string) *exec.Cmd {
	full := append(w.globalArgs(), args...)
	slog.Debug("wslc stream", "args", RedactArgs(full))
	return exec.Command(w.BinaryOrDefault(), full...)
}

// CommandContext is like Command but kills the process if ctx becomes done.
func (w *WSLContainer) CommandContext(ctx context.Context, args ...string) *exec.Cmd {
	full := append(w.globalArgs(), args...)
	slog.Debug("wslc stream", "args", RedactArgs(full))
	return exec.CommandContext(ctx, w.BinaryOrDefault(), full...)
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

// secretFlags take a value that may carry credentials (act passes job
// secrets through --env).
var secretFlags = map[string]bool{"--env": true, "-e": true}

// RedactArgs returns a copy of args with environment values masked, so
// "--env TOKEN=abc" logs as "--env TOKEN=***".
func RedactArgs(args []string) []string {
	out := make([]string, len(args))
	copy(out, args)
	for i := 0; i < len(out); i++ {
		a := out[i]
		if secretFlags[a] && i+1 < len(out) {
			out[i+1] = maskEnv(out[i+1])
			i++
			continue
		}
		if flag, val, ok := strings.Cut(a, "="); ok && secretFlags[flag] {
			out[i] = flag + "=" + maskEnv(val)
		}
	}
	return out
}

func maskEnv(kv string) string {
	if k, _, ok := strings.Cut(kv, "="); ok {
		return k + "=***"
	}
	return kv // "--env NAME" copies NAME from the host env; no value here
}

/* -------------------------------------------
 * Container
 * ------------------------------------------- */

// ContainerRun runs a container. opts carries extra flags (--detach, --rm,
// --env, --mount, --publish, --name, etc.).
func (w *WSLContainer) ContainerRun(image string, cmd []string, opts ...string) (string, error) {
	args := append([]string{"run"}, opts...)
	args = append(args, image)
	args = append(args, cmd...)
	return w.buildCmd(Container, args...)
}

// ContainerCreate creates a container without starting it.
func (w *WSLContainer) ContainerCreate(name, image string, cmd []string, opts ...string) (string, error) {
	args := append([]string{"create", "--name", name}, opts...)
	args = append(args, image)
	args = append(args, cmd...)
	return w.buildCmd(Container, args...)
}

// ContainerStart starts a container. Like Docker, starting one that is already
// running is not an error, so callers may clean up after a failure without
// destroying a live container.
func (w *WSLContainer) ContainerStart(name string, opts ...string) (string, error) {
	args := append([]string{"start"}, opts...)
	args = append(args, name)
	out, err := w.buildCmd(Container, args...)
	if err != nil && w.containerRunning(name) {
		return "", nil
	}
	return out, err
}

func (w *WSLContainer) ContainerStop(name string, opts ...string) (string, error) {
	args := append([]string{"stop"}, opts...)
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

// ContainerRestart restarts a container. The stop half looks like a normal exit
// to anyone watching events, so ContainerRemove is refused until it is done.
func (w *WSLContainer) ContainerRestart(name string, opts ...string) (string, error) {
	defer w.beginRestart(name)()
	args := append([]string{"restart"}, opts...)
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

// ContainerKill sends a signal; signal "" falls back to wslc's default (KILL).
func (w *WSLContainer) ContainerKill(name string, signal string) (string, error) {
	args := []string{"kill"}
	if signal != "" {
		args = append(args, "--signal", signal)
	}
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

func (w *WSLContainer) ContainerPause(name string) (string, error) {
	return w.buildCmd(Container, "pause", name)
}

func (w *WSLContainer) ContainerUnpause(name string) (string, error) {
	return w.buildCmd(Container, "unpause", name)
}

// ContainerWait blocks until the container exits; opts may carry --condition.
func (w *WSLContainer) ContainerWait(name string, opts ...string) (string, error) {
	args := append([]string{"wait"}, opts...)
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

// ContainerRemove removes a container; opts may carry --volumes. It fails while
// ContainerRestart is running for the same container.
func (w *WSLContainer) ContainerRemove(name string, force bool, opts ...string) (string, error) {
	if err := w.checkNotRestarting(name); err != nil {
		return "", err
	}
	args := []string{"rm"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, opts...)
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

// ContainerList lists containers; opts may carry --all, --filter, --format.
func (w *WSLContainer) ContainerList(opts ...string) (string, error) {
	args := append([]string{"ls"}, opts...)
	return w.buildCmd(Container, args...)
}

// ContainerInspectAll inspects several containers in one call and returns a
// JSON array with one object per container.
func (w *WSLContainer) ContainerInspectAll(names ...string) (string, error) {
	return w.buildCmd(Container, append([]string{"inspect"}, names...)...)
}

func (w *WSLContainer) ContainerInspect(name string, opts ...string) (string, error) {
	args := append([]string{"inspect"}, opts...)
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

// ContainerLogs streams logs; opts may carry --follow, --since, --until,
// --tail, --timestamps, --details.
func (w *WSLContainer) ContainerLogs(name string, opts ...string) (string, error) {
	args := append([]string{"logs"}, opts...)
	args = append(args, name)
	return w.buildCmd(Container, args...)
}

// ContainerStats returns the resource usage of all running containers. Measuring
// the CPU usage takes a second or two, and wslc measures ten containers at a
// time.
func (w *WSLContainer) ContainerStats(opts ...string) (string, error) {
	return w.buildCmd(Container, append([]string{"stats"}, opts...)...)
}

// ContainerTop runs ps in the container; psArgs override default ps flags.
func (w *WSLContainer) ContainerTop(name string, psArgs ...string) (string, error) {
	args := []string{"top", name}
	if len(psArgs) > 0 {
		args = append(args, "--")
		args = append(args, psArgs...)
	}
	return w.buildCmd(Container, args...)
}

func (w *WSLContainer) ContainerDiff(name string) (string, error) {
	return w.buildCmd(Container, "diff", name)
}

// ContainerCp copies files between host and container, like `docker cp`.
// Use "name:path" form for container paths, plain paths for host.
func (w *WSLContainer) ContainerCp(src, dst string, opts ...string) (string, error) {
	args := append([]string{"cp"}, opts...)
	args = append(args, src, dst)
	return w.buildCmd(Container, args...)
}

// ContainerCpFromTar extracts the tar stream r into dst ("name:path"), like
// `docker cp - name:path`. Passing a .tar file as the source of ContainerCp
// would copy the archive itself instead of its contents.
func (w *WSLContainer) ContainerCpFromTar(r io.Reader, dst string, opts ...string) (string, error) {
	args := append([]string{"cp"}, opts...)
	args = append(args, "-", dst)
	return w.buildCmdStdin(r, Container, args...)
}

// ContainerExport streams the container filesystem as a tar to stdout.
// For large exports, prefer piping wslc.exe directly instead of buffering.
func (w *WSLContainer) ContainerExport(name string) (string, error) {
	return w.buildCmd(Container, "export", name)
}

func (w *WSLContainer) ContainerPrune(opts ...string) (string, error) {
	args := append([]string{"prune"}, opts...)
	return w.buildCmd(Container, args...)
}

/* -------------------------------------------
 * Dist (WSL distributions hosting the container runtime)
 * ------------------------------------------- */

func (w *WSLContainer) DistList(opts ...string) (string, error) {
	args := append([]string{"list"}, opts...)
	return w.buildCmd(Dist, args...)
}

func (w *WSLContainer) DistInstall(name string, opts ...string) (string, error) {
	args := append([]string{"install"}, opts...)
	args = append(args, name)
	return w.buildCmd(Dist, args...)
}

func (w *WSLContainer) DistUninstall(name string, opts ...string) (string, error) {
	args := append([]string{"uninstall"}, opts...)
	args = append(args, name)
	return w.buildCmd(Dist, args...)
}

func (w *WSLContainer) DistSetDefault(name string) (string, error) {
	return w.buildCmd(Dist, "set-default", name)
}

// DistExport exports a distro to a tarball.
func (w *WSLContainer) DistExport(name, outFile string, opts ...string) (string, error) {
	args := append([]string{"export", "--output", outFile}, opts...)
	args = append(args, name)
	return w.buildCmd(Dist, args...)
}

// DistImport imports a distro from a tarball.
func (w *WSLContainer) DistImport(name, inFile string, opts ...string) (string, error) {
	args := append([]string{"import", "--input", inFile}, opts...)
	args = append(args, name)
	return w.buildCmd(Dist, args...)
}

// DistRun runs a command inside a specific distro (not a container).
func (w *WSLContainer) DistRun(name string, cmd []string, opts ...string) (string, error) {
	args := append([]string{"run"}, opts...)
	args = append(args, name)
	args = append(args, cmd...)
	return w.buildCmd(Dist, args...)
}

/* -------------------------------------------
 * Exec
 * ------------------------------------------- */
//
// wslc has no exec instances: `wslc exec` is an alias of `container exec`
// and runs the command right away. The API layer keeps Docker's
// create/start/inspect lifecycle itself and calls these when starting.

// ExecArgs builds the arguments of `wslc container exec`.
func ExecArgs(name string, cmd []string, opts ...string) []string {
	args := append([]string{string(Container), "exec"}, opts...)
	args = append(args, name)
	return append(args, cmd...)
}

// ContainerExec runs cmd in a running container and returns its stdout.
func (w *WSLContainer) ContainerExec(name string, cmd []string, opts ...string) (string, error) {
	args := ExecArgs(name, cmd, opts...)
	return w.buildCmd(Container, args[1:]...)
}

// ContainerExecCommand returns an unstarted `wslc container exec` for callers
// that stream stdin/stdout themselves.
func (w *WSLContainer) ContainerExecCommand(name string, cmd []string, opts ...string) *exec.Cmd {
	return w.Command(ExecArgs(name, cmd, opts...)...)
}

/* -------------------------------------------
 * Image
 * ------------------------------------------- */

func (w *WSLContainer) ImageList(opts ...string) (string, error) {
	args := append([]string{"ls"}, opts...)
	return w.buildCmd(Image, args...)
}

// ImagePull pulls an image; opts may carry --all-tags, --platform, --quiet.
func (w *WSLContainer) ImagePull(name string, opts ...string) (string, error) {
	args := append([]string{"pull"}, opts...)
	args = append(args, name)
	return w.buildCmd(Image, args...)
}

// ImageTag tags a source image as a new reference.
func (w *WSLContainer) ImageTag(src, dst string) (string, error) {
	return w.buildCmd(Image, "tag", src, dst)
}

func (w *WSLContainer) ImageRemove(name string, force bool, opts ...string) (string, error) {
	args := []string{"rm"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, opts...)
	args = append(args, name)
	return w.buildCmd(Image, args...)
}

func (w *WSLContainer) ImageInspect(name string, opts ...string) (string, error) {
	args := append([]string{"inspect"}, opts...)
	args = append(args, name)
	return w.buildCmd(Image, args...)
}

// ImageInspectAll inspects several images in one call and returns a JSON
// array with one object per image.
func (w *WSLContainer) ImageInspectAll(refs ...string) (string, error) {
	return w.buildCmd(Image, append([]string{"inspect"}, refs...)...)
}

func (w *WSLContainer) ImageHistory(name string) (string, error) {
	return w.buildCmd(Image, "history", name)
}

// ImageSave saves one or more images into a tarball.
func (w *WSLContainer) ImageSave(outFile string, names ...string) (string, error) {
	args := append([]string{"save", "--output", outFile}, names...)
	return w.buildCmd(Image, args...)
}

// ImageLoad loads an image from a tarball.
func (w *WSLContainer) ImageLoad(inFile string) (string, error) {
	return w.buildCmd(Image, "load", "--input", inFile)
}

func (w *WSLContainer) ImageSearch(term string, opts ...string) (string, error) {
	args := append([]string{"search"}, opts...)
	args = append(args, term)
	return w.buildCmd(Image, args...)
}

// ImageBuild builds an image from a context directory or tarball.
// opts may carry --tag, --file, --build-arg, --no-cache, --pull, --platform.
func (w *WSLContainer) ImageBuild(contextDir string, opts ...string) (string, error) {
	args := append([]string{"build"}, opts...)
	args = append(args, contextDir)
	return w.buildCmd(Image, args...)
}

// ImageBuildStdin builds an image from a tar build context read from r.
func (w *WSLContainer) ImageBuildStdin(r io.Reader, opts ...string) (string, error) {
	args := append([]string{"build"}, opts...)
	args = append(args, "-")
	return w.buildCmdStdin(r, Image, args...)
}

func (w *WSLContainer) ImagePrune(opts ...string) (string, error) {
	args := append([]string{"prune"}, opts...)
	return w.buildCmd(Image, args...)
}

/* -------------------------------------------
 * Network
 * ------------------------------------------- */

func (w *WSLContainer) NetworkList(opts ...string) (string, error) {
	args := append([]string{"ls"}, opts...)
	return w.buildCmd(Network, args...)
}

// NetworkCreate creates a network; opts may carry --driver, --subnet,
// --gateway, --label, and arbitrary --opt key=value pairs (supported by
// wslc per the GA announcement).
func (w *WSLContainer) NetworkCreate(name string, opts ...string) (string, error) {
	args := append([]string{"create"}, opts...)
	args = append(args, name)
	return w.buildCmd(Network, args...)
}

func (w *WSLContainer) NetworkRemove(name string) (string, error) {
	return w.buildCmd(Network, "rm", name)
}

func (w *WSLContainer) NetworkInspect(name string, opts ...string) (string, error) {
	args := append([]string{"inspect"}, opts...)
	args = append(args, name)
	return w.buildCmd(Network, args...)
}

// NetworkInspectAll inspects several networks in one call and returns a JSON
// array with one object per network.
func (w *WSLContainer) NetworkInspectAll(names ...string) (string, error) {
	return w.buildCmd(Network, append([]string{"inspect"}, names...)...)
}

// NetworkConnect attaches a container to a network.
// opts may carry --network-alias, --ip, --link, --link-local-ip, --driver-opt.
func (w *WSLContainer) NetworkConnect(network, container string, opts ...string) (string, error) {
	args := append([]string{"connect"}, opts...)
	args = append(args, network, container)
	return w.buildCmd(Network, args...)
}

func (w *WSLContainer) NetworkDisconnect(network, container string, opts ...string) (string, error) {
	args := append([]string{"disconnect"}, opts...)
	args = append(args, network, container)
	return w.buildCmd(Network, args...)
}

func (w *WSLContainer) NetworkPrune(opts ...string) (string, error) {
	args := append([]string{"prune"}, opts...)
	return w.buildCmd(Network, args...)
}

/* -------------------------------------------
 * Volume
 * ------------------------------------------- */

func (w *WSLContainer) VolumeList(opts ...string) (string, error) {
	args := append([]string{"ls"}, opts...)
	return w.buildCmd(Volume, args...)
}

// VolumeCreate creates a named volume; opts may carry --driver, --label, --opt.
// If name is empty, wslc generates an anonymous one.
func (w *WSLContainer) VolumeCreate(name string, opts ...string) (string, error) {
	args := append([]string{"create"}, opts...)
	if name != "" {
		args = append(args, name)
	}
	return w.buildCmd(Volume, args...)
}

func (w *WSLContainer) VolumeRemove(name string, force bool) (string, error) {
	args := []string{"rm"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, name)
	return w.buildCmd(Volume, args...)
}

func (w *WSLContainer) VolumeInspect(name string) (string, error) {
	return w.buildCmd(Volume, "inspect", name)
}

func (w *WSLContainer) VolumePrune(opts ...string) (string, error) {
	args := append([]string{"prune"}, opts...)
	return w.buildCmd(Volume, args...)
}
