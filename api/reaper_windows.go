//go:build windows

package api

import (
	"errors"
	"net"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	kernel32DLL                     = windows.NewLazySystemDLL("kernel32.dll")
	procGetNamedPipeClientProcessId = kernel32DLL.NewProc("GetNamedPipeClientProcessId")
	procPeekNamedPipe               = kernel32DLL.NewProc("PeekNamedPipe")
)

const processPollInterval = 500 * time.Millisecond

func connFd(conn net.Conn) (uintptr, bool) {
	fc, ok := conn.(interface{ Fd() uintptr })
	if !ok {
		return 0, false
	}
	fd := fc.Fd()
	return fd, fd != 0 && fd != ^uintptr(0)
}

func clientProcessID(conn net.Conn) (uint32, bool) {
	fd, ok := connFd(conn)
	if !ok {
		return 0, false
	}
	var pid uint32
	if r1, _, _ := procGetNamedPipeClientProcessId.Call(fd, uintptr(unsafe.Pointer(&pid))); r1 == 0 || pid == 0 {
		return 0, false
	}
	return pid, true
}

// namedPipeState reports whether conn is a Windows named pipe and whether the
// client end is already broken (e.g. closed or crashed, as opposed to an
// allowed message-mode CloseWrite).
func namedPipeState(conn net.Conn) (isPipe, broken bool) {
	fd, ok := connFd(conn)
	if !ok {
		return false, false
	}
	r1, _, err := procPeekNamedPipe.Call(fd, 0, 0, 0, 0, 0)
	if r1 != 0 {
		return true, false
	}
	if errors.Is(err, windows.ERROR_BROKEN_PIPE) || errors.Is(err, windows.ERROR_PIPE_NOT_CONNECTED) {
		return true, true
	}
	return false, false
}

// processWaiter shares one manual-reset stop event across all watched PIDs so
// Close can wake every waiter and close the handle after all goroutines return.
type processWaiter struct {
	stopEvt windows.Handle
	stopCh  chan struct{}
}

func newProcessWaiter() *processWaiter {
	evt, _ := windows.CreateEvent(nil, 1, 0, nil)
	return &processWaiter{stopEvt: evt, stopCh: make(chan struct{})}
}

func (w *processWaiter) SignalStop() {
	close(w.stopCh)
	if w.stopEvt != 0 {
		_ = windows.SetEvent(w.stopEvt)
	}
}

func (w *processWaiter) Destroy() {
	if w.stopEvt != 0 {
		_ = windows.CloseHandle(w.stopEvt)
		w.stopEvt = 0
	}
}

// Watch invokes onDone(true) when pid exits or onDone(false) on SignalStop.
// Uses OpenProcess(SYNCHRONIZE) + WaitForMultipleObjects, falling back to
// CreateToolhelp32Snapshot polling on ERROR_ACCESS_DENIED (elevated client
// talking to a non-elevated wslc-socket).
func (w *processWaiter) Watch(pid uint32, onDone func(exited bool)) error {
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, pid)
	if err == nil {
		if w.stopEvt == 0 {
			_ = windows.CloseHandle(h)
			return errors.New("process waiter stop event unavailable")
		}
		go func() {
			defer windows.CloseHandle(h)
			event, err := windows.WaitForMultipleObjects([]windows.Handle{h, w.stopEvt}, false, windows.INFINITE)
			onDone(err == nil && event == windows.WAIT_OBJECT_0)
		}()
		return nil
	}
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return errProcessGone
	}
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return w.pollSnapshot(pid, onDone)
	}
	return err
}

func (w *processWaiter) pollSnapshot(pid uint32, onDone func(exited bool)) error {
	exeName, alive, err := findProcessInSnapshot(pid)
	if err != nil {
		return err
	}
	if !alive {
		return errProcessGone
	}
	go func() {
		ticker := time.NewTicker(processPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-w.stopCh:
				onDone(false)
				return
			case <-ticker.C:
				if curExe, stillAlive, err := findProcessInSnapshot(pid); err == nil && (!stillAlive || !strings.EqualFold(curExe, exeName)) {
					onDone(true)
					return
				}
			}
		}
	}()
	return nil
}

func findProcessInSnapshot(pid uint32) (string, bool, error) {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return "", false, err
	}
	defer windows.CloseHandle(snap)
	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	for err = windows.Process32First(snap, &entry); err == nil; err = windows.Process32Next(snap, &entry) {
		if entry.ProcessID == pid {
			return windows.UTF16ToString(entry.ExeFile[:]), true, nil
		}
	}
	if !errors.Is(err, windows.ERROR_NO_MORE_FILES) {
		return "", false, err
	}
	return "", false, nil
}
