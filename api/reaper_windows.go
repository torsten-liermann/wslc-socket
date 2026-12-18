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
	modKernel32                     = windows.NewLazySystemDLL("kernel32.dll")
	procGetNamedPipeClientProcessId = modKernel32.NewProc("GetNamedPipeClientProcessId")
)

const processPollInterval = 500 * time.Millisecond

type fdConn interface {
	Fd() uintptr
}

// clientProcessID returns the Windows PID of the local process connected to a
// go-winio named pipe connection.
func clientProcessID(conn net.Conn) (uint32, bool) {
	fc, ok := conn.(fdConn)
	if !ok {
		return 0, false
	}
	fd := fc.Fd()
	if fd == 0 || fd == ^uintptr(0) {
		return 0, false
	}
	var pid uint32
	r1, _, _ := procGetNamedPipeClientProcessId.Call(fd, uintptr(unsafe.Pointer(&pid)))
	if r1 == 0 || pid == 0 {
		return 0, false
	}
	return pid, true
}

// watchProcessExit returns a channel that is closed when pid exits.
// It prefers a SYNCHRONIZE process handle (instant notification, immune to PID
// reuse). If OpenProcess fails with ERROR_ACCESS_DENIED (e.g. an elevated
// client talking to a non-elevated wslc-socket), it falls back to polling
// CreateToolhelp32Snapshot and matching the process's executable name.
func watchProcessExit(pid uint32, stop <-chan struct{}) (<-chan struct{}, error) {
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, pid)
	if err == nil {
		return waitProcessHandle(h, stop)
	}
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return nil, errProcessGone
	}
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return pollProcessSnapshot(pid, stop)
	}
	return nil, err
}

func waitProcessHandle(h windows.Handle, stop <-chan struct{}) (<-chan struct{}, error) {
	stopEvt, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.CloseHandle(h)
		return nil, err
	}
	exited := make(chan struct{})
	waitDone := make(chan struct{})

	go func() {
		select {
		case <-stop:
			_ = windows.SetEvent(stopEvt)
		case <-waitDone:
		}
	}()

	go func() {
		defer close(waitDone)
		defer windows.CloseHandle(h)
		defer windows.CloseHandle(stopEvt)

		event, err := windows.WaitForMultipleObjects([]windows.Handle{h, stopEvt}, false, windows.INFINITE)
		if err == nil && event == windows.WAIT_OBJECT_0 {
			close(exited)
		}
	}()

	return exited, nil
}

func pollProcessSnapshot(pid uint32, stop <-chan struct{}) (<-chan struct{}, error) {
	exeName, alive, err := findProcessInSnapshot(pid)
	if err != nil {
		return nil, err
	}
	if !alive {
		return nil, errProcessGone
	}
	exited := make(chan struct{})
	go func() {
		ticker := time.NewTicker(processPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				curExe, stillAlive, err := findProcessInSnapshot(pid)
				if err != nil {
					continue
				}
				if !stillAlive || !strings.EqualFold(curExe, exeName) {
					close(exited)
					return
				}
			}
		}
	}()
	return exited, nil
}

func findProcessInSnapshot(pid uint32) (exeName string, alive bool, err error) {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return "", false, err
	}
	defer windows.CloseHandle(snap)

	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := windows.Process32First(snap, &entry); err != nil {
		return "", false, err
	}
	for {
		if entry.ProcessID == pid {
			return windows.UTF16ToString(entry.ExeFile[:]), true, nil
		}
		if err := windows.Process32Next(snap, &entry); err != nil {
			if errors.Is(err, windows.ERROR_NO_MORE_FILES) {
				return "", false, nil
			}
			return "", false, err
		}
	}
}
