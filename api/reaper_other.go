//go:build !windows

package api

import (
	"errors"
	"net"
)

func clientProcessID(net.Conn) (uint32, bool) {
	return 0, false
}

func watchProcessExit(uint32, <-chan struct{}) (<-chan struct{}, error) {
	return nil, errors.New("named pipe client process watching is only supported on Windows")
}
