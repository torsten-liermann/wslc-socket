//go:build !windows

package api

import (
	"errors"
	"net"
)

func clientProcessID(net.Conn) (uint32, bool) {
	return 0, false
}

func namedPipeState(net.Conn) (bool, bool) {
	return false, false
}

type processWaiter struct{}

func newProcessWaiter() *processWaiter { return &processWaiter{} }
func (*processWaiter) SignalStop()     {}
func (*processWaiter) Destroy()        {}
func (*processWaiter) Watch(uint32, func(bool)) error {
	return errors.New("named pipe client process watching is only supported on Windows")
}
