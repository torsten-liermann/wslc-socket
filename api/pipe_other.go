//go:build !windows

package api

import (
	"context"
	"net"
	"sync"
)

func watchPipeDisconnect(context.Context, net.Conn, *sync.Mutex, *bool, func()) {}
