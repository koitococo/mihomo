package dialer

import (
	"context"
	"errors"
	"net"
	"os"
	"syscall"
)

type endpointFailure struct {
	err     error
	address string
}

func (e *endpointFailure) Error() string { return e.err.Error() }
func (e *endpointFailure) Unwrap() error { return e.err }

// IsEndpointFailure reports whether every failure was attributed to dialing or
// resolving the given endpoint. An unknown attempt makes a joined result unknown.
func IsEndpointFailure(err error, address string) bool {
	if address == "" {
		return false
	}
	for err != nil {
		switch e := err.(type) {
		case *endpointFailure:
			return e.address == address
		case interface{ Unwrap() []error }:
			parts := e.Unwrap()
			for _, part := range parts {
				if !IsEndpointFailure(part, address) {
					return false
				}
			}
			return len(parts) > 0
		default:
			err = errors.Unwrap(err)
		}
	}
	return false
}

func isSocketConnectFailure(err error, address string) bool {
	// Require a real net.Dialer operation for this numeric destination, not a
	// dialer-proxy status or an errno found in an arbitrary error chain.
	op, ok := err.(*net.OpError)
	if !ok || op.Op != "dial" || op.Addr == nil || op.Addr.String() != address {
		return false
	}
	switch cause := op.Err.(type) {
	case *os.SyscallError:
		if cause.Syscall != "connect" && cause.Syscall != "connectex" {
			return false
		}
		return cause.Err == syscall.ECONNREFUSED || cause.Err == syscall.ECONNRESET || cause.Err == syscall.ETIMEDOUT
	default:
		return errors.Is(cause, context.DeadlineExceeded) || cause == os.ErrDeadlineExceeded
	}
}
