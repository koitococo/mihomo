package dialer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
)

func TestEndpointFailureJoinedAttribution(t *testing.T) {
	const endpoint = "proxy.example:443"
	refused := &endpointFailure{address: endpoint, err: syscall.ECONNREFUSED}
	timedOut := &endpointFailure{address: endpoint, err: context.DeadlineExceeded}
	wrapped := fmt.Errorf("connect failed: %w", errors.Join(refused, timedOut))
	if !IsEndpointFailure(wrapped, endpoint) || !errors.Is(wrapped, syscall.ECONNREFUSED) || !errors.Is(wrapped, context.DeadlineExceeded) {
		t.Fatalf("joined endpoint failures lost attribution or cause: %v", wrapped)
	}
	for _, unknown := range []error{
		syscall.ECONNREFUSED,
		&endpointFailure{address: "other.example:443", err: syscall.ECONNRESET},
	} {
		if IsEndpointFailure(errors.Join(refused, unknown), endpoint) {
			t.Fatalf("mixed attempt results unexpectedly attributed: %v", unknown)
		}
	}
}

func TestSocketConnectFailureRequiresMatchingOperation(t *testing.T) {
	addr := &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443}
	err := &net.OpError{Op: "dial", Net: "tcp", Addr: addr, Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}
	if !isSocketConnectFailure(err, addr.String()) {
		t.Fatal("connection refusal at the dialed address was not attributed")
	}
	if isSocketConnectFailure(err, "192.0.2.2:443") {
		t.Fatal("connection refusal attributed to another address")
	}
	err.Op = "read"
	if isSocketConnectFailure(err, addr.String()) {
		t.Fatal("stream failure attributed to connecting")
	}
	err.Op = "dial"
	err.Err = &os.SyscallError{Syscall: "bind", Err: syscall.ECONNREFUSED}
	if isSocketConnectFailure(err, addr.String()) {
		t.Fatal("local socket setup failure attributed to connecting")
	}
}
