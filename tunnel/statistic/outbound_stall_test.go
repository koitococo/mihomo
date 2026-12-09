package statistic

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
)

func TestOutboundWriteStallRelaySnapshot(t *testing.T) {
	client, inbound := net.Pipe()
	outbound, server := net.Pipe()
	const ioTimeout = 5 * time.Second
	for _, peer := range []net.Conn{client, server} {
		defer peer.Close()
		if err := peer.SetDeadline(time.Now().Add(ioTimeout)); err != nil {
			t.Fatal(err)
		}
	}

	payload := bytes.Repeat([]byte("relay upload\n"), 32*1024)
	waiting := make(chan struct{})
	source := &outboundStallRelaySource{Conn: inbound, remaining: len(payload), waiting: waiting}
	manager := &Manager{}
	tracker := NewTCPTracker(&outboundStallRelayConn{
		ExtendedConn: N.NewExtendedConn(outbound),
		chain:        C.Chain{"test-proxy"},
	}, manager, &C.Metadata{}, nil, 0, 0, true)

	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		N.Relay(source, tracker)
	}()
	t.Cleanup(func() {
		select {
		case <-relayDone:
		case <-time.After(ioTimeout):
			t.Error("relay did not exit after closing its peers")
		}
	})

	readHealth := func(now time.Time) json.RawMessage {
		t.Helper()
		data, err := json.Marshal(manager.snapshot(now))
		if err != nil {
			t.Fatal(err)
		}
		var snapshot struct {
			Connections []struct {
				ID             string          `json:"id"`
				OutboundHealth json.RawMessage `json:"outboundHealth"`
			} `json:"connections"`
		}
		if err := json.Unmarshal(data, &snapshot); err != nil {
			t.Fatal(err)
		}
		if len(snapshot.Connections) != 1 || snapshot.Connections[0].ID != tracker.ID() {
			t.Fatalf("expected the relay connection in the snapshot, got %s", data)
		}
		return snapshot.Connections[0].OutboundHealth
	}
	assertUnmarked := func(stage string, now time.Time) {
		t.Helper()
		if health := readHealth(now); len(health) != 0 {
			t.Fatalf("%s: unexpected outboundHealth %s", stage, health)
		}
	}
	readFull := func(peer net.Conn, dst []byte) {
		t.Helper()
		if _, err := io.ReadFull(peer, dst); err != nil {
			t.Fatal(err)
		}
	}
	writeAsync := func(peer net.Conn, data []byte) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := peer.Write(data)
			done <- err
		}()
		return done
	}
	forwardResponse := func(response string) {
		t.Helper()
		done := writeAsync(server, []byte(response))
		got := make([]byte, len(response))
		readFull(client, got)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if string(got) != response {
			t.Fatalf("response = %q, want %q", got, response)
		}
	}

	assertUnmarked("idle before upload", time.Now().Add(2*outboundWriteStallThreshold))
	earliestWrite := time.Now()
	uploadDone := writeAsync(client, payload)
	got := make([]byte, len(payload))
	// A one-byte read proves the write has started, but leaves the rest blocked on the pipe.
	readFull(server, got[:1])
	latestWrite := time.Now()
	assertUnmarked("blocked below threshold", earliestWrite.Add(outboundWriteStallThreshold-time.Millisecond))

	stalledAt := latestWrite.Add(outboundWriteStallThreshold + time.Second)
	assertStalled := func(stage string) {
		t.Helper()
		var health struct {
			Status    string `json:"status"`
			BlockedMs int64  `json:"blockedMs"`
		}
		raw := readHealth(stalledAt)
		if err := json.Unmarshal(raw, &health); err != nil {
			t.Fatalf("%s: expected outboundHealth for the stalled upload, got %q: %v", stage, raw, err)
		}
		minMs := stalledAt.Sub(latestWrite).Milliseconds()
		maxMs := stalledAt.Sub(earliestWrite).Milliseconds()
		if health.Status != "outbound_write_stalled" || health.BlockedMs < minMs || health.BlockedMs > maxMs {
			t.Fatalf("%s: outboundHealth = %s, want outbound_write_stalled with blockedMs in [%d, %d]", stage, raw, minMs, maxMs)
		}
	}
	assertStalled("before any response")
	forwardResponse("partial response")
	assertStalled("after forwarding a partial response")

	readFull(server, got[1:])
	if err := <-uploadDone; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("relay corrupted the upload while recovering from a stalled write")
	}
	select {
	case <-waiting:
	case <-time.After(ioTimeout):
		t.Fatal("relay did not return to reading after forwarding the upload")
	}
	assertUnmarked("waiting for the rest of the response after recovery", time.Now().Add(2*outboundWriteStallThreshold))
	forwardResponse(" remaining response")
}

type outboundStallRelaySource struct {
	net.Conn
	remaining int
	waiting   chan struct{}
}

func (s *outboundStallRelaySource) Read(p []byte) (int, error) {
	// The next read after the last upload byte cannot start until the final write returns.
	if s.remaining == 0 && s.waiting != nil {
		close(s.waiting)
		s.waiting = nil
	}
	n, err := s.Conn.Read(p)
	s.remaining -= n
	return n, err
}

type outboundStallRelayConn struct {
	N.ExtendedConn
	chain C.Chain
}

func (c *outboundStallRelayConn) Chains() C.Chain           { return c.chain }
func (c *outboundStallRelayConn) ProviderChains() C.Chain   { return nil }
func (c *outboundStallRelayConn) RemoteDestination() string { return c.RemoteAddr().String() }
func (c *outboundStallRelayConn) AppendToChains(a C.ProxyAdapter) {
	c.chain = append(c.chain, a.Name())
}
