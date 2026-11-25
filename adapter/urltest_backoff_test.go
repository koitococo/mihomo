package adapter

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
)

const (
	checkURL = "https://example.test/204"
	otherURL = "https://other.test/204"
)

func TestURLTestBackoffColdProbeIsShared(t *testing.T) {
	var b urlTestBackoff
	now := time.Unix(0, 0)
	for i, delay := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour, 24 * time.Hour} {
		probe, ok := b.begin(checkURL, nil, time.Minute, now)
		if !ok {
			t.Fatalf("attempt %d is not eligible at %s", i+1, now)
		}
		if i > 0 {
			if second, ok := b.begin(otherURL, nil, time.Second, now); ok {
				b.finish(otherURL, nil, second, urlTestCanceled, now, 0)
				t.Fatal("another URL reclaimed the same upstream probe")
			}
		}
		b.finish(checkURL, nil, probe, urlTestUpstreamFailure, now, 0)
		now = now.Add(delay)
		b.finish(otherURL, nil, urlTestProbe{}, urlTestUpstreamFailure, now.Add(-time.Second), 0)
		if _, ok := b.begin(otherURL, nil, time.Second, now.Add(-time.Nanosecond)); ok {
			t.Fatalf("attempt %d allowed a probe before %s", i+1, now)
		}
	}
	b.finish(otherURL, nil, urlTestProbe{}, urlTestSuccess, now.Add(-time.Hour), 0)
	if _, ok := b.begin(checkURL, nil, time.Minute, now.Add(-time.Hour)); !ok {
		t.Fatal("manual success on another URL did not lift upstream cooling")
	}
}

func TestURLTestBackoffKnownNodeUsesShortRetriesForFirstDay(t *testing.T) {
	var b urlTestBackoff
	now := time.Unix(0, 0)
	b.finish(checkURL, nil, urlTestProbe{}, urlTestSuccess, now, 0)
	for i := 0; i <= 48; i++ {
		probe, ok := b.begin(checkURL, nil, 30*time.Minute, now)
		if !ok {
			t.Fatalf("attempt %d backed off longer than 30 minutes before one day", i+1)
		}
		b.finish(checkURL, nil, probe, urlTestUpstreamFailure, now, 0)
		now = now.Add(30 * time.Minute)
	}
	if _, ok := b.begin(checkURL, nil, 30*time.Minute, now); ok {
		t.Fatal("known node did not enter cold backoff after one day")
	}
	if _, ok := b.begin(checkURL, nil, 30*time.Minute, now.Add(30*time.Minute)); !ok {
		t.Fatal("known node's first cold probe is not eligible after one hour")
	}
}

func TestURLTestBackoffIsolatesTargetAndExpectedStatus(t *testing.T) {
	var b urlTestBackoff
	now := time.Unix(0, 0)
	want204 := utils.IntRanges[uint16]{utils.NewRange[uint16](204, 204)}
	for _, delay := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 30 * time.Minute, 30 * time.Minute} {
		probe, ok := b.begin(checkURL, want204, time.Minute, now)
		if !ok {
			t.Fatalf("target failed to become eligible at %s", now)
		}
		b.finish(checkURL, want204, probe, urlTestTargetFailure, now, 0)
		now = now.Add(delay)
	}
	during := now.Add(-time.Second)
	b.finish(otherURL, want204, urlTestProbe{}, urlTestSuccess, during, 0)
	b.finish(checkURL, nil, urlTestProbe{}, urlTestSuccess, during, 0)
	if _, ok := b.begin(checkURL, want204, time.Minute, during); ok {
		t.Fatal("a mismatched URL or status expectation lifted cooldown")
	}
	if _, ok := b.begin(checkURL, nil, time.Minute, during); !ok {
		t.Fatal("target's cooldown leaked into a different status expectation")
	}
	probe, ok := b.begin(checkURL, want204, time.Minute, now)
	if !ok {
		t.Fatal("unknown failures pushed a never-connected target into long cooldown")
	}
	b.finish(checkURL, want204, probe, urlTestCanceled, now, 0)
	if _, ok := b.begin(checkURL, want204, time.Minute, now); !ok {
		t.Fatal("cancellation advanced cooldown or left the probe reserved")
	}
	b.finish(checkURL, want204, urlTestProbe{}, urlTestSuccess, now, 0)
	if _, ok := b.begin(checkURL, want204, time.Minute, now); !ok {
		t.Fatal("manual success on the same test did not restore its normal cadence")
	}
}

func TestURLTestBackoffAuthStopsAutomaticOnly(t *testing.T) {
	var b urlTestBackoff
	now := time.Unix(0, 0)
	b.finish(checkURL, nil, urlTestProbe{}, urlTestAuthRejected, now, 0)
	probe, ok := b.begin(checkURL, nil, time.Minute, now)
	if !ok {
		t.Fatal("manual authentication failure stopped an automatic test")
	}
	b.finish(checkURL, nil, probe, urlTestAuthRejected, now, 0)
	if _, ok := b.begin(otherURL, nil, time.Minute, now.Add(365*24*time.Hour)); ok {
		t.Fatal("configuration stop expired or failed to apply across URLs")
	}
	b.finish(checkURL, nil, urlTestProbe{}, urlTestSuccess, now, 0)
	if _, ok := b.begin(otherURL, nil, time.Minute, now); !ok {
		t.Fatal("manual success did not clear the authentication stop")
	}
}

func TestAutomaticURLTestInvalidURLDoesNotSuppressManualTest(t *testing.T) {
	p := NewProxy(outbound.NewBase(outbound.BaseOption{Name: "test-proxy"}))
	ctx := context.Background()
	const invalid = "ftp://example.test:21"
	if _, skipped, err := AutomaticURLTest(ctx, p, invalid, nil, time.Minute); skipped || err == nil {
		t.Fatalf("first attempt: skipped=%t err=%v, want a configuration failure", skipped, err)
	}
	if _, skipped, err := AutomaticURLTest(ctx, p, invalid, nil, time.Minute); !skipped || err != nil {
		t.Fatalf("second attempt: skipped=%t err=%v, want a skip", skipped, err)
	}
	if _, err := p.URLTest(ctx, invalid, nil); err == nil {
		t.Fatal("manual attempt did not report the configuration failure")
	}
	if _, skipped, err := AutomaticURLTest(ctx, p, checkURL, nil, time.Minute); skipped || err == nil {
		t.Fatalf("different URL: skipped=%t err=%v, want to try and reach unsupported dial", skipped, err)
	}
}

func TestAutomaticURLTestStopsForWrappedProxyAuthRejection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	defer server.Close()
	host, rawPort, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil {
		t.Fatal(err)
	}
	p, err := ParseProxy(map[string]any{"name": "auth-test", "type": "http", "server": host, "port": port})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, skipped, err := AutomaticURLTest(ctx, p, checkURL, nil, time.Minute); skipped || err == nil {
		t.Fatalf("initial check: skipped=%t err=%v, want authentication failure", skipped, err)
	}
	if _, skipped, err := AutomaticURLTest(ctx, p, otherURL, nil, time.Minute); !skipped || err != nil {
		t.Fatalf("different test URL: skipped=%t err=%v, want automatic node-wide stop", skipped, err)
	}
	if _, err := p.URLTest(ctx, otherURL, nil); err == nil {
		t.Fatal("manual check did not report the authentication rejection")
	}
}
