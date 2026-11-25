package adapter

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/randv2"
	"golang.org/x/exp/slices"
)

const (
	maxShortBackoff = 30 * time.Minute
	longOutage      = 24 * time.Hour
	coldThreshold   = 5
)

type urlTestOutcome string

const (
	urlTestSuccess         urlTestOutcome = "success"
	urlTestCanceled        urlTestOutcome = "canceled"
	urlTestTargetFailure   urlTestOutcome = "target_or_unknown_failure"
	urlTestStatusMismatch  urlTestOutcome = "unexpected_http_status"
	urlTestInvalidTarget   urlTestOutcome = "invalid_test_url"
	urlTestUpstreamFailure urlTestOutcome = "proxy_endpoint_failure"
	urlTestAuthRejected    urlTestOutcome = "proxy_auth_rejected"
)

type backoffWindow struct {
	failures int
	first    time.Time
	next     time.Time
	cold     int
	stopped  bool
}

func (w *backoffWindow) fail(now time.Time, interval time.Duration, coldEligible bool, jitter float64) {
	if w.failures == 0 {
		w.first = now
	}
	w.failures++
	if coldEligible && w.failures >= coldThreshold {
		if w.cold < 3 {
			w.cold++
		}
		delay := [...]time.Duration{time.Hour, 6 * time.Hour, longOutage}[w.cold-1]
		// Long cooldowns have a minimum: jitter must not exceed one probe per day.
		w.next = now.Add(delay + time.Duration(float64(delay/10)*jitter))
		return
	}
	delay := interval
	for i := 1; i < w.failures && delay < maxShortBackoff; i++ {
		delay *= 2
	}
	if delay > maxShortBackoff {
		delay = maxShortBackoff
	}
	w.next = now.Add(delay - time.Duration(float64(delay/10)*jitter))
}

type targetBackoff struct {
	url     string
	status  utils.IntRanges[uint16]
	window  backoffWindow
	probing bool
}

type urlTestBackoff struct {
	mu              sync.Mutex
	upstream        backoffWindow
	upstreamProbing bool
	everSucceeded   bool
	targets         []*targetBackoff
}

type urlTestProbe struct {
	interval time.Duration // zero for manual and failure-recovery checks
	upstream bool
	target   *targetBackoff
}

type backoffEvent struct {
	scope    string
	state    string
	failures int
	next     time.Time
}

// AutomaticURLTest runs a scheduled check only when the node and the specific
// test are due. Manual callers keep using C.Proxy.URLTest without admission.
func AutomaticURLTest(ctx context.Context, proxy C.Proxy, url string, expectedStatus utils.IntRanges[uint16], interval time.Duration) (delay uint16, skipped bool, err error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if p, ok := proxy.(*Proxy); ok && interval > 0 {
		probe, ok := p.healthBackoff.begin(url, expectedStatus, interval, time.Now())
		if !ok {
			return 0, true, nil
		}
		delay, err = p.urlTest(ctx, url, expectedStatus, probe)
	} else {
		delay, err = proxy.URLTest(ctx, url, expectedStatus)
	}
	return delay, false, err
}

func (b *urlTestBackoff) targetIndex(url string, status utils.IntRanges[uint16]) int {
	for i, target := range b.targets {
		if target.url == url && slices.Equal(target.status, status) {
			return i
		}
	}
	return -1
}

func (b *urlTestBackoff) begin(url string, status utils.IntRanges[uint16], interval time.Duration, now time.Time) (urlTestProbe, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.upstream.stopped || b.upstreamProbing || now.Before(b.upstream.next) {
		return urlTestProbe{}, false
	}
	probe := urlTestProbe{interval: interval, upstream: b.upstream.failures != 0}
	if i := b.targetIndex(url, status); i >= 0 {
		target := b.targets[i]
		if target.window.stopped || target.probing || now.Before(target.window.next) {
			return urlTestProbe{}, false
		}
		target.probing = true
		probe.target = target
	}
	b.upstreamProbing = probe.upstream
	return probe, true
}

func urlTestJitter(outcome urlTestOutcome, probe urlTestProbe) float64 {
	if probe.interval == 0 || outcome == urlTestSuccess {
		return 0
	}
	return randv2.Float64()
}

func (b *urlTestBackoff) finish(url string, status utils.IntRanges[uint16], probe urlTestProbe, outcome urlTestOutcome, now time.Time, jitter float64) (events [2]backoffEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe.upstream {
		b.upstreamProbing = false
	}
	if probe.target != nil {
		probe.target.probing = false
	}
	if outcome == urlTestCanceled || (probe.interval == 0 && outcome != urlTestSuccess) {
		return
	}
	if outcome == urlTestSuccess {
		b.everSucceeded = true
		if b.upstream != (backoffWindow{}) {
			b.upstream = backoffWindow{}
			events[0] = backoffEvent{scope: "upstream", state: "cleared"}
		}
		if i := b.targetIndex(url, status); i >= 0 {
			last := len(b.targets) - 1
			b.targets[i] = b.targets[last]
			b.targets[last] = nil
			b.targets = b.targets[:last]
			events[1] = backoffEvent{scope: "target", state: "cleared"}
		}
		return
	}

	if outcome == urlTestAuthRejected || outcome == urlTestUpstreamFailure {
		if b.upstream.stopped {
			return
		}
		if outcome == urlTestAuthRejected {
			b.upstream.stopped = true
			b.upstream.failures++
			b.upstream.next = time.Time{}
			events[0] = backoffEvent{scope: "upstream", state: "stopped", failures: b.upstream.failures}
		} else if probe.upstream || b.upstream.failures == 0 {
			// Overlapping checks that started before cooling down do not advance it.
			coldEligible := !b.everSucceeded || (!b.upstream.first.IsZero() && now.Sub(b.upstream.first) >= longOutage)
			b.upstream.fail(now, probe.interval, coldEligible, jitter)
			state := "retry"
			if b.upstream.cold != 0 {
				state = "cold"
			}
			events[0] = backoffEvent{scope: "upstream", state: state, failures: b.upstream.failures, next: b.upstream.next}
		}
		return
	}

	if probe.upstream && outcome != urlTestInvalidTarget && !b.upstream.stopped {
		// This retry no longer supplies evidence of an endpoint failure. Only
		// the tested target may back off; don't keep other targets cold.
		b.upstream = backoffWindow{}
		events[0] = backoffEvent{scope: "upstream", state: "cleared"}
	}
	i := b.targetIndex(url, status)
	var target *targetBackoff
	if i < 0 {
		target = &targetBackoff{url: url, status: status}
		b.targets = append(b.targets, target)
	} else {
		target = b.targets[i]
		if target.window.stopped || (probe.target != target && outcome != urlTestInvalidTarget) {
			return
		}
	}
	if outcome == urlTestInvalidTarget {
		target.window.stopped = true
		target.window.failures++
		target.window.next = time.Time{}
		events[1] = backoffEvent{scope: "target", state: "stopped", failures: target.window.failures}
	} else {
		target.window.fail(now, probe.interval, false, jitter)
		events[1] = backoffEvent{scope: "target", state: "retry", failures: target.window.failures, next: target.window.next}
	}
	return
}
