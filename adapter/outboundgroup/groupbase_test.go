package outboundgroup

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type filterTestProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
}

func (p *filterTestProvider) VehicleType() P.VehicleType { return P.File }
func (p *filterTestProvider) HealthCheckURL() string     { return "" }
func (p *filterTestProvider) Version() uint32            { return 1 }
func (p *filterTestProvider) Proxies() []C.Proxy         { return p.proxies }
func (p *filterTestProvider) Touch()                     {}

func TestParseProxyGroupFilters(t *testing.T) {
	names := []string{"HK-2", "JP-2", "HK-1", "JP-1", "US", "HK`3"}
	proxyMap := map[string]C.Proxy{"COMPATIBLE": adapter.NewProxy(outbound.NewCompatible())}
	pd := &filterTestProvider{}
	for _, name := range names {
		proxyMap[name] = adapter.NewProxy(outbound.NewDirectWithOption(outbound.DirectOption{Name: name}))
		pd.proxies = append(pd.proxies, proxyMap[name])
	}

	for _, tc := range []struct {
		name       string
		filter     any
		exclude    any
		explicit   []string
		want       []string
		wantForUse []string
	}{
		{"intersection in source order", []any{"^HK", "-"}, []any{}, nil, []string{"HK-2", "HK-1"}, nil},
		{"exclude any", []any{"^(HK|JP)", "-"}, []any{"HK-1", "JP-2"}, nil, []string{"HK-2", "JP-1"}, nil},
		{"no intersection", []string{"^JP", "^HK"}, []string{}, nil, []string{"COMPATIBLE"}, nil},
		{"explicit proxies", []string{"^JP", "-2$"}, []string{}, []string{"US"}, []string{"US", "JP-2"}, nil},
		{"legacy", "^JP`-", "HK-1`JP-1", nil, []string{"HK-2", "JP-2", "JP-2"}, []string{"JP-2", "HK-2"}},
		{"literal backtick", []string{"^HK`3$", "^HK"}, []string{"^HK`2$"}, nil, []string{"HK`3"}, nil},
		{"empty", []any{}, []any{}, nil, names, nil},
	} {
		for _, source := range []string{"include-all-proxies", "use"} {
			t.Run(source+"/"+tc.name, func(t *testing.T) {
				options := map[string]any{"name": "group", "type": "select", "filter": tc.filter, "exclude-filter": tc.exclude}
				if tc.explicit != nil {
					options["proxies"] = slices.Clone(tc.explicit)
				}
				want := tc.want
				if source == "use" {
					options["use"] = []string{"nodes"}
					if tc.wantForUse != nil {
						want = tc.wantForUse
					}
				} else {
					options["include-all-proxies"] = true
				}
				providers := map[string]P.ProxyProvider{"nodes": pd}
				group, err := ParseProxyGroup(options, proxyMap, providers, names, nil, C.DefaultHealthCheckConcurrency)
				if err != nil {
					t.Fatal(err)
				}
				var got []string
				for _, proxy := range group.Proxies() {
					got = append(got, proxy.Name())
				}
				if !slices.Equal(got, want) {
					t.Fatalf("got %q, want %q", got, want)
				}
			})
		}
	}
}

type urlTestConcurrencyProxy struct {
	C.Proxy
	name    string
	started chan<- struct{}
	release <-chan struct{}
	active  *atomic.Int32
	maximum *atomic.Int32
}

func (p *urlTestConcurrencyProxy) Name() string {
	return p.name
}

func (p *urlTestConcurrencyProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	running := p.active.Add(1)
	defer p.active.Add(-1)

	for current := p.maximum.Load(); running > current; current = p.maximum.Load() {
		if p.maximum.CompareAndSwap(current, running) {
			break
		}
	}

	p.started <- struct{}{}
	<-p.release
	return 1, nil
}

func TestGroupBaseURLTestLimitsConcurrency(t *testing.T) {
	const proxyCount = 12
	for _, tc := range []struct {
		name       string
		global     int
		override   any
		concurrent int
		automatic  bool
	}{
		{name: "default automatic", global: C.DefaultHealthCheckConcurrency, concurrent: 6, automatic: true},
		{name: "inherit", global: 3, concurrent: 3},
		{name: "override", global: 3, override: 2, concurrent: 2},
		{name: "inherit unlimited", global: 0, concurrent: proxyCount},
		{name: "override to unlimited automatic", global: 3, override: 0, concurrent: proxyCount, automatic: true},
		{name: "override unlimited", global: 0, override: 2, concurrent: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, proxyCount)
			release := make(chan struct{})
			defer func() {
				if release != nil {
					close(release)
				}
			}()
			var active, maximum atomic.Int32
			proxyMap := map[string]C.Proxy{"COMPATIBLE": adapter.NewProxy(outbound.NewCompatible())}
			names := make([]string, 0, proxyCount)
			for i := 0; i < proxyCount; i++ {
				name := fmt.Sprintf("proxy-%d", i)
				names = append(names, name)
				proxyMap[name] = &urlTestConcurrencyProxy{
					name: name, started: started, release: release, active: &active, maximum: &maximum,
				}
			}

			options := map[string]any{"name": "group", "type": "select", "proxies": names}
			if tc.override != nil {
				options["health-check-concurrency"] = tc.override
			}
			providers := make(map[string]P.ProxyProvider)
			group, err := ParseProxyGroup(options, proxyMap, providers, nil, nil, tc.global)
			if err != nil {
				t.Fatal(err)
			}
			type result struct {
				delays map[string]uint16
				err    error
			}
			done := make(chan result, 1)
			go func() {
				if tc.automatic {
					delays, err := group.(*Selector).urlTest(context.Background(), "https://example.com", nil, time.Minute)
					done <- result{delays, err}
					return
				}
				delays, err := group.URLTest(context.Background(), "https://example.com", nil)
				done <- result{delays, err}
			}()

			deadline := time.NewTimer(time.Second)
			defer deadline.Stop()
			for i := 0; i < tc.concurrent; i++ {
				select {
				case <-started:
				case <-deadline.C:
					t.Fatalf("only %d of %d concurrent URL tests started", i, tc.concurrent)
				}
			}
			if tc.concurrent < proxyCount {
				select {
				case <-started:
					t.Fatalf("started more than %d concurrent URL tests", tc.concurrent)
				case <-time.After(25 * time.Millisecond):
				}
			}
			close(release)
			release = nil
			select {
			case res := <-done:
				if res.err != nil || len(res.delays) != proxyCount {
					t.Fatalf("URLTest returned %d delays, error %v; want %d delays", len(res.delays), res.err, proxyCount)
				}
			case <-deadline.C:
				t.Fatal("URLTest did not finish")
			}
			if got := int(maximum.Load()); got != tc.concurrent {
				t.Errorf("maximum concurrent URL tests = %d, want %d", got, tc.concurrent)
			}
		})
	}
}

type urlTestTimedProxy struct {
	C.Proxy
	name    string
	work    time.Duration
	started *atomic.Int32
}

func (p *urlTestTimedProxy) Name() string {
	return p.name
}

func (p *urlTestTimedProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.started.Add(1)
	timer := time.NewTimer(p.work)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-timer.C:
		return 1, nil
	}
}

// Worker-pool URLTest must not share one overall deadline across all proxies:
// with concurrency limited, later waves would inherit a nearly-expired budget.
func TestGroupBaseURLTestPerProxyTimeoutAllowsQueuedProxies(t *testing.T) {
	const proxyCount = C.DefaultHealthCheckConcurrency + 2
	const perProxy = 40 * time.Millisecond
	const budget = 100 * time.Millisecond

	var started atomic.Int32
	proxies := make([]C.Proxy, 0, proxyCount)
	for i := 0; i < proxyCount; i++ {
		proxies = append(proxies, &urlTestTimedProxy{
			name:    fmt.Sprintf("proxy-%d", i),
			work:    perProxy,
			started: &started,
		})
	}

	group := &GroupBase{
		providerVersions: []uint32{},
		providerProxies:  proxies,
		testTimeout:      int(budget / time.Millisecond),
	}

	// Mimic GET /group/{name}/delay: per-proxy budget, no overall deadline.
	ctx := WithURLTestTimeout(context.Background(), budget)
	delays, err := group.URLTest(ctx, "https://example.com", nil)
	if err != nil {
		t.Fatalf("URLTest() error = %v", err)
	}
	if len(delays) != proxyCount {
		t.Fatalf("successful delays = %d, want %d", len(delays), proxyCount)
	}
	if got := started.Load(); got != int32(proxyCount) {
		t.Fatalf("started = %d, want %d", got, proxyCount)
	}
}

func TestGroupBaseURLTestPropagatesParentCancel(t *testing.T) {
	const proxyCount = C.DefaultHealthCheckConcurrency + 2
	const perProxy = time.Second

	var started atomic.Int32
	proxies := make([]C.Proxy, 0, proxyCount)
	for i := 0; i < proxyCount; i++ {
		proxies = append(proxies, &urlTestTimedProxy{
			name:    fmt.Sprintf("proxy-%d", i),
			work:    perProxy,
			started: &started,
		})
	}

	group := &GroupBase{
		providerVersions: []uint32{},
		providerProxies:  proxies,
		testTimeout:      5000,
	}

	ctx, cancel := context.WithCancel(WithURLTestTimeout(context.Background(), perProxy))
	done := make(chan struct{})
	var delays map[string]uint16
	var err error
	go func() {
		delays, err = group.URLTest(ctx, "https://example.com", nil)
		close(done)
	}()

	// Wait until the first wave is in flight, then abort the request.
	deadline := time.Now().Add(time.Second)
	for started.Load() < C.DefaultHealthCheckConcurrency && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if started.Load() < C.DefaultHealthCheckConcurrency {
		t.Fatal("workers did not start")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("URLTest did not return after parent cancel")
	}
	if err == nil {
		t.Fatalf("URLTest() error = nil, want timeout after cancel; delays=%v", delays)
	}
	if len(delays) != 0 {
		t.Fatalf("delays = %v, want empty after cancel", delays)
	}
}
