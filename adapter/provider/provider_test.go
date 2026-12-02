package provider

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/common/yaml"
	C "github.com/metacubex/mihomo/constant"
)

func testSocks5Mapping(name string, port int, dialerProxy string) map[string]any {
	mapping := map[string]any{
		"name":   name,
		"type":   "socks5",
		"server": "127.0.0.1",
		"port":   port,
	}
	if dialerProxy != "" {
		mapping["dialer-proxy"] = dialerProxy
	}
	return mapping
}

func parseProviderProxySet(t *testing.T, filter string, override overrideSchema, payload []map[string]any) (proxySet, error) {
	t.Helper()

	parser, err := NewProxiesParser("provider-a", nil, map[string]struct{}{}, filter, "", "", "", override, "")
	require.NoError(t, err)

	buf, err := yaml.Marshal(ProxySchema{Proxies: payload})
	require.NoError(t, err)

	return parser(buf)
}

func TestNewProxiesParserKeepsFilteredDialerTargetRaw(t *testing.T) {
	prefix := "visible-"
	suffix := "-node"
	tfo := true
	result, err := parseProviderProxySet(t, "^source$", overrideSchema{
		TFO:              &tfo,
		AdditionalPrefix: &prefix,
		AdditionalSuffix: &suffix,
	}, []map[string]any{
		testSocks5Mapping("source", 1080, "hidden"),
		testSocks5Mapping("hidden", 1081, ""),
	})
	require.NoError(t, err)

	require.Len(t, result.proxies, 1)
	source := result.proxies[0]
	require.Equal(t, "visible-source-node", source.Name())
	require.Equal(t, "hidden", source.ProxyInfo().DialerProxy)
	require.True(t, source.ProxyInfo().TFO)

	require.Len(t, result.dialerProxies, 1)
	hidden, ok := result.dialerProxies["hidden"]
	require.True(t, ok)
	require.NotContains(t, result.dialerProxies, "source")
	require.Equal(t, "hidden", hidden.Name())
	require.Empty(t, hidden.ProxyInfo().DialerProxy)
	require.False(t, hidden.ProxyInfo().TFO)
}

func TestNewProxiesParserBuildsRawDialerChain(t *testing.T) {
	result, err := parseProviderProxySet(t, "^source$", overrideSchema{}, []map[string]any{
		testSocks5Mapping("source", 1080, "first-hop"),
		testSocks5Mapping("first-hop", 1081, "last-hop"),
		testSocks5Mapping("last-hop", 1082, ""),
	})
	require.NoError(t, err)

	require.Len(t, result.proxies, 1)
	require.Equal(t, "first-hop", result.proxies[0].ProxyInfo().DialerProxy)
	require.Len(t, result.dialerProxies, 2)

	firstHop, ok := result.dialerProxies["first-hop"]
	require.True(t, ok)
	require.Equal(t, "first-hop", firstHop.Name())
	require.Equal(t, "last-hop", firstHop.ProxyInfo().DialerProxy)

	lastHop, ok := result.dialerProxies["last-hop"]
	require.True(t, ok)
	require.Equal(t, "last-hop", lastHop.Name())
	require.Empty(t, lastHop.ProxyInfo().DialerProxy)
}

func TestNewProxiesParserRejectsUnavailableDialerTargets(t *testing.T) {
	tests := []struct {
		name   string
		target string
		want   string
	}{
		{
			name:   "missing target",
			target: "missing",
			want:   "proxy [source] dialer-proxy [missing] not found",
		},
		{
			name:   "other provider target",
			target: "other-provider-target",
			want:   "proxy [source] dialer-proxy [other-provider-target] not found",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseProviderProxySet(t, "^source$", overrideSchema{}, []map[string]any{
				testSocks5Mapping("source", 1080, test.target),
			})
			require.EqualError(t, err, test.want)
		})
	}
}

func TestNewProxiesParserRejectsReferencedDuplicateRawDialerTarget(t *testing.T) {
	_, err := parseProviderProxySet(t, "^source$", overrideSchema{}, []map[string]any{
		testSocks5Mapping("source", 1080, "hidden"),
		testSocks5Mapping("hidden", 1081, ""),
		testSocks5Mapping("hidden", 1082, ""),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "hidden")
	require.Contains(t, err.Error(), "duplicate")
}

func TestNewProxiesParserRejectsRawDialerCycle(t *testing.T) {
	_, err := parseProviderProxySet(t, "^source$", overrideSchema{}, []map[string]any{
		testSocks5Mapping("source", 1080, "A"),
		testSocks5Mapping("A", 1081, "B"),
		testSocks5Mapping("B", 1082, "A"),
	})
	require.EqualError(t, err, "proxy [A] has circular dialer-proxy dependency")
}

func TestNewProxiesParserPublishesCompleteDialerProxyGenerations(t *testing.T) {
	oldGeneration, err := parseProviderProxySet(t, "^source$", overrideSchema{}, []map[string]any{
		testSocks5Mapping("source", 1080, "target"),
		testSocks5Mapping("target", 1081, ""),
	})
	require.NoError(t, err)
	newGeneration, err := parseProviderProxySet(t, "^source$", overrideSchema{}, []map[string]any{
		testSocks5Mapping("source", 1080, "target"),
		testSocks5Mapping("target", 1082, ""),
	})
	require.NoError(t, err)

	oldTarget, ok := oldGeneration.dialerProxies["target"]
	require.True(t, ok)
	newTarget, ok := newGeneration.dialerProxies["target"]
	require.True(t, ok)
	oldAddr := oldTarget.Addr()
	newAddr := newTarget.Addr()

	healthCheck := NewHealthCheck(nil, "", 0, 0, false, nil, C.DefaultHealthCheckConcurrency)
	t.Cleanup(healthCheck.close)
	base := &baseProvider{healthCheck: healthCheck}
	base.setProxies(oldGeneration)

	const readers = 8
	const iterations = 2_000
	start := make(chan struct{})
	errs := make(chan string, readers)
	var waitGroup sync.WaitGroup

	for reader := 0; reader < readers; reader++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			<-start
			for iteration := 0; iteration < iterations; iteration++ {
				proxy, ok := base.GetDialerProxy("target")
				if !ok || proxy == nil {
					errs <- "GetDialerProxy observed an incomplete generation"
					return
				}
				if addr := proxy.Addr(); addr != oldAddr && addr != newAddr {
					errs <- "GetDialerProxy observed a mixed generation"
					return
				}
			}
		}()
	}

	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		<-start
		for index := 0; index < iterations; index++ {
			if index%2 == 0 {
				base.setProxies(newGeneration)
			} else {
				base.setProxies(oldGeneration)
			}
		}
	}()

	close(start)
	waitGroup.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

type gatedHealthCheckProxy struct {
	C.Proxy
	started chan<- string
	release <-chan struct{}
}

func (p gatedHealthCheckProxy) URLTest(_ context.Context, url string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.started <- url
	<-p.release
	return 1, nil
}

func TestProviderHealthCheckConcurrency(t *testing.T) {
	const (
		defaultURL = "https://example.com/default"
		extraURL   = "https://example.com/extra"
		proxies    = 6
		total      = 2 * proxies
	)
	payload := make([]map[string]any, proxies)
	for i := range payload {
		payload[i] = testSocks5Mapping(fmt.Sprintf("proxy-%d", i), 1080, "")
	}
	for _, tc := range []struct {
		name      string
		inherited int
		override  any
		want      int
	}{
		{name: "default", inherited: C.DefaultHealthCheckConcurrency, want: 6},
		{name: "inherited", inherited: 3, want: 3},
		{name: "override", inherited: 3, override: 2, want: 2},
		{name: "inherited_unlimited", want: total},
		{name: "override_unlimited", inherited: 3, override: 0, want: total},
		{name: "limit_unlimited_default", override: 2, want: 2},
	} {
		for _, mode := range []string{"manual", "automatic"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				healthCheck := map[string]any{"enable": false, "url": defaultURL}
				if tc.override != nil {
					healthCheck["concurrency"] = tc.override
				}
				provider, err := ParseProxyProvider("gated", map[string]any{
					"type":         "inline",
					"payload":      payload,
					"health-check": healthCheck,
				}, nil, nil, tc.inherited)
				require.NoError(t, err)
				p := provider.(*InlineProvider)
				t.Cleanup(func() { require.NoError(t, p.Close()) })
				p.RegisterHealthCheckTask(extraURL, nil, "", 0)

				started := make(chan string, total)
				release := make(chan struct{})
				wrapped := make([]C.Proxy, 0, proxies)
				for _, proxy := range p.Proxies() {
					wrapped = append(wrapped, gatedHealthCheckProxy{proxy, started, release})
				}
				p.healthCheck.setProxies(wrapped)
				done := make(chan struct{})
				go func() {
					defer close(done)
					if mode == "automatic" {
						p.healthCheck.checkAutomatic()
					} else {
						p.HealthCheck()
					}
				}()
				defer func() {
					close(release)
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("health check did not finish after releasing probes")
					}
				}()

				starts := make(map[string]int, 2)
				deadline := time.NewTimer(5 * time.Second)
				defer deadline.Stop()
				awaitProbe := func() {
					select {
					case url := <-started:
						starts[url]++
					case <-deadline.C:
						t.Fatal("health check did not start the next probe")
					}
				}
				for i := 0; i < tc.want; i++ {
					awaitProbe()
				}
				if tc.want < total {
					select {
					case <-started:
						t.Fatalf("started more than %d probes while all slots were occupied", tc.want)
					case <-time.After(50 * time.Millisecond):
					}
				}
				// Release just one slot at a time; extra-URL probes must be able to
				// use a free slot even while other default-URL probes are blocked.
				for i := tc.want; i < total; i++ {
					release <- struct{}{}
					awaitProbe()
				}
				require.Equal(t, map[string]int{defaultURL: proxies, extraURL: proxies}, starts)
			})
		}
	}
}

func TestParseProxyProviderRejectsNegativeHealthCheckConcurrency(t *testing.T) {
	_, err := ParseProxyProvider("negative", map[string]any{
		"type":         "inline",
		"health-check": map[string]any{"enable": false, "concurrency": -1},
	}, nil, nil, C.DefaultHealthCheckConcurrency)
	require.ErrorContains(t, err, "health-check.concurrency must be non-negative")
}
