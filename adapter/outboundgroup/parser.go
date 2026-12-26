package outboundgroup

import (
	"errors"
	"fmt"
	"strings"

	"github.com/dlclark/regexp2"

	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/common/structure"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
)

var (
	errFormat            = errors.New("format error")
	errType              = errors.New("unsupported type")
	errMissProxy         = errors.New("`use` or `proxies` missing")
	errDuplicateProvider = errors.New("duplicate provider name")
)

type GroupCommonOption struct {
	Name                   string   `group:"name"`
	Type                   string   `group:"type"`
	Proxies                []string `group:"proxies,omitempty"`
	Use                    []string `group:"use,omitempty"`
	URL                    string   `group:"url,omitempty"`
	Interval               int      `group:"interval,omitempty"`
	TestTimeout            int      `group:"timeout,omitempty"`
	HealthCheckConcurrency *int     `group:"health-check-concurrency,omitempty"`
	MaxFailedTimes         int      `group:"max-failed-times,omitempty"`
	EmptyFallback          string   `group:"empty-fallback,omitempty"`
	Lazy                   bool     `group:"lazy,omitempty"`
	DisableUDP             bool     `group:"disable-udp,omitempty"`
	Filter                 any      `group:"filter,omitempty"`
	ExcludeFilter          any      `group:"exclude-filter,omitempty"`
	ExcludeType            string   `group:"exclude-type,omitempty"`
	ExpectedStatus         string   `group:"expected-status,omitempty"`
	IncludeAll             bool     `group:"include-all,omitempty"`
	IncludeAllProxies      bool     `group:"include-all-proxies,omitempty"`
	IncludeAllProviders    bool     `group:"include-all-providers,omitempty"`
	Hidden                 bool     `group:"hidden,omitempty"`
	Icon                   string   `group:"icon,omitempty"`
}

type groupFilters struct {
	regs   []*regexp2.Regexp
	isList bool
}

func (f groupFilters) matchAll(name string) bool {
	for _, re := range f.regs {
		if matched, _ := re.MatchString(name); !matched {
			return false
		}
	}
	return true
}

func compileGroupFilters(value any) (groupFilters, error) {
	var filters groupFilters
	var patterns []string
	switch v := value.(type) {
	case nil:
		return filters, nil
	case groupFilters:
		return v, nil
	case string:
		if v != "" {
			patterns = strings.Split(v, "`")
		}
	case []string:
		filters.isList = true
		patterns = v
	case []any:
		filters.isList = true
		for i, item := range v {
			pattern, ok := item.(string)
			if !ok {
				return groupFilters{}, fmt.Errorf("item %d must be a string", i)
			}
			patterns = append(patterns, pattern)
		}
	default:
		// Preserve the decoder's weak numeric-to-string conversions for scalars.
		var scalar struct {
			Pattern string `group:"pattern"`
		}
		decoder := structure.NewDecoder(structure.Option{TagName: "group", WeaklyTypedInput: true})
		if err := decoder.Decode(map[string]any{"pattern": v}, &scalar); err != nil {
			return groupFilters{}, errors.New("expected a string or a list of strings")
		}
		return compileGroupFilters(scalar.Pattern)
	}

	for i, pattern := range patterns {
		re, err := regexp2.Compile(pattern, regexp2.None)
		if err != nil {
			return groupFilters{}, fmt.Errorf("item %d: %w", i, err)
		}
		filters.regs = append(filters.regs, re)
	}
	return filters, nil
}

func ParseProxyGroup(config map[string]any, proxyMap map[string]C.Proxy, providersMap map[string]P.ProxyProvider, AllProxies []string, AllProviders []string, defaultConcurrency int) (ProxyGroup, error) {
	decoder := structure.NewDecoder(structure.Option{TagName: "group", WeaklyTypedInput: true})

	groupOption := GroupCommonOption{
		Lazy:                   true,
		HealthCheckConcurrency: &defaultConcurrency,
	}
	if err := decoder.Decode(config, &groupOption); err != nil {
		return nil, errFormat
	}

	if groupOption.Type == "" || groupOption.Name == "" {
		return nil, errFormat
	}

	if _, ok := config["routing-mark"]; ok {
		log.Errorln("The group [%s] with routing-mark configuration was removed, please set it directly on the proxy instead", groupOption.Name)
	}
	if _, ok := config["interface-name"]; ok {
		log.Errorln("The group [%s] with interface-name configuration was removed, please set it directly on the proxy instead", groupOption.Name)
	}
	if _, ok := config["dialer-proxy"]; ok {
		log.Errorln("The group [%s] with dialer-proxy configuration is not allowed, please set it directly on the proxy instead", groupOption.Name)
	}

	groupName := groupOption.Name
	filters, err := compileGroupFilters(groupOption.Filter)
	if err != nil {
		return nil, fmt.Errorf("%s: filter: %w", groupName, err)
	}
	excludes, err := compileGroupFilters(groupOption.ExcludeFilter)
	if err != nil {
		return nil, fmt.Errorf("%s: exclude-filter: %w", groupName, err)
	}
	groupOption.Filter, groupOption.ExcludeFilter = filters, excludes

	concurrency := *groupOption.HealthCheckConcurrency
	if concurrency < 0 {
		return nil, fmt.Errorf("%s: health-check-concurrency must be non-negative", groupName)
	}

	if groupOption.EmptyFallback == "" {
		groupOption.EmptyFallback = "COMPATIBLE"
	}
	emptyFallback, ok := proxyMap[groupOption.EmptyFallback]
	if !ok {
		return nil, fmt.Errorf("%s: empty fallback proxy '%s' not found", groupName, groupOption.EmptyFallback)
	}
	if _, ok := emptyFallback.Adapter().(ProxyGroup); ok { // strictly forbidden to fill in a proxy group for empty-fallback
		return nil, fmt.Errorf("%s: empty fallback proxy '%s' not found", groupName, groupOption.EmptyFallback)
	}

	providers := []P.ProxyProvider{}

	if groupOption.IncludeAll {
		groupOption.IncludeAllProviders = true
		groupOption.IncludeAllProxies = true
	}

	if groupOption.IncludeAllProviders {
		groupOption.Use = AllProviders
	}
	if groupOption.IncludeAllProxies {
		if len(filters.regs) == 0 {
			groupOption.Proxies = append(groupOption.Proxies, AllProxies...)
		} else if filters.isList {
			for _, name := range AllProxies {
				if filters.matchAll(name) {
					groupOption.Proxies = append(groupOption.Proxies, name)
				}
			}
		} else {
			for _, name := range AllProxies {
				for _, filter := range filters.regs {
					if matched, _ := filter.MatchString(name); matched {
						groupOption.Proxies = append(groupOption.Proxies, name)
					}
				}
			}
		}
		if len(groupOption.Proxies) == 0 && len(groupOption.Use) == 0 {
			groupOption.Proxies = []string{groupOption.EmptyFallback}
		}
	}

	if len(groupOption.Proxies) == 0 && len(groupOption.Use) == 0 {
		return nil, fmt.Errorf("%s: %w", groupName, errMissProxy)
	}

	expectedStatus, err := utils.NewUnsignedRanges[uint16](groupOption.ExpectedStatus)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", groupName, err)
	}

	status := strings.TrimSpace(groupOption.ExpectedStatus)
	if status == "" {
		status = "*"
	}
	groupOption.ExpectedStatus = status

	if len(groupOption.Use) != 0 {
		PDs, err := getProviders(providersMap, groupOption.Use)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", groupName, err)
		}

		// if test URL is empty, use the first health check URL of providers
		if groupOption.URL == "" {
			for _, pd := range PDs {
				if pd.HealthCheckURL() != "" {
					groupOption.URL = pd.HealthCheckURL()
					break
				}
			}
			if groupOption.URL == "" {
				groupOption.URL = C.DefaultTestURL
			}
		}
		_, explicitStatus := config["expected-status"]
		expectedStatus = groupExpectedStatus(groupOption.URL, expectedStatus, explicitStatus, PDs)
		groupOption.ExpectedStatus = expectedStatus.String()
		providers = append(providers, PDs...)
	}

	if len(groupOption.Proxies) != 0 {
		ps, err := getProxies(proxyMap, groupOption.Proxies)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", groupName, err)
		}

		if _, ok := providersMap[groupName]; ok {
			return nil, fmt.Errorf("%s: %w", groupName, errDuplicateProvider)
		}

		if groupOption.URL == "" {
			groupOption.URL = C.DefaultTestURL
		}

		hc := provider.NewHealthCheck(ps, groupOption.URL, uint(groupOption.TestTimeout), 0, groupOption.Lazy, expectedStatus, concurrency)

		pd, err := provider.NewCompatibleProvider(groupName, ps, hc)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", groupName, err)
		}

		providers = append([]P.ProxyProvider{pd}, providers...)
		providersMap[groupName] = pd
	}

	if groupOption.Interval == 0 && groupOption.Type != "select" && groupOption.Type != "relay" {
		groupOption.Interval = 300
	}
	finish := func(group ProxyGroup, err error) (ProxyGroup, error) {
		if err == nil {
			group.(interface {
				configureHealthCheck(GroupCommonOption, utils.IntRanges[uint16])
			}).configureHealthCheck(groupOption, expectedStatus)
		}
		return group, err
	}

	switch groupOption.Type {
	case "url-test":
		opt := URLTestOption{}
		err = decoder.Decode(config, &opt)
		if err != nil {
			return nil, err
		}
		return finish(NewURLTest(groupOption, opt, emptyFallback, providers))
	case "select":
		opt := SelectorOption{}
		err = decoder.Decode(config, &opt)
		if err != nil {
			return nil, err
		}
		return finish(NewSelector(groupOption, opt, emptyFallback, providers))
	case "fallback":
		opt := FallbackOption{}
		err = decoder.Decode(config, &opt)
		if err != nil {
			return nil, err
		}
		return finish(NewFallback(groupOption, opt, emptyFallback, providers))
	case "load-balance":
		opt := LoadBalanceOption{}
		err = decoder.Decode(config, &opt)
		if err != nil {
			return nil, err
		}
		return finish(NewLoadBalance(groupOption, opt, emptyFallback, providers))
	case "relay":
		return nil, fmt.Errorf("%w: The group [%s] with relay type was removed, please using dialer-proxy instead", errType, groupName)
	default:
		return nil, fmt.Errorf("%w: %s", errType, groupOption.Type)
	}
}

func getProxies(mapping map[string]C.Proxy, list []string) ([]C.Proxy, error) {
	var ps []C.Proxy
	for _, name := range list {
		p, ok := mapping[name]
		if !ok {
			return nil, fmt.Errorf("'%s' not found", name)
		}
		ps = append(ps, p)
	}
	return ps, nil
}

func getProviders(mapping map[string]P.ProxyProvider, list []string) ([]P.ProxyProvider, error) {
	var ps []P.ProxyProvider
	for _, name := range list {
		p, ok := mapping[name]
		if !ok {
			return nil, fmt.Errorf("'%s' not found", name)
		}

		if p.VehicleType() == P.Compatible {
			return nil, fmt.Errorf("proxy group %s can't contains in `use`", name)
		}
		ps = append(ps, p)
	}
	return ps, nil
}

func groupExpectedStatus(url string, configured utils.IntRanges[uint16], explicit bool, providers []P.ProxyProvider) utils.IntRanges[uint16] {
	if !explicit {
		for _, pd := range providers {
			if pd.HealthCheckURL() != url {
				continue
			}
			if status, ok := pd.(interface {
				HealthCheckExpectedStatus() utils.IntRanges[uint16]
			}); ok {
				return status.HealthCheckExpectedStatus()
			}
		}
	}
	return configured
}
