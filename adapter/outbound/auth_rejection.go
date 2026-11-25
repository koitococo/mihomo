package outbound

import (
	"errors"

	C "github.com/metacubex/mihomo/constant"
)

type proxyAuthRejection struct {
	source *Base
	err    error
}

func (e *proxyAuthRejection) Error() string { return e.err.Error() }
func (e *proxyAuthRejection) Unwrap() error { return e.err }

// IsProxyAuthRejected reports a protocol auth rejection from the identified
// adapter, not from an earlier adapter in its dialer-proxy chain.
func IsProxyAuthRejected(err error, adapter C.ProxyAdapter) bool {
	var rejection *proxyAuthRejection
	if !errors.As(err, &rejection) {
		return false
	}
	for {
		switch a := adapter.(type) {
		case *autoCloseProxyAdapter:
			adapter = a.ProxyAdapter
		case *SingMux:
			adapter = a.ProxyAdapter
		case *Http:
			return rejection.source == a.Base
		case *Socks5:
			return rejection.source == a.Base
		default:
			return false
		}
	}
}
