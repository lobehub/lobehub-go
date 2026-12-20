package worker

import (
	"net"
	"net/http"
	"time"
)

// A blocked diagnostic sink or a group of streaming tools must not consume
// connections needed to renew a lease. Pools are owned by one Service and
// only open sockets on demand, even when all URLs share the same origin.
type rpcPools struct {
	control, stream, trace *http.Client
}

func newRPCPools(concurrency int) rpcPools {
	return rpcPools{
		control: rpcClient(2*concurrency + 2),
		stream:  rpcClient(4 * concurrency),
		trace:   rpcClient(4),
	}
}

func rpcClient(limit int) *http.Client {
	// Use a private transport so Shutdown never closes unrelated idle sockets
	// in the process. Per-operation contexts govern long-lived streaming calls.
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxConnsPerHost:       limit,
		MaxIdleConns:          min(4, limit),
		MaxIdleConnsPerHost:   min(2, limit),
		IdleConnTimeout:       15 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func (p rpcPools) closeIdle() {
	for _, c := range []*http.Client{p.control, p.stream, p.trace} {
		if c != nil {
			c.CloseIdleConnections()
		}
	}
}
