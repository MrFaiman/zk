package zk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"
)

const _defaultLookupTimeout = 3 * time.Second

type lookupHostFn func(context.Context, string) ([]string, error)

// DNSHostProviderOption is an option for the DNSHostProvider.
type DNSHostProviderOption interface {
	apply(*DNSHostProvider)
}

type lookupTimeoutOption struct {
	timeout time.Duration
}

// WithLookupTimeout returns a DNSHostProviderOption that sets the lookup timeout.
func WithLookupTimeout(timeout time.Duration) DNSHostProviderOption {
	return lookupTimeoutOption{
		timeout: timeout,
	}
}

func (o lookupTimeoutOption) apply(provider *DNSHostProvider) {
	provider.lookupTimeout = o.timeout
}

// DNSHostProvider is the default HostProvider. It currently matches
// the Java StaticHostProvider, resolving hosts from DNS during the call
// to Init. Hosts are resolved again whenever all known servers have been
// tried without success, in case their addresses have changed.
//
// It keeps track of a single connection, so don't use one for several.
type DNSHostProvider struct {
	mu            sync.Mutex // Protects everything below.
	configured    []hostAddrs
	servers       []string // The addresses of all configured hosts, shuffled.
	curr          int
	last          int
	lookupTimeout time.Duration
	lookupHost    lookupHostFn // Override of net.LookupHost, for testing.
}

// hostAddrs is a server from the connection string.
type hostAddrs struct {
	host, port string
	addrs      []string // host:port for each address, as of the last successful lookup
}

// NewDNSHostProvider creates a new DNSHostProvider with the given options.
func NewDNSHostProvider(options ...DNSHostProviderOption) *DNSHostProvider {
	var provider DNSHostProvider
	for _, option := range options {
		option.apply(&provider)
	}
	return &provider
}

// Init is called first, with the servers specified in the connection
// string. It uses DNS to look up addresses for each server, then
// shuffles them all together. Hosts that can't be resolved are left out
// for now; it's an error if that goes for all of them.
func (hp *DNSHostProvider) Init(servers []string) error {
	return hp.initContext(context.Background(), servers)
}

func (hp *DNSHostProvider) initContext(ctx context.Context, servers []string) error {
	configured := make([]hostAddrs, len(servers))
	for i, server := range servers {
		host, port, err := net.SplitHostPort(server)
		if err != nil {
			return err
		}
		// Otherwise every attempt to connect would fail.
		if n, err := net.LookupPort("tcp", port); err != nil || n == 0 {
			return fmt.Errorf("zk: invalid port in server address %q", server)
		}
		configured[i] = hostAddrs{host: host, port: port}
	}

	configured, err := hp.resolve(ctx, configured)
	found := allAddrs(configured)
	if len(found) == 0 {
		if err != nil {
			return fmt.Errorf("zk: no hosts found for addresses %q: %w", servers, err)
		}
		return fmt.Errorf("zk: no hosts found for addresses %q", servers)
	}

	// Randomize the order of the servers to avoid creating hotspots
	stringShuffle(found)

	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.configured = configured
	hp.servers = found
	hp.curr = -1
	hp.last = -1

	return nil
}

// resolve looks up all hosts at the same time, so that a slow one doesn't use up
// the time of the others. Hosts that can't be resolved keep the addresses they
// have; the error tells about those.
func (hp *DNSHostProvider) resolve(ctx context.Context, hosts []hostAddrs) ([]hostAddrs, error) {
	lookupHost := hp.lookupHost
	if lookupHost == nil {
		var resolver net.Resolver
		lookupHost = resolver.LookupHost
	}

	timeout := hp.lookupTimeout
	if timeout == 0 {
		timeout = _defaultLookupTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resolved := slices.Clone(hosts)
	errs := make([]error, len(hosts))
	var wg sync.WaitGroup
	for i := range resolved {
		wg.Go(func() {
			h := &resolved[i]
			addrs, err := lookupHost(ctx, h.host)
			if err != nil {
				errs[i] = err
				return
			}
			if len(addrs) == 0 {
				return
			}
			h.addrs = make([]string, len(addrs))
			for j, addr := range addrs {
				h.addrs[j] = net.JoinHostPort(addr, h.port)
			}
		})
	}
	wg.Wait()
	return resolved, errors.Join(errs...)
}

// allAddrs returns the addresses of all hosts.
func allAddrs(hosts []hostAddrs) []string {
	var addrs []string
	for _, h := range hosts {
		addrs = append(addrs, h.addrs...)
	}
	return addrs
}

// refresh resolves all hosts again and starts over with the new addresses, if
// there are any.
func (hp *DNSHostProvider) refresh() {
	hp.mu.Lock()
	configured := hp.configured
	hp.mu.Unlock()

	// Don't hold the lock while waiting for DNS. There is nobody to report
	// errors to; hosts that fail keep their addresses.
	configured, _ = hp.resolve(context.Background(), configured)
	found := allAddrs(configured)

	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.configured = configured
	if slices.Equal(slices.Sorted(slices.Values(found)), slices.Sorted(slices.Values(hp.servers))) {
		return // only the order differs, if anything
	}
	stringShuffle(found)
	hp.servers = found
	hp.curr = 0
	hp.last = 0
}

// Len returns the number of servers available
func (hp *DNSHostProvider) Len() int {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	return len(hp.servers)
}

// Next returns the next server to connect to. retryStart will be true
// if we've looped through all known servers without Connected() being
// called. In that case the hosts are resolved again first, which takes no
// longer than the lookup timeout.
func (hp *DNSHostProvider) Next() (server string, retryStart bool) {
	hp.mu.Lock()
	hp.curr = (hp.curr + 1) % len(hp.servers)
	retryStart = hp.curr == hp.last
	if hp.last == -1 {
		hp.last = 0
	}
	hp.mu.Unlock()

	if retryStart {
		hp.refresh()
	}

	hp.mu.Lock()
	defer hp.mu.Unlock()
	return hp.servers[hp.curr], retryStart
}

// Connected notifies the HostProvider of a successful connection.
func (hp *DNSHostProvider) Connected() {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	hp.last = hp.curr
}
