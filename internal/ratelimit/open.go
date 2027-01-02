package ratelimit

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"

	"github.com/fiatjaf/khatru"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/clientip"
)

// OpenLimit limits how many connections one address keeps open on this pod. An
// IPv6 client has a whole /64 to itself, so that counts as one address.
type OpenLimit struct {
	most   int
	exempt []netip.Prefix

	mu     sync.Mutex
	open   map[netip.Prefix]int
	counts map[*khatru.WebSocket]netip.Prefix // the connections counted in open
}

// NewOpenLimit returns a limit of most connections per address. exempt lists
// addresses and ranges without one: those that stand for many clients.
func NewOpenLimit(most int, exempt []string) (*OpenLimit, error) {
	l := &OpenLimit{most: most, open: map[netip.Prefix]int{}, counts: map[*khatru.WebSocket]netip.Prefix{}}
	for _, s := range exempt {
		if !strings.Contains(s, "/") {
			ip, err := netip.ParseAddr(s)
			if err != nil {
				return nil, fmt.Errorf("exempt address %q: %w", s, err)
			}
			l.exempt = append(l.exempt, netip.PrefixFrom(ip, ip.BitLen()))
			continue
		}
		prefix, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, fmt.Errorf("exempt range %q: %w", s, err)
		}
		l.exempt = append(l.exempt, prefix)
	}
	return l, nil
}

// Address names the client of the connection in ctx, or "" if it is exempt or
// there is none.
func (l *OpenLimit) Address(ctx context.Context) string {
	ws := khatru.GetConnection(ctx)
	if ws == nil {
		return ""
	}
	if client, limited := l.client(ws.Request); limited {
		return client.String()
	}
	return ""
}

// Ours says whether the connection in ctx comes from an exempt address. One that cannot
// be read does not.
func (l *OpenLimit) Ours(ctx context.Context) bool {
	ws := khatru.GetConnection(ctx)
	return ws != nil && l.ours(ws.Request)
}

func (l *OpenLimit) ours(r *http.Request) bool {
	ip, err := netip.ParseAddr(clientip.FromRequest(r))
	return err == nil && l.exempts(ip.Unmap())
}

func (l *OpenLimit) exempts(ip netip.Addr) bool {
	return slices.ContainsFunc(l.exempt, func(prefix netip.Prefix) bool { return prefix.Contains(ip) })
}

// Register adds the limit to the relay.
func (l *OpenLimit) Register(relay *khatru.Relay) {
	relay.RejectConnection = append(relay.RejectConnection, func(r *http.Request) bool {
		client, limited := l.client(r)
		if !limited {
			return false
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.open[client] >= l.most
	})
	relay.OnConnect = append(relay.OnConnect, func(ctx context.Context) {
		ws := khatru.GetConnection(ctx)
		client, limited := l.client(ws.Request)
		if !limited {
			return
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		l.open[client]++
		l.counts[ws] = client
	})
	// khatru calls this twice for a connection.
	relay.OnDisconnect = append(relay.OnDisconnect, func(ctx context.Context) {
		ws := khatru.GetConnection(ctx)
		l.mu.Lock()
		defer l.mu.Unlock()
		client, counted := l.counts[ws]
		if !counted {
			return
		}
		delete(l.counts, ws)
		if l.open[client]--; l.open[client] == 0 {
			delete(l.open, client)
		}
	})
}

// client returns whom r counts for. False: nobody, there is no limit for it.
func (l *OpenLimit) client(r *http.Request) (netip.Prefix, bool) {
	ip, err := netip.ParseAddr(clientip.FromRequest(r))
	if err != nil {
		return netip.Prefix{}, false
	}
	ip = ip.Unmap()
	if l.exempts(ip) {
		return netip.Prefix{}, false
	}
	bits := 32
	if ip.Is6() {
		bits = 64
	}
	client, err := ip.Prefix(bits)
	return client, err == nil
}
