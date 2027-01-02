package management

import (
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"

	"github.com/fiatjaf/khatru"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/clientip"
)

// inHouse can never be blocked: behind a proxy or in a cluster such an address stands
// for the proxy, or for many people.
var inHouse = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("172.16.0.0/12"), netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("::1/128"), netip.MustParsePrefix("fc00::/7"), netip.MustParsePrefix("fe80::/10"),
}

// SetNeverBlocked adds addresses and ranges that can never be blocked to the private
// ones. Call it before the relay serves.
func (s *Store) SetNeverBlocked(exempt []string) error {
	for _, text := range exempt {
		prefix, err := parsePrefix(text)
		if err != nil {
			return err
		}
		s.neverBlocked = append(s.neverBlocked, prefix)
	}
	return nil
}

func parsePrefix(text string) (netip.Prefix, error) {
	text = strings.TrimSpace(text)
	if strings.Contains(text, "/") {
		prefix, err := netip.ParsePrefix(text)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("%q is not an address range", text)
		}
		return prefix.Masked(), nil
	}
	ip, err := netip.ParseAddr(text)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("%q is not an address", text)
	}
	ip = ip.Unmap()
	return netip.PrefixFrom(ip, ip.BitLen()), nil
}

// blockable reads what an admin wants to block. An IPv6 address stands for its /64,
// which is what one customer has: they could take another one of it at once.
func (s *Store) blockable(text string) (netip.Prefix, error) {
	prefix, err := parsePrefix(text)
	if err != nil {
		return prefix, err
	}
	widest := 16
	if prefix.Addr().Is6() {
		widest = 32
		if prefix.Bits() > 64 {
			prefix = netip.PrefixFrom(prefix.Addr(), 64).Masked()
		}
	}
	if prefix.Bits() < widest {
		return prefix, fmt.Errorf("%s is too wide: at most a /%d can be blocked", prefix, widest)
	}
	for _, never := range slices.Concat(inHouse, s.neverBlocked) {
		if prefix.Overlaps(never) {
			return prefix, fmt.Errorf("%s belongs to %s, which cannot be blocked: it stands for a proxy or for many people", prefix, never)
		}
	}
	return prefix, nil
}

// blockedName is how a blocked address or range is kept: one address without its /32.
func blockedName(prefix netip.Prefix) string {
	if prefix.IsSingleIP() {
		return prefix.Addr().String()
	}
	return prefix.String()
}

// IsIPBlocked checks if an address is blocked. One that cannot be read is not.
func (s *Store) IsIPBlocked(address string) bool {
	blocked := s.access().blockedIPs
	if len(blocked) == 0 {
		return false
	}
	ip, err := netip.ParseAddr(address)
	return err == nil && slices.ContainsFunc(blocked, func(prefix netip.Prefix) bool { return prefix.Contains(ip.Unmap()) })
}

// RegisterIPBlocks makes relay refuse connections from blocked addresses, and end the
// open ones when an address is blocked. It goes by clientip, never by a header that a
// client can set behind a proxy.
func RegisterIPBlocks(relay *khatru.Relay, store *Store) {
	blocked := func(r *http.Request) bool { return store.IsIPBlocked(clientip.FromRequest(r)) }
	relay.RejectConnection = append(relay.RejectConnection, blocked)
	store.onRefresh(func() {
		if len(store.access().blockedIPs) > 0 {
			relay.CloseConnections(blocked)
		}
	})
}
