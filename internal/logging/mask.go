package logging

import (
	"io"
	"net/netip"
	"regexp"
	"strings"
)

// longestLine is where a line is cut; a stack trace fits.
const longestLine = 8000

var (
	// Errors of net/url quote what they could not parse, which may be an address
	// with a password, and in a second place a part of it.
	urlErrors = regexp.MustCompile(`((?:parse|invalid port|invalid URL escape|invalid character) \\?")[^"]*"`)
	userinfo  = regexp.MustCompile(`://[^\s"'<>]*@`)
	signIn    = regexp.MustCompile(`(?i)\b(bearer|basic|nostr) +[a-z0-9+/_=.-]{12,}`)
	secretKey = regexp.MustCompile(`\bnsec1[a-z0-9]+`)
	mail      = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+\.[A-Za-z0-9.-]+`)
	// Keys, ids, hashes and signatures, in hex or as npub1, note1 and the like.
	longHex = regexp.MustCompile(`\b([0-9a-fA-F]{8})[0-9a-fA-F]{8,}\b`)
	bech    = regexp.MustCompile(`\b((?:npub|note|nprofile|nevent|naddr)1[a-z0-9]{4})[a-z0-9]+`)
	address = regexp.MustCompile(`(?:\d{1,3}\.){3}\d{1,3}|(?:[0-9a-fA-F]{0,4}:){2,7}(?:[0-9a-fA-F]{1,4}|(?:\d{1,3}\.){3}\d{1,3})?`)
)

// Mask returns line without what a log must not hold, wherever it came from, a
// library's error included: no password or token, no mail address, at most 8
// characters of a key or id, and internet addresses shortened to /24 or /48.
//
// It is the safety net. What is private in words, such as what somebody searched
// for or who a message is to, it cannot know: that must not be logged at all.
func Mask(line string) string {
	if len(line) > longestLine {
		line = strings.ToValidUTF8(line[:longestLine], "") + "...\n"
	}
	line = urlErrors.ReplaceAllStringFunc(line, func(s string) string {
		quote := `"`
		if strings.HasSuffix(s, `\"`) {
			quote = `\"`
		}
		return s[:strings.Index(s, `"`)+1] + "***" + quote
	})
	line = userinfo.ReplaceAllString(line, "://***@")
	line = signIn.ReplaceAllString(line, "$1 ***")
	line = secretKey.ReplaceAllString(line, "***")
	line = mail.ReplaceAllString(line, "***")
	line = longHex.ReplaceAllString(line, "$1")
	line = bech.ReplaceAllString(line, "$1")
	return shortenAddresses(line)
}

func shortenAddresses(line string) string {
	var out strings.Builder
	rest := 0
	for _, at := range address.FindAllStringIndex(line, -1) {
		ip, err := netip.ParseAddr(line[at[0]:at[1]])
		if err != nil || ip.IsLoopback() || ip.IsUnspecified() || strings.HasPrefix(line[at[1]:], "/") {
			continue // a time of day, this machine, or short already
		}
		out.WriteString(line[rest:at[0]])
		out.WriteString(ShortAddress(ip.String()))
		rest = at[1]
	}
	if rest == 0 {
		return line
	}
	out.WriteString(line[rest:])
	return out.String()
}

// ShortAddress returns an internet address without its last part: its /24, or /48
// for IPv6. That shows where a flood comes from and not who somebody is.
func ShortAddress(ip string) string {
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return "unknown"
	}
	addr = addr.Unmap().WithZone("")
	bits := 48
	if addr.Is4() {
		bits = 24
	}
	prefix, err := addr.Prefix(bits)
	if err != nil {
		return "unknown"
	}
	return prefix.String()
}

// Masked returns a writer that passes each line on to w through Mask. Every log
// of the relay is written through it.
func Masked(w io.Writer) io.Writer { return masked{w} }

type masked struct{ w io.Writer }

func (m masked) Write(p []byte) (int, error) {
	if _, err := io.WriteString(m.w, Mask(string(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}
