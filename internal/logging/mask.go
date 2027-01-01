package logging

import (
	"io"
	"regexp"
	"strings"

	"git.aegis-hq.xyz/coldforge/cloistr-common/logsafe"
)

// longestEntry is where one is cut; a stack trace fits.
const longestEntry = 8000

// Errors of net/url quote what they could not parse, which may be an address with
// a password, and in a second place a part of it. logsafe does not know that part.
var urlErrors = regexp.MustCompile(`((?:parse|invalid port|invalid URL escape|invalid character) \\?")[^"]*"`)

// Mask returns what was to be logged without what a log must not hold, by the
// rules all our services share (logsafe). Each line for itself, or a stack trace
// would be cut short.
//
// It is the safety net. What is private in words, such as what somebody searched
// for or who a message is to, it cannot know: that must not be logged at all.
func Mask(entry string) string {
	if len(entry) > longestEntry {
		entry = strings.ToValidUTF8(entry[:longestEntry], "") + "...\n"
	}
	entry = urlErrors.ReplaceAllStringFunc(entry, func(s string) string {
		quote := `"`
		if strings.HasSuffix(s, `\"`) {
			quote = `\"`
		}
		return s[:strings.Index(s, `"`)+1] + "***" + quote
	})
	lines := strings.Split(entry, "\n")
	for i, line := range lines {
		lines[i] = logsafe.Text(line)
	}
	return strings.Join(lines, "\n")
}

// ShortAddress returns an internet address without its last part: its /24, or /48
// for IPv6. That shows where a flood comes from and not who somebody is.
func ShortAddress(ip string) string {
	if network := logsafe.Network(ip); network != "" {
		return network
	}
	return "unknown"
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
