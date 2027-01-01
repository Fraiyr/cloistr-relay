// Package logging is where the relay's log lines go through.
package logging

import (
	"io"
	"log/slog"
	"os"
	"sync/atomic"

	"git.aegis-hq.xyz/coldforge/cloistr-common/logsafe"
)

var logger atomic.Pointer[slog.Logger]

func init() { logger.Store(to(os.Stdout, slog.LevelInfo)) }

func to(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(logsafe.New(w, level)).With("component", "relay")
}

// Init sets the level: debug, info, warn or error. Anything else is info.
//
// It does not become slog's default: that would take over the standard log
// package as well, which cmd/relay writes through Masked, stack traces whole.
func Init(level string) {
	l, err := logsafe.Level(level)
	logger.Store(to(os.Stdout, l))
	if err != nil {
		Default().Warn("log level not understood", "error", err)
	}
}

// Default returns the logger for lines with fields.
func Default() *slog.Logger { return logger.Load() }
