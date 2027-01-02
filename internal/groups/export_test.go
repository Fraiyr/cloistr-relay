package groups

import (
	"context"
	"time"
)

// RefreshMuchLater is the work of Run once a minute, as if all that was noted had
// been noted long ago.
func (p *Private) RefreshMuchLater(ctx context.Context) error {
	p.mu.Lock()
	for id := range p.noted {
		p.noted[id] = time.Now().Add(-time.Hour)
	}
	p.mu.Unlock()
	return p.refresh(ctx)
}

// Collect is the other half of it.
func (p *Private) Collect(ctx context.Context) { p.collect(ctx) }

// Load reads all lists anew, as Run does once a minute.
func (p *Private) Load(ctx context.Context) error { return p.load(ctx) }
