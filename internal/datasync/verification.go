package datasync

import (
	"context"
	"maps"
	"strings"
	"time"

	"github.com/zoctl/cli/internal/transfer/dns"
)

// dnsView captures all address and alias sets on the names in the move.
// Missing types matter too (for example an AAAA added during approval).
type dnsView map[string]dns.RecordSet

func dnsKey(r dns.RecordSet) string { return strings.ToLower(r.Name) + " " + r.Type }

func (c *Cut) snapshot(ctx context.Context) (dnsView, error) {
	view := dnsView{}
	seen := map[string]bool{}
	for _, r := range c.Sync.move.Cutover.Records {
		if seen[r.Name] {
			continue
		}
		seen[r.Name] = true
		for _, typ := range []string{"CNAME", "A", "AAAA"} {
			set, ok, err := c.Zone.Get(ctx, r.Name, typ)
			if err != nil {
				return nil, err
			}
			if ok {
				view[dnsKey(set)] = set
			}
		}
	}
	return view, nil
}

// Planning reads its snapshot only, so observed and approved sets agree.
func (v dnsView) Get(_ context.Context, name, typ string) (dns.RecordSet, bool, error) {
	set, ok := v[strings.ToLower(name)+" "+typ]
	return set, ok, nil
}
func (v dnsView) Replace(context.Context, *dns.RecordSet, *dns.RecordSet) error {
	return dns.ErrChanged
}

func (v dnsView) after(changes []cutPair) dnsView {
	out := maps.Clone(v)
	for _, ch := range changes {
		if ch.Old != nil {
			delete(out, dnsKey(*ch.Old))
		}
		if ch.New != nil {
			out[dnsKey(*ch.New)] = *ch.New
		}
	}
	return out
}

func (v dnsView) equal(w dnsView) bool { return maps.EqualFunc(v, w, dns.RecordSet.Equal) }

// During recovery, only the recorded changes may be in either state.
func (s cutState) unchanged(v dnsView) bool {
	original, now := maps.Clone(s.Original), maps.Clone(v)
	for _, change := range s.Changes {
		for _, r := range []*dns.RecordSet{change.Old, change.New} {
			if r != nil {
				delete(original, dnsKey(*r))
				delete(now, dnsKey(*r))
			}
		}
	}
	return original.equal(now)
}

func (c *Cut) recheck(ctx context.Context, p *CutPlan) error {
	now, err := c.snapshot(ctx)
	if err != nil {
		return err
	}
	if !p.before.equal(now) {
		addFinding(p, findingDNSChanged, true)
		return dns.ErrChanged
	}
	if !p.Back && !c.healthy(ctx, c.Sync.move.Cutover.Health) {
		addFinding(p, findingUnhealthy, true)
		return ErrBlocked
	}
	return nil
}

// Read back every set, with bounded retries for eventual consistency. Never
// retry a write based on a stale read. Leave the saved recovery state intact.
func (c *Cut) verifiedDNS(ctx context.Context, want dnsView) bool {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for i := 0; i < 4; i++ {
		if i > 0 && c.wait(ctx, time.Second<<(i-1)) != nil {
			return false
		}
		if got, err := c.snapshot(ctx); err == nil && want.equal(got) {
			return true
		}
	}
	return false
}
