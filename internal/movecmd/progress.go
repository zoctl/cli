package movecmd

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/zoctl/cli/internal/datasync"
	"github.com/zoctl/cli/internal/recovery"
	"github.com/zoctl/cli/internal/runner"
	"github.com/zoctl/cli/internal/transfer"
)

func dataSnapshot(m datasync.Move, kind, state string, rows []datasync.DatasetStatus) recovery.Snapshot {
	s := recovery.Snapshot{Kind: kind, State: state, Observed: time.Now().UTC()}
	for i, d := range m.Datasets {
		row := recovery.Dataset{Kind: d.Kind, State: "unknown", Reverse: d.Kind == "objects" || d.Kind == "postgres" && d.BackEnv != ""}
		if i < len(rows) {
			v := rows[i]
			row.Pending, row.Extra, row.LagBytes, row.LagSeconds = v.Pending, v.Extra, v.LagBytes, v.LagSeconds
			row.RetainedBytes = v.RetainedBytes
			switch {
			case state == "running":
				row.State = "running"
			case v.Verified:
				row.State = "verified"
			case slices.Contains(v.Findings, "source_failback_unqualified"):
				row.State = "unsupported"
			case v.Kind != "":
				row.State = "behind"
			}
		}
		if row.State != "verified" && s.State == "verified" {
			s.State = "blocked"
		}
		s.Datasets = append(s.Datasets, row)
	}
	return s
}

// Keep the last immutable report for liveness. The ticker never touches
// the datasets or rereads credentials, and stops before a final report.
type pulse struct {
	mu     sync.Mutex
	last   runner.Report
	send   func(runner.Report) error
	failed bool
	stop   chan struct{}
	done   chan struct{}
}

func newPulse(every time.Duration, send func(runner.Report) error) *pulse {
	p := &pulse{send: send, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-p.stop:
				return
			case <-tick.C:
				p.mu.Lock()
				r := p.last
				if r.Stage == "running" || r.Stage == "approved" {
					r.Observed = time.Now().UTC()
					if r.Recovery != nil {
						copy := *r.Recovery
						copy.Observed = r.Observed
						r.Recovery = &copy
					}
					if p.send(r) != nil {
						p.failed = true
					}
				}
				p.mu.Unlock()
			}
		}
	}()
	return p
}
func (p *pulse) push(r runner.Report) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.last = r
	if p.send(r) != nil {
		p.failed = true
	}
}

// A scheduled sample is a point-in-time result. Keep heartbeats going
// between rounds without giving that result a new verification time.
func (p *pulse) resume(r runner.Report) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.last = r
}

func (p *pulse) close(out io.Writer) {
	if p == nil {
		return
	}
	close(p.stop)
	<-p.done
	if p.failed {
		fmt.Fprintln(out, "At least one status not sent to the console. Check the last report before relying on it.")
	}
}

func syncReports(ctx context.Context, w *transfer.Workspace, report bool) (*pulse, error) {
	if !report {
		return nil, nil
	}
	paired, err := runner.Load(w)
	if err != nil {
		return nil, err
	}
	client := syncClient()
	return newPulse(time.Minute, func(r runner.Report) error {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lastSend)
		defer cancel()
		return paired.Send(sctx, client, r)
	}), nil
}

// Run this check under the workspace lock. The plan reads both sides and
// DNS. No approval is spent and no writes to either provider are possible.
func checkReturn(ctx context.Context, w *transfer.Workspace, m datasync.Move, c *datasync.Cut, report bool, out io.Writer) error {
	var paired runner.Paired
	var err error
	if report {
		paired, err = runner.Load(w)
		if err != nil {
			return err
		}
	}
	unlock, err := w.Lock()
	if err != nil {
		return err
	}
	defer unlock()
	if ok, err := datasync.StandingFor(w, m); err != nil {
		return err
	} else if !ok {
		return datasync.ErrNotCutOver
	}
	p, err := c.Plan(ctx, w, true)
	state := "verified"
	if p.Blocked {
		state = "blocked"
	}
	if err != nil {
		state = "failed"
	}
	s := dataSnapshot(m, "return", state, p.Data)
	s.DNS = "checked"
	if err != nil {
		s.DNS = "unknown"
	} else if slices.Contains(p.Findings, "dns_changed") {
		s.DNS = "changed"
	}
	printSnapshot(out, s)
	for _, f := range p.Findings {
		fmt.Fprintln(out, "  finding", f)
	}
	if saveErr := recordSnapshot(w, m, s); saveErr != nil {
		return saveErr
	}
	if report {
		shareSnapshot(ctx, paired, m, s, out)
	}
	if err != nil {
		return err
	}
	if s.State != "verified" {
		return datasync.ErrBlocked
	}
	fmt.Fprintln(out, "Return checks passed at this time. Stop writers and review a fresh plan before switching.")
	return nil
}
