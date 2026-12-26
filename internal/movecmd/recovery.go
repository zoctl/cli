package movecmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"github.com/zoctl/cli/internal/datasync"
	"github.com/zoctl/cli/internal/recovery"
	"github.com/zoctl/cli/internal/runner"
	"github.com/zoctl/cli/internal/transfer"
)

// Keep three bounded summaries per UTC month in the customer's workspace.
// A deployment or a missed report cannot change evidence on the runner.
type monthlyChecks struct {
	Checks       int64              `json:"checks"`
	Verified     int64              `json:"verified"`
	LastVerified time.Time          `json:"last_verified,omitzero"`
	Last         *recovery.Snapshot `json:"last,omitempty"`
}
type recoveryMonth struct {
	Month   string        `json:"month"`
	Drill   monthlyChecks `json:"drill"`
	Standby monthlyChecks `json:"standby"`
	Return  monthlyChecks `json:"return"`
}

func history(w *transfer.Workspace, m datasync.Move, month string) (recoveryMonth, string, error) {
	key := "recovery-" + month + "-" + m.RecoveryKey()[:32]
	h := recoveryMonth{Month: month}
	if err := w.Load(key, &h); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return h, key, err
	}
	if h.Month != month {
		return h, key, transfer.ErrWorkspace
	}
	for _, v := range []monthlyChecks{h.Drill, h.Standby, h.Return} {
		if v.Last != nil && !v.Last.Valid() {
			return h, key, transfer.ErrWorkspace
		}
	}
	return h, key, nil
}

// The short history lock is independent of the sync and cutover lock.
func recordSnapshot(w *transfer.Workspace, m datasync.Move, s recovery.Snapshot) error {
	if !s.Valid() {
		return errConfig
	}
	unlock, err := w.LockHistory()
	if err != nil {
		return err
	}
	defer unlock()
	h, key, err := history(w, m, s.Observed.UTC().Format("2006-01"))
	if err != nil {
		return err
	}
	c := &h.Standby
	switch s.Kind {
	case "drill":
		c = &h.Drill
	case "return":
		c = &h.Return
	}
	c.Checks++
	if s.State == "verified" {
		c.Verified++
		if s.Observed.After(c.LastVerified) {
			c.LastVerified = s.Observed
		}
	}
	if c.Last == nil || !s.Observed.Before(c.Last.Observed) {
		v := s.WithHistory(c.Last)
		c.Last = &v
	}
	return w.Save(key, h)
}

func printSnapshot(out io.Writer, s recovery.Snapshot) {
	fmt.Fprintf(out, "%s  %s  %s\n", s.Kind, s.State, s.Observed.Format(time.RFC3339))
	if s.Kind == "drill" {
		unit := "files"
		if s.Files == 1 {
			unit = "file"
		}
		fmt.Fprintf(out, "  %d %s, %d bytes compared in %d ms\n", s.Files, unit, s.Bytes, s.DurationMS)
	}
	if s.DNS != "" {
		fmt.Fprintf(out, "  DNS %s\n", s.DNS)
	}
	for i, d := range s.Datasets {
		fmt.Fprintf(out, "  Dataset %d  %s  %s  pending %d  extra or different %d  lag %d bytes (%ds)\n", i+1, d.Kind, d.State, d.Pending, d.Extra, d.LagBytes, d.LagSeconds)
		fmt.Fprintf(out, "    Reverse sync configured %t", d.Reverse)
		if d.RetainedBytes != nil {
			fmt.Fprintf(out, ", retained WAL %d bytes", *d.RetainedBytes)
		} else if d.Kind == "postgres" {
			fmt.Fprint(out, ", retained WAL unknown")
		}
		if !d.VerifiedAt.IsZero() {
			fmt.Fprint(out, ", last verified ", d.VerifiedAt.Format(time.RFC3339))
		}
		fmt.Fprintln(out)
	}
}

func RecoveryReport(args []string, out io.Writer) error {
	f := flag.NewFlagSet("recovery", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	file := f.String("move", "", "move file")
	dir := f.String("workspace", "", "workspace")
	month := f.String("month", time.Now().UTC().Format("2006-01"), "UTC month")
	asJSON := f.Bool("json", false, "print JSON")
	if f.Parse(args) != nil || f.NArg() != 0 || *dir == "" || *file == "" {
		return errConfig
	}
	if _, err := time.Parse("2006-01", *month); err != nil {
		return errConfig
	}
	if _, err := os.Stat(*dir); err != nil {
		return transfer.ErrWorkspace
	}
	m, err := loadMove(out, *file)
	if err != nil {
		return err
	}
	w, err := transfer.OpenWorkspace(*dir)
	if err != nil {
		return err
	}
	defer w.Close()
	h, _, err := history(w, m, *month)
	if err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(h)
	}
	fmt.Fprintf(out, "%s UTC recovery history. Past checks do not establish current readiness.\n", *month)
	for _, v := range []monthlyChecks{h.Drill, h.Standby, h.Return} {
		if v.Last == nil {
			continue
		}
		printSnapshot(out, *v.Last)
		fmt.Fprintf(out, "  %d of %d checks verified\n", v.Verified, v.Checks)
		if !v.LastVerified.IsZero() {
			fmt.Fprintln(out, "  Last verified", v.LastVerified.Format(time.RFC3339))
		}
	}
	if h.Drill.Last == nil && h.Standby.Last == nil && h.Return.Last == nil {
		fmt.Fprintln(out, "No checks recorded.")
	}
	return nil
}

func snapshotReport(m datasync.Move, s recovery.Snapshot) runner.Report {
	return runner.Report{Move: m.ID, Source: m.Source, Target: m.Target, Observed: s.Observed, Stage: s.State, Recovery: &s}
}

func shareSnapshot(ctx context.Context, p runner.Paired, m datasync.Move, s recovery.Snapshot, out io.Writer) {
	send, cancel := context.WithTimeout(context.WithoutCancel(ctx), lastSend)
	defer cancel()
	if p.Send(send, syncClient(), snapshotReport(m, s)) != nil {
		fmt.Fprintln(out, "Recovery status not sent to the console.")
	}
}

// Drill compares a customer-supplied backup tree with its isolated restore.
// It never starts a restore or contacts a provider.
func Drill(args []string, out io.Writer) error {
	f := flag.NewFlagSet("drill", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	file := f.String("move", "", "move file")
	dir := f.String("workspace", "", "existing private workspace")
	backup := f.String("backup", "", "backup directory")
	restore := f.String("restore", "", "isolated restore")
	report := f.Bool("report", false, "share counts")
	every := f.Duration("every", 24*time.Hour, "interval")
	rounds := f.Int("rounds", 1, "checks")
	if f.Parse(args) != nil || f.NArg() != 0 || *file == "" || *rounds < 1 || *rounds > 744 || *every < time.Second || !recovery.Separate(*backup, *restore, *dir) {
		return errConfig
	}
	m, err := loadMove(out, *file)
	if err != nil {
		return err
	}
	w, err := transfer.OpenWorkspace(*dir)
	if err != nil {
		return err
	}
	defer w.Close()
	var paired runner.Paired
	if *report {
		if m.ID == "" {
			return errConfig
		}
		paired, err = runner.Load(w)
		if err != nil {
			return err
		}
	}
	ctx, cancel := interruptContext()
	defer cancel()
	for i := 0; i < *rounds; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(*every):
			}
		}
		if err := datasync.CheckWorkspace(w, m); err != nil {
			return err
		}
		if !recovery.Separate(*backup, *restore, *dir) {
			return errConfig
		}
		s, checkErr := recovery.Drill(ctx, *backup, *restore)
		printSnapshot(out, s)
		err = datasync.CheckWorkspace(w, m)
		if err == nil {
			err = recordSnapshot(w, m, s)
		}
		if err != nil {
			return err
		}
		if *report {
			shareSnapshot(ctx, paired, m, s, out)
		}
		if checkErr != nil {
			return checkErr
		}
	}
	return nil
}
