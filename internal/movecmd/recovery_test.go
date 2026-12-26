package movecmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/cli/internal/recovery"
	"github.com/zoctl/cli/internal/runner"
	"github.com/zoctl/cli/internal/transfer"
)

func TestOfflineMoveAndRecoveryHistory(t *testing.T) {
	root := t.TempDir()
	move := filepath.Join(root, "move.json")
	const spec = `{"version":1,"source":"aws","target":"gcp","datasets":[{"name":"media","kind":"objects","from":"s3://assets?region=us-east-1","to":"gs://new-assets"}],"limits":{"max_objects":10,"max_bytes":1000,"hours":1}}`
	var out bytes.Buffer
	write := func(path, contents string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("SOURCE_AWS_SECRET_ACCESS_KEY", "untouched")
	for _, bad := range []string{spec + "{}", strings.Replace(spec, "gs://new-assets", "gs://", 1), strings.Replace(spec, "1000", "0", 1)} {
		write(move, bad)
		if Validate([]string{"-move", move}, &out) == nil {
			t.Fatal("accepted invalid move")
		}
	}
	write(move, spec)
	if err := Validate([]string{"-move", move}, &out); err != nil || !strings.Contains(out.String(), "valid offline") || os.Getenv("SOURCE_AWS_SECRET_ACCESS_KEY") != "untouched" {
		t.Fatalf("%v: %s", err, &out)
	}
	ws, backup, restore := filepath.Join(root, "ws"), filepath.Join(root, "backup"), filepath.Join(root, "restore")
	for _, d := range []string{ws, backup, restore} {
		if err := os.Mkdir(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{backup, restore} {
		write(filepath.Join(d, "private-record"), "customer bytes")
	}
	// A reverse sync holds this lock for its whole schedule. A local
	// drill needs only the short history lock while recording its result.
	w, err := transfer.OpenWorkspace(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	unlock, err := w.Lock()
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	common := []string{"-move", move, "-workspace", ws}
	args := append(common, "-backup", backup, "-restore", restore)
	if err := Drill(args, &out); err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(restore, "private-record"), "different data")
	if err := Drill(args, &out); !errors.Is(err, recovery.ErrDrill) {
		t.Fatal(err)
	}
	if err := Drill(append(common, "-backup", backup, "-restore", backup), &out); err == nil {
		t.Fatal("accepted reused backup")
	}
	var raw bytes.Buffer
	if err := RecoveryReport(append(common, "-json"), &raw); err != nil {
		t.Fatal(err)
	}
	var h recoveryMonth
	if json.Unmarshal(raw.Bytes(), &h) != nil || h.Drill.Checks != 2 || h.Drill.Verified != 1 || h.Drill.LastVerified.IsZero() || h.Drill.Last == nil || h.Drill.Last.State != "failed" {
		t.Fatalf("history: %s", &raw)
	}
	if err := RecoveryReport(append(common, "-month", "../other"), io.Discard); err == nil {
		t.Fatal("accepted invalid month")
	}
	for _, secret := range []string{"untouched", "private-record", "customer bytes", "assets", root} {
		if strings.Contains(raw.String()+out.String(), secret) {
			t.Fatalf("output includes %q", secret)
		}
	}
}

func TestLiveProgressStopsAfterFinal(t *testing.T) {
	got := make(chan runner.Report, 32)
	p := newPulse(time.Millisecond, func(r runner.Report) error {
		select {
		case got <- r:
		default:
		}
		return nil
	})
	now := time.Now().Add(-time.Minute)
	s := &recovery.Snapshot{Kind: "standby", State: "running", Observed: now}
	p.push(runner.Report{Stage: "running", Observed: now, Recovery: s})
	<-got
	select {
	case heartbeat := <-got:
		if !heartbeat.Observed.After(now) || !heartbeat.Observed.Equal(heartbeat.Recovery.Observed) || !s.Observed.Equal(now) {
			t.Error("heartbeat changed the original snapshot or failed to refresh liveness")
		}
	case <-time.After(2 * time.Second):
		t.Error("no heartbeat")
	}
	p.push(runner.Report{Stage: "verified"})
	p.resume(runner.Report{Stage: "running", Observed: now, Recovery: s})
	deadline := time.After(2 * time.Second)
	resumed := false
	for !resumed {
		select {
		case r := <-got:
			if r.Stage == "verified" {
				select {
				case next := <-got:
					resumed = next.Stage == "running" && next.Observed.After(now)
				case <-deadline:
					t.Fatal("no heartbeat after scheduled check")
				}
			}
		case <-deadline:
			t.Fatal("missed scheduled check")
		}
	}
	p.push(runner.Report{Stage: "verified"})
	p.close(io.Discard)
	close(got)
	last := ""
	for r := range got {
		last = r.Stage
	}
	if last != "verified" {
		t.Fatalf("last stage %q", last)
	}
}
