package datasync

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/zoctl/cli/internal/transfer/dns"
)

func boundCut(t *testing.T) *cutFixture {
	t.Helper()
	f := newCut(t)
	f.cut.Sync.move.Datasets = []Dataset{{Name: "orders", Kind: "postgres", FromEnv: "SOURCE_DB", ToEnv: "TARGET_DB", Publication: "zoctl_pub", Slot: "zoctl_slot"}}
	cutOver(t, f)
	return f
}

func TestCutoverBindsWorkspaceToMove(t *testing.T) {
	f := boundCut(t)
	m := f.cut.Sync.move
	m.Limits.Hours++
	if ok, err := StandingFor(f.w, m); err != nil || !ok {
		t.Fatalf("limits may change between approvals: %v %v", ok, err)
	}
	for _, mutate := range []func(*Move){
		func(m *Move) { m.ID = "0123456789abcdef0123456789abcdef" },
		func(m *Move) { m.Datasets = nil },
		func(m *Move) { m.Datasets[0].FromEnv = "SOURCE_OTHER" },
		func(m *Move) { m.Cutover.Records = records(wwwNew) },
	} {
		other, c := m, *m.Cutover
		other.Datasets = slices.Clone(m.Datasets)
		other.Cutover = &c
		mutate(&other)
		if !errors.Is(CheckWorkspace(f.w, other), ErrWorkspaceMove) {
			t.Fatal("workspace accepted another move")
		}
		if ok, err := StandingFor(f.w, other); ok || !errors.Is(err, ErrWorkspaceMove) {
			t.Fatalf("standby accepted another move: %v %v", ok, err)
		}
		if _, ok, err := CutDoneFor(f.w, other); ok || !errors.Is(err, ErrWorkspaceMove) {
			t.Fatalf("replay accepted another move: %v %v", ok, err)
		}
		f.cut.Sync.move = other
		if _, err := f.cut.Plan(t.Context(), f.w, true); !errors.Is(err, ErrWorkspaceMove) {
			t.Fatalf("return accepted another move: %v", err)
		}
	}
}

func TestLegacyAdoptionRequiresConfirmationAndOriginalDNS(t *testing.T) {
	f := boundCut(t)
	var old cutState
	if err := f.w.Load(cutoverState, &old); err != nil {
		t.Fatal(err)
	}
	old.Identity, old.Generation, old.Original, old.Owners = "", "", nil, nil
	if err := f.w.Save(cutoverState, old); err != nil {
		t.Fatal(err)
	}
	m := f.cut.Sync.move
	if !errors.Is(CheckWorkspace(f.w, m), ErrWorkspaceMove) {
		t.Fatal("unbound state silently adopted")
	}
	other, c := m, *m.Cutover
	c.Records, other.Cutover = records(wwwOld), &c
	if _, err := PlanAdoption(f.w, other); !errors.Is(err, ErrWorkspaceMove) {
		t.Fatalf("accepted mismatched DNS: %v", err)
	}
	other = m
	other.Datasets = nil
	if _, err := PlanAdoption(f.w, other); !errors.Is(err, ErrWorkspaceMove) {
		t.Fatalf("accepted mismatched dataset count: %v", err)
	}
	a, err := PlanAdoption(f.w, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(f.w, ""); !errors.Is(err, ErrApproval) {
		t.Fatal(err)
	}
	if err := a.Apply(f.w, a.Digest); err != nil {
		t.Fatal(err)
	}
	var backup cutState
	if err := f.w.Load("cutover-before-adoption", &backup); err != nil || backup.Identity != "" || len(backup.Changes) != len(old.Changes) {
		t.Fatalf("missing original record: %v", err)
	}
	if got, err := WorkspaceMove(f.w, m); err != nil || !got.legacy {
		t.Fatalf("adoption failed: %v", err)
	}
	if _, err := PlanAdoption(f.w, m); !errors.Is(err, ErrWorkspaceMove) {
		t.Fatal("rebound a bound record")
	}
	f.apply(t, true)
	if got, ok := f.has(wwwOld.Name, wwwOld.Type); !ok || !got.Equal(wwwOld) {
		t.Fatal("return lost original DNS")
	}
}

func TestCutoverScopesSequencesAndChecksOneWayRows(t *testing.T) {
	f := newCut(t)
	const key = `"other"."unrelated"`
	f.src.seqs = append(f.src.seqs, []string{"other", "unrelated", "3"})
	f.dst.setvals[key] = 1000
	if p := cutOver(t, f); p.Sequences != 1 || f.dst.setvals[key] != 1000 {
		t.Fatalf("sequence scope: %d updates, %v", p.Sequences, f.dst.setvals)
	}
	back, err := f.cut.Plan(t.Context(), f.w, true)
	if err != nil || back.Blocked {
		t.Fatalf("before update: %v %v", back.Findings, err)
	}
	// The fake models a new row version by changing its LSN without
	// changing any table count. Recheck even after the plan passed.
	f.dst.lsn = "0/16B3749"
	if _, err := f.cut.Apply(t.Context(), f.w, back, back.Digest); !errors.Is(err, ErrBlocked) {
		t.Fatalf("accepted changed rows after approval: %v", err)
	}
	back, err = f.cut.Plan(t.Context(), f.w, true)
	if err != nil || !back.Blocked || !slices.Contains(back.Findings, findingNoFailback) || len(back.Data) != 1 || back.Data[0].Verified {
		t.Fatalf("accepted same-count update: %+v %v", back, err)
	}
}

func TestCutoverRechecksHealthAndUnchangedNames(t *testing.T) {
	for _, health := range []bool{true, false} {
		f := newCut(t)
		p, err := f.cut.Plan(t.Context(), f.w, false)
		if err != nil || p.Blocked {
			t.Fatal(p.Findings, err)
		}
		if health {
			f.cut.Client = &http.Client{Transport: healthCheck(503)}
		} else {
			delete(f.zone.sets, apiNew.Name+" CNAME")
		}
		if _, err := f.cut.Apply(t.Context(), f.w, p, p.Digest); err == nil || f.zone.changes != 0 {
			t.Fatalf("DNS changed despite drift: %v, %d", err, f.zone.changes)
		}
	}
}

type ignoredChanges struct{ *memZone }

func (ignoredChanges) Replace(context.Context, *dns.RecordSet, *dns.RecordSet) error { return nil }

func TestCutoverRequiresProviderReadback(t *testing.T) {
	for _, back := range []bool{false, true} {
		f := newCut(t)
		if back {
			cutOver(t, f)
		}
		f.cut.Zone = ignoredChanges{f.zone}
		p, err := f.cut.Plan(t.Context(), f.w, back)
		if err != nil || p.Blocked {
			t.Fatal(p.Findings, err)
		}
		got, err := f.cut.Apply(t.Context(), f.w, p, p.Digest)
		if !errors.Is(err, ErrCutPartial) || !slices.Contains(got.Findings, findingDNSChanged) {
			t.Fatalf("unverified switch: %+v %v", got, err)
		}
		if _, ok, err := CutDoneFor(f.w, f.cut.Sync.move); ok || err != nil {
			t.Fatalf("replayed unverified switch: %v %v", ok, err)
		}
		var state cutState
		if err := f.w.Load(cutoverState, &state); err != nil || !slices.Contains(state.Findings, findingDNSChanged) {
			t.Fatalf("missing persisted warning: %v", err)
		}
	}
}

func TestReturnSlotCollisionAndCleanupWarning(t *testing.T) {
	f, _ := newStandby(t)
	f.dst.slots[backName_] = [3]string{"other", "logical", "false"}
	if p, err := f.cut.Plan(t.Context(), f.w, false); err != nil || !p.Blocked || !slices.Contains(p.Findings, findingReturnSetup) {
		t.Fatalf("accepted foreign slot: %v %v", p.Findings, err)
	}
	delete(f.dst.slots, backName_)
	cutOver(t, f)
	f.dst.failExec = "DROP PUBLICATION"
	if p := f.apply(t, true); !slices.Contains(p.Findings, findingWayBackLeft) {
		t.Fatalf("missing cleanup warning: %v", p.Findings)
	}
	if p, ok, err := CutDoneFor(f.w, f.cut.Sync.move); err != nil || !ok || !slices.Contains(p.Findings, findingWayBackLeft) {
		t.Fatalf("missing replay warning: %v %v", p.Findings, err)
	}
}

func TestAmbiguousSequenceRequiresOperator(t *testing.T) {
	f := newCut(t)
	f.src.ambiguous = true
	p, err := f.cut.Plan(t.Context(), f.w, false)
	if err != nil || !p.Blocked || !slices.Contains(p.Findings, findingNoSequence) {
		t.Fatalf("ambiguous default accepted: %v %v", p.Findings, err)
	}
}

func TestAdoptionDoesNotGrantCleanupOwnership(t *testing.T) {
	f, _ := newStandby(t)
	m := &f.cut.Sync.move
	m.Datasets = []Dataset{{Name: "orders", Kind: "postgres", FromEnv: "SOURCE_DB", ToEnv: "TARGET_DB", Publication: "zoctl_pub", Slot: "zoctl_slot", BackEnv: "STANDBY_DB", BackFromEnv: "TARGET_REPL"}}
	cutOver(t, f)
	var old cutState
	if err := f.w.Load(cutoverState, &old); err != nil {
		t.Fatal(err)
	}
	old.Identity, old.Generation, old.Original, old.Owners = "", "", nil, nil
	if err := f.w.Save(cutoverState, old); err != nil {
		t.Fatal(err)
	}
	a, err := PlanAdoption(f.w, *m)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(f.w, a.Digest); err != nil {
		t.Fatal(err)
	}
	p := f.apply(t, true)
	if _, ok := f.dst.slots[backName_]; !ok || !f.dst.pubs[backName_] || !slices.Contains(p.Findings, findingWayBackLeft) {
		t.Fatalf("adoption must preserve existing resources and warn: %v", p.Findings)
	}
}

func TestReverseResourcesChangedSinceCutover(t *testing.T) {
	for _, mutate := range []func(*cutFixture){
		func(f *cutFixture) { f.dst.slots[backName_] = [3]string{"pgoutput", "logical", "false"} },
		func(f *cutFixture) { delete(f.dst.pubs, backName_) },
		func(f *cutFixture) {
			f.src.subs[backName_] = false
			f.src.theirs = map[string]bool{backName_: true}
		},
	} {
		f, _ := newStandby(t)
		cutOver(t, f)
		mutate(f)
		p, err := f.cut.Plan(t.Context(), f.w, true)
		if err != nil || !p.Blocked || !slices.Contains(p.Findings, findingReturnSetup) {
			t.Fatalf("foreign resource accepted during return: %v %v", p.Findings, err)
		}
	}
}
