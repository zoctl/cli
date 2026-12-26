package datasync

import (
	"encoding/json"
	"testing"
	"time"
)

func TestDriftRedisPersist(t *testing.T) {
	src, dst := newFakeRD("one"), newFakeRD("two")
	src.set("k", "v", time.Minute)
	s := rdSet(src, dst, testWorkspace(t))
	b := budget(50)
	p, err := s.Plan(t.Context())
	if err != nil || p.Blocked {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), p, b); err != nil {
		t.Fatal(err)
	}
	src.set("k", "v", -1)
	if _, err := s.Round(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	st, err := s.Check(t.Context())
	if err != nil || !st.Verified {
		t.Fatal(err)
	}
	defer s.Close()
	for _, ttl := range []time.Duration{time.Hour, 2 * time.Minute, -1} {
		src.set("k", "v", ttl)
		if c, err := s.Check(t.Context()); err != nil || c.Verified {
			t.Fatal("missed ttl change", err)
		}
		if _, err := s.Round(t.Context(), b); err != nil || dst.keys["k"].ttl != ttl {
			t.Fatal("expiry did not follow", err)
		}
	}
	if ttl := dst.keys["k"].ttl; ttl != -1 {
		t.Errorf("verified after PERSIST, target TTL %v", ttl)
	}
}
func TestDriftMySQLTargetTable(t *testing.T) {
	f := newCut(t)
	src, dst := newFakeMy("source"), newFakeMy("target")
	src.tables = []myTable{myItems()}
	dst.tables = []myTable{myItems()}
	src.put(myItems(), row(1, "same"))
	dst.put(myItems(), row(1, "same"))
	f.cut.Sync.sets = []dataset{mySet(t, src, dst, f.w)}
	m := f.cut.Sync.move
	m.Datasets = []Dataset{{Name: "shop", Kind: "mysql", FromEnv: "SOURCE_DB", ToEnv: "TARGET_DB"}}
	buf, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	f.cut.Sync.move, err = ParseMove(buf)
	if err != nil {
		t.Fatal(err)
	}
	p, err := f.cut.Plan(t.Context(), f.w, false)
	if err != nil || p.Blocked {
		t.Fatal(err, p.Findings)
	}
	extra := myItems()
	extra.Name = "new_orders"
	dst.tables = append(dst.tables, extra)
	dst.put(extra, row(2, "new"))
	if _, err = f.cut.Apply(t.Context(), f.w, p, p.Digest); err == nil {
		t.Fatal("unapproved extra accepted")
	}
	p, err = f.cut.Plan(t.Context(), f.w, false)
	if err != nil || p.Blocked || len(p.Data) != 1 || p.Data[0].Extra != 1 {
		t.Fatal("pre-existing table not shown", err)
	}
	if _, err = f.cut.Apply(t.Context(), f.w, p, p.Digest); err != nil {
		t.Fatal(err)
	}
	p, err = f.cut.Plan(t.Context(), f.w, true)
	if err != nil || p.Blocked {
		t.Fatal("unchanged pre-existing extra blocked", err)
	}
	dst.put(extra, row(2, "changed"))
	p, err = f.cut.Plan(t.Context(), f.w, true)
	if err != nil || !p.Blocked {
		t.Fatal("changed pre-existing table ignored", err)
	}
	dst.put(extra, row(2, "new"))
	extra.Name = "later"
	dst.tables = append(dst.tables, extra)
	dst.put(extra, row(3, "additional"))
	p, err = f.cut.Plan(t.Context(), f.w, true)
	if err != nil || !p.Blocked {
		t.Fatalf("new table did not block return: %v %v", err, p.Findings)
	}
}
func TestDriftRedisApproval(t *testing.T) {
	src, dst := newFakeRD("one"), newFakeRD("two")
	src.set("source", "v", -1)
	s := rdSet(src, dst, testWorkspace(t))
	b := budget(50)
	p, err := s.Plan(t.Context())
	if err != nil || p.Blocked {
		t.Fatal(err)
	}
	dst.set("new", "customer", -1)
	_, err = s.Start(t.Context(), p, b)
	if _, ok := dst.keys["new"]; !ok || err == nil {
		t.Errorf("target-only key kept=%v, start error=%v", ok, err)
	}
}
