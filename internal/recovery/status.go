// Package recovery contains the name-free recovery report shared with the console.
package recovery

import (
	"slices"
	"time"
)

type Dataset struct {
	VerifiedAt    time.Time `json:"verified_at,omitzero"`
	Reverse       bool      `json:"reverse,omitempty"`
	RetainedBytes *int64    `json:"retained_bytes,omitempty"`
	Kind          string    `json:"kind"`
	State         string    `json:"state"`
	Pending       int64     `json:"pending,omitempty"`
	Extra         int64     `json:"extra,omitempty"`
	LagBytes      int64     `json:"lag_bytes,omitempty"`
	LagSeconds    int       `json:"lag_seconds,omitempty"`
}

type Snapshot struct {
	Kind       string    `json:"kind"`
	State      string    `json:"state"`
	Observed   time.Time `json:"observed"`
	DNS        string    `json:"dns,omitempty"`
	Datasets   []Dataset `json:"datasets,omitempty"`
	Files      int64     `json:"files,omitempty"`
	Bytes      int64     `json:"bytes,omitempty"`
	DurationMS int64     `json:"duration_ms,omitempty"`
}

func (s Snapshot) Valid() bool {
	if s.Observed.IsZero() || s.Files < 0 || s.Bytes < 0 || s.DurationMS < 0 || len(s.Datasets) > 64 {
		return false
	}
	switch s.State {
	case "verified", "blocked", "running", "failed":
	default:
		return false
	}
	switch s.Kind {
	case "drill":
		return len(s.Datasets) == 0 && s.DNS == "" && (s.State == "failed" || s.State == "verified" && s.Files > 0)
	case "standby", "return":
	default:
		return false
	}
	if s.Files != 0 || s.Bytes != 0 || s.DurationMS != 0 {
		return false
	}
	switch s.DNS {
	case "", "unknown", "checked", "changed":
	default:
		return false
	}
	if s.Kind == "standby" && (len(s.Datasets) == 0 || s.DNS != "") {
		return false
	}
	if s.Kind == "return" && s.State == "verified" && s.DNS != "checked" {
		return false
	}
	for _, d := range s.Datasets {
		switch d.Kind {
		case "postgres", "objects", "redis", "mysql":
		default:
			return false
		}
		switch d.State {
		case "verified", "behind", "unknown", "unsupported", "running":
		default:
			return false
		}
		if d.RetainedBytes != nil && (d.Kind != "postgres" || *d.RetainedBytes < 0) {
			return false
		}
		if d.Pending < 0 || d.Extra < 0 || d.LagBytes < 0 || d.LagSeconds < 0 {
			return false
		}
		if d.Reverse && d.Kind != "objects" && d.Kind != "postgres" {
			return false
		}
		if s.State == "verified" && d.State != "verified" || d.State == "verified" && (d.Pending != 0 || d.LagBytes != 0) {
			return false
		}
	}
	return true
}

// WithHistory copies the observation, preserving the last successful
// check on each dataset when a later check fails or is still running.
func (s Snapshot) WithHistory(prev *Snapshot) Snapshot {
	s.Observed = s.Observed.UTC()
	s.Datasets = slices.Clone(s.Datasets)
	for i := range s.Datasets {
		d := &s.Datasets[i]
		if d.RetainedBytes != nil {
			n := *d.RetainedBytes
			d.RetainedBytes = &n
		}
		d.VerifiedAt = time.Time{}
		if d.State == "verified" {
			d.VerifiedAt = s.Observed
		} else if prev != nil && i < len(prev.Datasets) && prev.Datasets[i].Kind == d.Kind {
			d.VerifiedAt = prev.Datasets[i].VerifiedAt
		}
	}
	return s
}
