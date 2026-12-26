package datasync

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io/fs"

	"github.com/zoctl/cli/internal/transfer"
)

// Adoption binds an older, unbound record to a customer-confirmed original
// move file. No vendor connection or credential is needed. Remain local
// even when the workspace has a paired runner.
type Adoption struct {
	Digest  string
	Changes int
	before  json.RawMessage
	state   cutState
}

// PlanAdoption checks every fact the older format retained. That format
// cannot prove the identities of the datasets or the console move ID.
func PlanAdoption(w *transfer.Workspace, m Move) (Adoption, error) {
	var raw json.RawMessage
	var s cutState
	if err := w.Load(cutoverState, &raw); err != nil {
		return Adoption{}, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&s) != nil || s.Identity != "" || s.Generation != "" || s.Legacy || s.Owners != nil || s.Original != nil ||
		m.Cutover == nil || s.Zone != m.Cutover.Zone || s.At.IsZero() || s.ReturnUntil.IsZero() || len(s.Extras) != len(m.Datasets) {
		return Adoption{}, ErrWorkspaceMove
	}
	// Reconstruct the original view from the changes and the supplied
	// records that were already in place.
	names := map[string]bool{}
	desired := map[string]Record{}
	s.Original = dnsView{}
	for _, r := range m.Cutover.Records {
		names[r.Name] = true
		desired[r.key()] = r
		if !r.gone() {
			s.Original[r.key()] = *r.set(nil)
		}
	}
	for i := len(s.Changes) - 1; i >= 0; i-- {
		ch := s.Changes[i]
		if ch.Old == nil && ch.New == nil {
			return Adoption{}, ErrWorkspaceMove
		}
		if ch.New != nil {
			r, ok := desired[dnsKey(*ch.New)]
			if !ok || r.gone() || !ch.New.Valid() || !ch.New.Equal(*r.set(ch.New)) {
				return Adoption{}, ErrWorkspaceMove
			}
			delete(s.Original, r.key())
		}
		if ch.Old != nil {
			if !ch.Old.Valid() || !names[ch.Old.Name] || ch.New != nil && ch.Old.Name != ch.New.Name {
				return Adoption{}, ErrWorkspaceMove
			}
			s.Original[dnsKey(*ch.Old)] = *ch.Old
		}
	}
	// Replaying the saved transitions must produce the supplied DNS goal.
	end := s.Original.after(s.Changes)
	for _, r := range m.Cutover.Records {
		got, ok := end[r.key()]
		if r.gone() == ok || ok && !got.Equal(*r.set(&got)) {
			return Adoption{}, ErrWorkspaceMove
		}
	}
	for key := range end {
		if _, ok := desired[key]; !ok {
			return Adoption{}, ErrWorkspaceMove
		}
	}
	s.Legacy = true
	s.Identity = m.identity()
	s.Generation = rand.Text()
	return Adoption{Digest: transfer.Digest([]byte("adopt-v1"), []byte(s.Identity), []byte(s.Generation), raw), Changes: len(s.Changes), before: raw, state: s}, nil
}

func (a Adoption) Apply(w *transfer.Workspace, approval string) error {
	if a.Digest == "" || approval != a.Digest {
		return ErrApproval
	}
	unlock, err := w.Lock()
	if err != nil {
		return err
	}
	defer unlock()
	var original, backup json.RawMessage
	if err := w.Load(cutoverState, &original); err != nil || !bytes.Equal(a.before, original) {
		return ErrWorkspaceMove
	}
	name := "cutover-before-adoption"
	if err := w.Load(name, &backup); errors.Is(err, fs.ErrNotExist) {
		if err := w.Save(name, original); err != nil {
			return err
		}
	} else if err != nil || !bytes.Equal(backup, original) {
		return ErrWorkspaceMove
	}
	if err := w.Spend(a.Digest); err != nil {
		return err
	}
	return w.Save(cutoverState, a.state)
}

// WorkspaceMove resolves legacy reverse replication names only for an
// explicitly adopted move with an outstanding cutover.
func WorkspaceMove(w *transfer.Workspace, m Move) (Move, error) {
	var s cutState
	if err := w.Load(cutoverState, &s); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return m, nil
		}
		return Move{}, err
	}
	if !s.matches(m) {
		return Move{}, ErrWorkspaceMove
	}
	m.legacy = s.Legacy && s.Returned == nil
	return m, nil
}

func (m Move) replicationNamespace() string {
	if m.legacy {
		return ""
	}
	return m.identity()
}
