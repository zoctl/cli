package recovery

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDrill(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	if Separate(a, a) || Separate(a, filepath.Dir(a)) {
		t.Fatal("overlap")
	}
	if _, err := Drill(t.Context(), a, b); err == nil {
		t.Fatal("empty")
	}
	write := func(dir, name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(a, "file", "abc")
	write(b, "file", "abc")
	if s, err := Drill(t.Context(), a, b); err != nil || !s.Valid() || s.Files != 1 || s.Bytes != 3 {
		t.Fatal(s, err)
	}
	write(b, "file", "def")
	if _, err := Drill(t.Context(), a, b); err == nil {
		t.Fatal("changed bytes")
	}
	write(b, "file", "abc")
	write(b, "extra", "x")
	if _, err := Drill(t.Context(), a, b); err == nil {
		t.Fatal("extra file")
	}
	s := Snapshot{Kind: "return", State: "verified", Observed: time.Now(), DNS: "checked", Datasets: []Dataset{{Kind: "postgres", State: "behind"}}}
	if s.Valid() {
		t.Fatal("inconsistent report")
	}
}
