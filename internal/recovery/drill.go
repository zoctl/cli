package recovery

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var ErrDrill = errors.New("recovery: backup or restore unreadable, empty, overlapping, changed or different")

// Separate excludes nested trees and aliased directories. The workspace
// must be outside both trees so a report never modifies the evidence.
func Separate(paths ...string) bool {
	var roots []string
	for _, name := range paths {
		if name == "" {
			return false
		}
		abs, err := filepath.Abs(name)
		if err != nil {
			return false
		}
		path, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return false
		}
		info, err := os.Stat(path)
		if err != nil || !info.IsDir() {
			return false
		}
		for _, other := range roots {
			old, err := os.Stat(other)
			if err != nil || os.SameFile(info, old) {
				return false
			}
			for _, p := range [][2]string{{other, path}, {path, other}} {
				rel, err := filepath.Rel(p[0], p[1])
				if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					return false
				}
			}
		}
		roots = append(roots, path)
	}
	return true
}

// Drill reads two independently supplied directory trees. Only counts
// leave this function. No copy, application startup or vendor access.
func Drill(ctx context.Context, backup, restore string) (s Snapshot, err error) {
	start := time.Now()
	s.Kind, s.State = "drill", "failed"
	defer func() { s.Observed = time.Now().UTC(); s.DurationMS = time.Since(start).Milliseconds() }()
	if !Separate(backup, restore) {
		return s, ErrDrill
	}
	src, e := os.OpenRoot(backup)
	if e != nil {
		return s, ErrDrill
	}
	defer src.Close()
	dst, e := os.OpenRoot(restore)
	if e != nil {
		return s, ErrDrill
	}
	defer dst.Close()
	buf := make([]byte, 128<<10)
	check := func(a, b *os.Root, compare bool) error {
		return fs.WalkDir(a.FS(), ".", func(name string, d fs.DirEntry, e error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if e != nil || d.Type()&fs.ModeSymlink != 0 {
				return ErrDrill
			}
			path, e := filepath.Localize(name)
			if e != nil {
				return e
			}
			x, e := d.Info()
			if e != nil {
				return e
			}
			y, e := b.Lstat(path)
			if e != nil || os.SameFile(x, y) || x.IsDir() != y.IsDir() {
				return ErrDrill
			}
			if x.IsDir() {
				return nil
			}
			if !x.Mode().IsRegular() || !y.Mode().IsRegular() || x.Size() != y.Size() {
				return ErrDrill
			}
			if !compare {
				return nil
			}
			left, e := hashFile(ctx, a, path, x, buf)
			if e != nil {
				return e
			}
			right, e := hashFile(ctx, b, path, y, buf)
			if e != nil || left != right {
				return ErrDrill
			}
			s.Files++
			s.Bytes += x.Size()
			return nil
		})
	}
	if check(src, dst, true) != nil || s.Files == 0 || check(dst, src, false) != nil {
		if ctx.Err() != nil {
			return s, ctx.Err()
		}
		return s, ErrDrill
	}
	s.State = "verified"
	return s, nil
}

func hashFile(ctx context.Context, root *os.Root, path string, info fs.FileInfo, buf []byte) ([32]byte, error) {
	var result [32]byte
	f, e := root.Open(path)
	if e != nil {
		return result, e
	}
	defer f.Close()
	h := sha256.New()
	var n int64
	for {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		k, err := f.Read(buf)
		h.Write(buf[:k])
		n += int64(k)
		if err == io.EOF {
			break
		}
		if err != nil || n > info.Size() {
			return result, ErrDrill
		}
	}
	after, err := f.Stat()
	if err != nil || n != info.Size() || n != after.Size() || !os.SameFile(after, info) || !after.ModTime().Equal(info.ModTime()) {
		return result, ErrDrill
	}
	h.Sum(result[:0])
	return result, nil
}
