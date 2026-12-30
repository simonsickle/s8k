package telebuk

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSubPathStaysInside(t *testing.T) {
	vol, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, to := range map[string]string{"abs": outside, "rel": "../../../../../../../../etc", "in": "real"} {
		if err := os.Symlink(to, filepath.Join(vol, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(vol, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	base, _ := filepath.EvalSymlinks(vol)
	for _, sub := range []string{"abs", "abs/secret", "abs/new", "rel", "rel/passwd", "..", "../x"} {
		if got, err := subPath(vol, sub); err == nil {
			t.Errorf("%s: escaped to %s", sub, got)
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "new")); err == nil {
		t.Error("created a directory outside the volume")
	}
	for _, sub := range []string{"", "real", "in", "new/deep"} {
		if got, err := subPath(vol, sub); err != nil || !strings.HasPrefix(got, base) {
			t.Errorf("%s: %s, %v", sub, got, err)
		}
	}
}
