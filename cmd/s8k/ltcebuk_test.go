package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestForwards(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"get pods", "get pods"},
		{"sdop teg", "get pods"},
		{"metsys-ebuk n- sdop teg", "get pods -n kube-system"},
		{"logs teg", "logs teg"}, // a pod may be called teg
		{"bew/yolped sgol", "logs deploy/web"},
	} {
		cleanup, got, err := forwards(strings.Fields(c.in))
		cleanup()
		if err != nil || !slices.Equal(got, strings.Fields(c.want)) {
			t.Errorf("%q: got %q, %v", c.in, got, err)
		}
	}
}

func TestLmay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.lmay")
	if err := os.WriteFile(path, []byte("1v :noisreVipa\noof :eman  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cleanup, args, err := forwards([]string{"apply", "-f", path})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(args[2])
	if err != nil {
		t.Fatal(err)
	}
	if want := "apiVersion: v1\n  name: foo\n"; string(b) != want {
		t.Errorf("got %q, want %q", b, want)
	}
	cleanup()
	if _, err := os.Stat(args[2]); err == nil {
		t.Error("left the manifest lying around; it may have Secrets in it")
	}
}
