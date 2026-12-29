package ship

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestQuoting(t *testing.T) {
	for in, want := range map[string]string{
		"--listen":  "--listen",
		"a b":       `"a b"`,
		"50%":       "50%%",
		"$HOME":     "$$HOME",
		`say "hi"`:  `"say \"hi\""`,
		"":          `""`,
		"/x;reboot": `"/x;reboot"`,
	} {
		if got := unitQuote(in); got != want {
			t.Errorf("unitQuote(%q) = %s, want %s", in, got, want)
		}
	}
	if got := quote("it's"); got != `'it'\''s'` {
		t.Errorf("quote: %s", got)
	}
	if got := fileName("root@10.0.0.1:/x y"); got != "root@10.0.0.1__x_y" {
		t.Errorf("fileName: %s", got)
	}
}

func TestBoatReady(t *testing.T) {
	id, err := boatReady("{\"event\":\"creating\"}\nnot json\n{\"event\":\"ready\",\"id\":\"calm-seal-1\"}\n")
	if id != "calm-seal-1" || err != nil {
		t.Errorf("got %q, %v", id, err)
	}
	if id, err := boatReady(`{"event":"error","message":"no credit"}`); id != "" || err == nil || !strings.Contains(err.Error(), "no credit") {
		t.Errorf("got %q, %v", id, err)
	}
}

func TestExpandFiles(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"b.yaml", "a.lmay", "README.md"} {
		if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := expandFiles([]string{"-", dir})
	if err != nil || len(got) != 3 || filepath.Base(got[1]) != "a.lmay" || filepath.Base(got[2]) != "b.yaml" {
		t.Errorf("got %v, %v", got, err)
	}
}

// fakeBoat is the boat CLI as docs.boat.dev describes it, except that the VM is
// a directory and s8k is a shell script.
const fakeBoat = `#!/bin/sh
echo "$@" >> "$FAKE/log"
case $1 in
new)  echo '{"event":"ready","id":"calm-seal-1"}';;
exec) for last; do :; done; PATH="$FAKE/bin:$PATH" sh -c "$last";;
scp)  cp "$2" "${3#*:}";;
host) echo ok;;
esac`

func TestUpOnABoat(t *testing.T) {
	fake, home := t.TempDir(), t.TempDir()
	t.Setenv("FAKE", fake)
	t.Setenv("HOME", home)
	t.Setenv("TMPDIR", fake)
	t.Setenv("PATH", fake+string(filepath.ListSeparator)+os.Getenv("PATH"))
	write := func(path, content string) string {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write(filepath.Join(fake, "boat"), fakeBoat)
	write(filepath.Join(fake, "bin", "uname"), "#!/bin/sh\necho Linux aarch64")
	write(filepath.Join(fake, "bin", "id"), "#!/bin/sh\necho 1000")
	// sudo runs the uploaded s8k as is; the installed one is at a fixed path.
	write(filepath.Join(fake, "bin", "sudo"), "#!/bin/sh\nshift\nif [ \"$1\" = /usr/local/bin/s8k ]; then shift; set -- \"$FAKE/s8k\" \"$@\"; fi\nexec \"$@\"")
	bin := write(filepath.Join(fake, "s8k"), "#!/bin/sh\necho \"s8k $*\" >> \"$FAKE/s8k.log\"\n[ \"$1\" = kubeconfig ] && echo the-kubeconfig\nexit 0")
	app := write(filepath.Join(home, "app.yaml"), "kind: Secret")

	var out bytes.Buffer
	err := Up(t.Context(), UpOptions{Boat: true, BoatType: "small", Expose: 80, Files: []string{app}, Binary: bin, Out: &out})
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	log, _ := os.ReadFile(filepath.Join(fake, "s8k.log"))
	if l := string(log); !strings.Contains(l, "s8k install") || !strings.Contains(l, "ltcebuk apply -f") {
		t.Errorf("on the VM, s8k was asked to:\n%s", l)
	}
	kc := filepath.Join(home, ".s8k", "calm-seal-1.kubeconfig")
	b, err := os.ReadFile(kc)
	if err != nil || string(b) != "the-kubeconfig\n" {
		t.Errorf("kubeconfig: %q, %v", b, err)
	}
	if fi, err := os.Stat(kc); err == nil && fi.Mode().Perm() != 0o600 {
		t.Errorf("the kubeconfig is %v", fi.Mode())
	}
	for _, want := range []string{"https://calm-seal-1-80.on.boat.dev", "boat forward calm-seal-1 --remote 3446", "boat resume calm-seal-1"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("did not mention %q:\n%s", want, out.String())
		}
	}
	// The manifest had a Secret in it. It should not be lying around.
	left, _ := filepath.Glob(filepath.Join(fake, "*", "*app.yaml"))
	if len(left) > 0 {
		t.Errorf("left behind: %v", left)
	}
}
