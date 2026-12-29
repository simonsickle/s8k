package ship

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/simonsickle/s8k/internal/vm"
)

// UpOptions configures Up.
type UpOptions struct {
	SSH        string   // user@host, or
	Boat       bool     // a boat.dev VM
	BoatID     string   // an existing one, instead of a new one
	BoatType   string   // small, default, large, xlarge
	NoAutoStop bool     // boat.dev stops idle VMs after an hour otherwise
	Expose     int      // a port to make public through boat.dev
	Files      []string // manifests to apply; - is stdin
	Binary     string   // the s8k to send, if this one will not do

	InstallDocker bool
	Out           io.Writer // progress
	In            io.Reader
}

// computer is the one the cluster is going to be.
type computer interface {
	// run executes a shell script and returns what it printed. If progress is
	// not nil, output goes there instead.
	run(ctx context.Context, script string, progress io.Writer) (string, error)
	// copy sends content to an absolute path on the computer.
	copy(ctx context.Context, content io.Reader, to string) error
	name() string
	tunnel(port int) string // the command that forwards the API server here
}

// Up turns some other computer into a cluster.
func Up(ctx context.Context, o UpOptions) error {
	// Find out about bad arguments before renting anything.
	files, err := expandFiles(o.Files)
	if err != nil {
		return err
	}
	if o.Expose != 0 && !o.Boat {
		return errors.New("--expose is for boat.dev; over ssh, the computer's ports are already wherever they are")
	}
	stateDir, err := stateDir()
	if err != nil {
		return err
	}

	var c computer
	if o.Boat {
		b, err := newBoat(ctx, o)
		if err != nil {
			return err
		}
		c = b
	} else {
		// Not in ~ or $TMPDIR: the path of a socket has to be short.
		dir, err := os.MkdirTemp("/tmp", "s8k-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		s := &ssh{host: o.SSH, control: filepath.Join(dir, "ssh")}
		defer s.hangUp()
		c = s
	}
	if err := up(ctx, c, o, files, stateDir); err != nil {
		if b, ok := c.(*boat); ok && b.fresh {
			return fmt.Errorf("%w\n\nThe VM %s is still running, and still costs money. Try again with --id %s, or stop it with: boat stop %s", err, b.id, b.id, b.id)
		}
		return err
	}
	return nil
}

func up(ctx context.Context, c computer, o UpOptions, files []string, stateDir string) error {
	uname, err := c.run(ctx, "uname -sm", nil)
	if err != nil {
		return fmt.Errorf("cannot reach %s: %w", c.name(), err)
	}
	arch, err := goarch(uname)
	if err != nil {
		return fmt.Errorf("%s: %w", c.name(), err)
	}
	bin, err := findBinary(o.Binary, arch)
	if err != nil {
		return err
	}
	if _, err := c.run(ctx, sudo("true"), nil); err != nil {
		return fmt.Errorf("s8k needs root on %s, and sudo there wants a password: %w", c.name(), err)
	}

	// A private directory, because manifests have Secrets in them.
	dir, err := c.run(ctx, "mktemp -d", nil)
	if err != nil {
		return err
	}
	dir = strings.TrimSpace(dir)
	if !strings.HasPrefix(dir, "/") || strings.ContainsAny(dir, " '\"\n") {
		return fmt.Errorf("mktemp on %s answered %q", c.name(), dir)
	}
	defer c.run(context.WithoutCancel(ctx), "rm -rf "+quote(dir), nil)

	fmt.Fprintf(o.Out, "Copying s8k (linux/%s) to %s...\n", arch, c.name())
	gz, err := gzipped(bin)
	if err != nil {
		return err
	}
	if err := c.copy(ctx, bytes.NewReader(gz), dir+"/s8k.gz"); err != nil {
		return err
	}
	install := fmt.Sprintf("gunzip -f %[1]s/s8k.gz && chmod +x %[1]s/s8k && %[2]s", dir, sudo(dir+"/s8k install"+flag(o.InstallDocker, " --install-docker")))
	if _, err := c.run(ctx, install, o.Out); err != nil {
		return err
	}

	kc, err := c.run(ctx, sudo("/usr/local/bin/s8k kubeconfig"), nil)
	if err != nil {
		return err
	}
	kcPath := filepath.Join(stateDir, fileName(c.name())+".kubeconfig")
	if err := writePrivate(kcPath, []byte(kc)); err != nil {
		return err
	}

	for i, f := range files {
		in := o.In
		base := "stdin.yaml"
		if f != "-" {
			fh, err := os.Open(f)
			if err != nil {
				return err
			}
			defer fh.Close()
			in, base = fh, fileName(filepath.Base(f))
		}
		to := fmt.Sprintf("%s/%d-%s", dir, i, base)
		if err := c.copy(ctx, in, to); err != nil {
			return err
		}
		fmt.Fprintf(o.Out, "\nApplying %s\n", f)
		if _, err := c.run(ctx, sudo("/usr/local/bin/s8k ltcebuk apply -f "+quote(to)), o.Out); err != nil {
			return err
		}
	}

	if b, ok := c.(*boat); ok && o.Expose != 0 {
		url, err := b.expose(ctx, o.Expose)
		if err != nil {
			return err
		}
		fmt.Fprintf(o.Out, "\nPort %d is on the internet at %s\n", o.Expose, url)
	}

	fmt.Fprintf(o.Out, `
%s is now a cluster. To use it from here, leave this running:

  %s

and then, in another terminal:

  export KUBECONFIG=%s
  kubectl get nodes
`, c.name(), c.tunnel(vm.DefaultPort), quote(kcPath))
	if b, ok := c.(*boat); ok && b.fresh && !o.NoAutoStop {
		fmt.Fprintf(o.Out, "\nboat.dev will stop this VM on its own after a while (--no-auto-stop prevents it). `boat resume %s` brings the cluster back.\n", b.id)
	}
	return nil
}

// ---- ssh ----

type ssh struct{ host, control string }

func (s *ssh) name() string { return s.host }

func (s *ssh) tunnel(port int) string {
	return fmt.Sprintf("ssh -N -L %d:127.0.0.1:%d %s", port, port, s.host)
}

func (s *ssh) command(ctx context.Context, script string) *exec.Cmd {
	// One connection for everything, so that a password is asked for once.
	return exec.CommandContext(ctx, "ssh", "-o", "ControlMaster=auto", "-o", "ControlPersist=60", "-o", "ControlPath="+s.control,
		"--", s.host, "sh -c "+quote(script))
}

func (s *ssh) hangUp() {
	exec.Command("ssh", "-o", "ControlPath="+s.control, "-O", "exit", "--", s.host).Run() // it may never have connected
}

func (s *ssh) run(ctx context.Context, script string, progress io.Writer) (string, error) {
	return output(s.command(ctx, script), progress)
}

func (s *ssh) copy(ctx context.Context, content io.Reader, to string) error {
	c := s.command(ctx, "umask 077; cat > "+quote(to))
	c.Stdin = content
	_, err := output(c, nil)
	return err
}

// ---- boat.dev ----

type boat struct {
	id    string
	fresh bool // we made it
}

func newBoat(ctx context.Context, o UpOptions) (*boat, error) {
	if _, err := exec.LookPath("boat"); err != nil {
		return nil, errors.New("the boat CLI is not installed; see https://docs.boat.dev, then run `boat onboard`")
	}
	if o.BoatID != "" {
		return &boat{id: o.BoatID}, nil
	}
	args := []string{"new", "--json"}
	if o.BoatType != "" {
		args = append(args, "--type", o.BoatType)
	}
	if o.NoAutoStop {
		args = append(args, "--no-auto-stop")
	}
	fmt.Fprintln(o.Out, "Asking boat.dev for one (1) computer...")
	out, err := output(exec.CommandContext(ctx, "boat", args...), nil)
	id, evErr := boatReady(out)
	if id == "" {
		return nil, errors.Join(errors.New("boat.dev did not provide a VM"), evErr, err)
	}
	fmt.Fprintf(o.Out, "Got %s\n", id)
	return &boat{id: id, fresh: true}, nil
}

// boatReady reads the JSON Lines that `boat new --json` prints.
func boatReady(out string) (id string, err error) {
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		var ev struct {
			Event, ID, Message string
			Error              json.RawMessage
		}
		if json.Unmarshal(sc.Bytes(), &ev) != nil {
			continue
		}
		switch ev.Event {
		case "ready":
			id = ev.ID
		case "error":
			err = fmt.Errorf("boat: %s", strings.TrimSpace(ev.Message+" "+string(ev.Error)))
		}
	}
	return id, err
}

func (b *boat) name() string { return b.id }

func (b *boat) tunnel(port int) string {
	return fmt.Sprintf("boat forward %s --remote %d --local %d", b.id, port, port)
}

func (b *boat) run(ctx context.Context, script string, progress io.Writer) (string, error) {
	args := []string{"exec", b.id, "--timeout", "0"}
	if progress != nil {
		args = append(args, "--stream")
	}
	return output(exec.CommandContext(ctx, "boat", append(args, script)...), progress)
}

// copy goes through a local file, because boat scp only takes those.
func (b *boat) copy(ctx context.Context, content io.Reader, to string) error {
	dir, err := os.MkdirTemp("", "s8k-up-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	local := filepath.Join(dir, filepath.Base(to))
	f, err := os.OpenFile(local, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, content)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	_, err = output(exec.CommandContext(ctx, "boat", "scp", local, b.id+":"+to), nil)
	return err
}

func (b *boat) expose(ctx context.Context, port int) (string, error) {
	out, err := output(exec.CommandContext(ctx, "boat", "host", b.id, strconv.Itoa(port), "--public"), nil)
	if err != nil {
		return "", err
	}
	for _, w := range strings.Fields(out) {
		if strings.HasPrefix(w, "https://") {
			return w, nil
		}
	}
	return fmt.Sprintf("https://%s-%d.on.boat.dev", b.id, port), nil
}

// ---- odds and ends ----

// output runs a command. Its stderr goes to the user when there is progress to
// show, and into the error otherwise.
func output(c *exec.Cmd, progress io.Writer) (string, error) {
	var out, errOut bytes.Buffer
	c.Stdout, c.Stderr = &out, &errOut
	if progress != nil {
		c.Stdout, c.Stderr = progress, progress
	}
	if err := c.Run(); err != nil {
		if msg := strings.TrimSpace(errOut.String()); msg != "" {
			return out.String(), fmt.Errorf("%w: %s", err, msg)
		}
		return out.String(), err
	}
	return out.String(), nil
}

// sudo runs a command as root, without asking for a password.
func sudo(cmd string) string {
	return fmt.Sprintf(`if [ "$(id -u)" = 0 ]; then %[1]s; else sudo -n %[1]s; fi`, cmd)
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func flag(on bool, f string) string {
	if on {
		return f
	}
	return ""
}

// fileName makes a name safe to use as one.
func fileName(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_.@", r) {
			return r
		}
		return '_'
	}, s)
}

func goarch(uname string) (string, error) {
	f := strings.Fields(uname)
	if len(f) != 2 || f[0] != "Linux" {
		return "", fmt.Errorf("s8k runs on Linux, and this is %q", strings.TrimSpace(uname))
	}
	switch f[1] {
	case "x86_64", "amd64":
		return "amd64", nil
	case "aarch64", "arm64":
		return "arm64", nil
	}
	return "", fmt.Errorf("no s8k for %s", f[1])
}

// findBinary finds an s8k that runs on the given kind of computer: the one we
// were told about, a sibling called s8k-linux-<arch>, or this one.
func findBinary(explicit, arch string) (string, error) {
	if explicit != "" {
		_, err := os.Stat(explicit)
		return explicit, err
	}
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	if runtime.GOOS == "linux" && runtime.GOARCH == arch {
		return self, nil
	}
	want := "s8k-linux-" + arch
	for _, dir := range []string{filepath.Dir(self), "."} {
		if p := filepath.Join(dir, want); isFile(p) {
			return p, nil
		}
	}
	return "", fmt.Errorf("this s8k is for %s/%s and the computer is linux/%s; build that one and try again (or pass --binary):\n  CGO_ENABLED=0 GOOS=linux GOARCH=%s go build -o %s ./cmd/s8k",
		runtime.GOOS, runtime.GOARCH, arch, arch, want)
}

func isFile(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.Mode().IsRegular()
}

func gzipped(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var buf bytes.Buffer
	w, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if _, err := io.Copy(w, f); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// expandFiles checks the manifests and lists the contents of directories, as
// kubectl would.
func expandFiles(in []string) ([]string, error) {
	var out []string
	for _, f := range in {
		if f == "-" {
			out = append(out, f)
			continue
		}
		fi, err := os.Stat(f)
		if err != nil {
			return nil, err
		}
		if !fi.IsDir() {
			out = append(out, f)
			continue
		}
		entries, err := os.ReadDir(f)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if !e.IsDir() && slices.Contains([]string{".yaml", ".yml", ".json", ".lmay"}, filepath.Ext(e.Name())) {
				out = append(out, filepath.Join(f, e.Name()))
			}
		}
	}
	return out, nil
}

func stateDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(home, ".s8k")
	return dir, os.MkdirAll(dir, 0o700)
}

func writePrivate(path string, b []byte) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}
