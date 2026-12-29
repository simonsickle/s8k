// Package ship puts s8k on computers: this one, or one you rent.
package ship

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

const (
	binPath   = "/usr/local/bin/s8k"
	aliasPath = "/usr/local/bin/ltcebuk"
	unitPath  = "/etc/systemd/system/s8k.service"
	unitName  = "s8k.service"
)

const unit = `[Unit]
Description=s8k: Kubernetes in reverse
Documentation=https://github.com/simonsickle/s8k
After=network-online.target docker.service
# Wants, not Requires: when Docker restarts, s8k waits for it.
Wants=network-online.target docker.service

[Service]
ExecStart=%s
Restart=always
RestartSec=2
# Pods are Docker's children, not ours. Restarting s8k does not restart them.
KillMode=process
LimitNOFILE=1048576
# There is one of these.
OOMScoreAdjust=-999

[Install]
WantedBy=multi-user.target
`

// InstallOptions configures Install.
type InstallOptions struct {
	DataDir       string
	ServeArgs     []string // extra flags for s8k serve
	InstallDocker bool
	Out           io.Writer
}

// Install makes s8k a systemd service on this computer. Running it again
// upgrades the binary and leaves the cluster alone.
func Install(ctx context.Context, o InstallOptions) error {
	if err := systemdRoot(); err != nil {
		return err
	}
	if err := ensureDocker(ctx, o); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if self, err = filepath.EvalSymlinks(self); err != nil {
		return err
	}
	if self != binPath {
		if err := installFile(self, binPath); err != nil {
			return err
		}
		fmt.Fprintln(o.Out, "Installed", binPath)
	}
	if fi, err := os.Lstat(aliasPath); errors.Is(err, fs.ErrNotExist) {
		if err := os.Symlink(binPath, aliasPath); err != nil {
			return err
		}
	} else if err == nil && fi.Mode()&fs.ModeSymlink == 0 {
		fmt.Fprintf(o.Out, "%s is something else already; left alone\n", aliasPath)
	}

	var cmd []string
	for _, a := range append([]string{binPath, "serve", "--data-dir", o.DataDir}, o.ServeArgs...) {
		cmd = append(cmd, unitQuote(a))
	}
	if err := os.WriteFile(unitPath, fmt.Appendf(nil, unit, strings.Join(cmd, " ")), 0o644); err != nil {
		return err
	}
	for _, args := range [][]string{{"daemon-reload"}, {"enable", unitName}, {"restart", unitName}} {
		if err := run(ctx, "systemctl", args...); err != nil {
			return err
		}
	}
	fmt.Fprintln(o.Out, "Started", unitName)

	// Ready means it can answer a question about its one node.
	deadline := time.Now().Add(90 * time.Second)
	for {
		c := exec.CommandContext(ctx, binPath, "ltcebuk", "--kubeconfig", filepath.Join(o.DataDir, "kubeconfig"),
			"wait", "--for=condition=Ready", "node", "--all", "--timeout=5s")
		if c.Run() == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			logs, _ := exec.CommandContext(ctx, "journalctl", "-u", unitName, "-n", "20", "--no-pager", "-o", "cat").Output()
			return fmt.Errorf("the cluster did not become ready; its last words were:\n%s", logs)
		}
		time.Sleep(time.Second)
	}
	fmt.Fprintln(o.Out, "The cluster is ready. All 1 of 1 nodes are up. Try: sudo ltcebuk get nodes")
	return nil
}

// UninstallOptions configures Uninstall.
type UninstallOptions struct {
	DataDir string
	Purge   bool // delete the data directory too
	Out     io.Writer
}

// Uninstall removes s8k and everything it was running.
func Uninstall(ctx context.Context, o UninstallOptions) error {
	if err := systemdRoot(); err != nil {
		return err
	}
	if _, err := os.Stat(unitPath); err == nil {
		if err := run(ctx, "systemctl", "disable", "--now", unitName); err != nil {
			return err
		}
	}
	if ids, err := exec.CommandContext(ctx, "docker", "ps", "-aq", "--filter", "label=s8k.dev/instance="+o.DataDir).Output(); err != nil {
		fmt.Fprintln(o.Out, "Could not ask Docker for the pods; they may still be there:", err)
	} else if f := strings.Fields(string(ids)); len(f) > 0 {
		if err := run(ctx, "docker", append([]string{"rm", "-f", "-v"}, f...)...); err != nil {
			return err
		}
		fmt.Fprintf(o.Out, "Removed %d containers\n", len(f))
	}
	exec.CommandContext(ctx, "docker", "network", "rm", "s8k").Run() // it may not exist
	for _, p := range []string{unitPath, aliasPath, binPath} {
		if p == aliasPath {
			if to, _ := os.Readlink(p); to != binPath {
				continue
			}
		}
		if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	if err := run(ctx, "systemctl", "daemon-reload"); err != nil {
		return err
	}
	if !o.Purge {
		fmt.Fprintf(o.Out, "s8k is gone. The cluster's state and volumes are still in %s; use --purge to delete them too.\n", o.DataDir)
		return nil
	}
	if _, err := os.Stat(filepath.Join(o.DataDir, "kubeconfig")); err != nil {
		return fmt.Errorf("%s does not look like an s8k data directory, so it was not deleted", o.DataDir)
	}
	// Pods may have left tmpfs mounts behind.
	if err := unmountUnder(ctx, o.DataDir); err != nil {
		return fmt.Errorf("something is still mounted in %s, so it was not deleted: %w", o.DataDir, err)
	}
	// The directory itself may be a disk of its own; empty is good enough.
	if err := os.RemoveAll(o.DataDir); err != nil && !errors.Is(err, syscall.EBUSY) {
		return err
	}
	fmt.Fprintln(o.Out, "s8k is gone, and so is everything it knew.")
	return nil
}

func systemdRoot() error {
	if runtime.GOOS != "linux" {
		return fmt.Errorf("the one computer has to run Linux, and this one runs %s; try `s8k up`", runtime.GOOS)
	}
	if os.Geteuid() != 0 {
		return errors.New("this needs root; use sudo")
	}
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		return errors.New("this computer is not running systemd; run `s8k serve` yourself, under whatever keeps things running here")
	}
	return nil
}

func ensureDocker(ctx context.Context, o InstallOptions) error {
	if _, err := exec.LookPath("docker"); err != nil {
		if !o.InstallDocker {
			return errors.New("Docker is not installed; install it, or pass --install-docker to run the script from https://get.docker.com as root")
		}
		fmt.Fprintln(o.Out, "Installing Docker from get.docker.com...")
		if err := run(ctx, "sh", "-c", "set -e; f=$(mktemp); trap 'rm -f \"$f\"' EXIT; curl -fsSL https://get.docker.com -o \"$f\"; sh \"$f\""); err != nil {
			return err
		}
	}
	if exec.CommandContext(ctx, "docker", "info").Run() == nil {
		return nil
	}
	if err := run(ctx, "systemctl", "enable", "--now", "docker"); err != nil {
		return fmt.Errorf("Docker is installed but not running: %w", err)
	}
	return nil
}

// installFile copies an executable into place in one step, so that a running
// copy can be replaced.
func installFile(from, to string) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp, err := os.CreateTemp(filepath.Dir(to), ".s8k-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = io.Copy(tmp, in)
	err = errors.Join(err, tmp.Chmod(0o755), tmp.Close())
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), to)
}

// unitQuote quotes one argument for ExecStart=.
func unitQuote(s string) string {
	s = strings.NewReplacer(`%`, `%%`, `$`, `$$`).Replace(s)
	if s != "" && !strings.ContainsAny(s, " \t\n\"'\\;") {
		return s
	}
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s) + `"`
}

func unmountUnder(ctx context.Context, dir string) error {
	b, err := os.ReadFile("/proc/self/mounts")
	if err != nil {
		return err
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		f := strings.Fields(lines[i])
		if len(f) > 1 && strings.HasPrefix(f[1], filepath.Clean(dir)+"/") {
			if err := run(ctx, "umount", f[1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// run runs a command, and complains with its own words if it fails.
func run(ctx context.Context, name string, args ...string) error {
	var out bytes.Buffer
	c := exec.CommandContext(ctx, name, args...)
	c.Stdout, c.Stderr = &out, &out
	if err := c.Run(); err != nil {
		return fmt.Errorf("%s: %w\n%s", name+" "+args[0], err, strings.TrimSpace(out.String()))
	}
	return nil
}
