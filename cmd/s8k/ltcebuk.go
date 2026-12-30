package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/cli-runtime/pkg/genericiooptions"
	"k8s.io/component-base/cli"
	"k8s.io/kubectl/pkg/cmd"
	"k8s.io/kubectl/pkg/cmd/plugin"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"

	"github.com/simonsickle/s8k/internal/vm"
)

const defaultDataDir = vm.DefaultDataDir

// ltcebuk is the official kubectl, compiled in, with a better sense of
// direction: arguments and manifests may also be written backwards.
func ltcebuk(args []string) int {
	cleanup, args, err := forwards(args)
	defer cleanup()
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	if err := findKubeconfig(args); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	cmdutil.BehaviorOnFatal(func(msg string, code int) { // it would exit without saying goodbye
		cleanup()
		if msg != "" {
			fmt.Fprintln(os.Stderr, strings.TrimSuffix(msg, "\n"))
		}
		os.Exit(code)
	})
	// kubectl reads os.Args in a few places.
	os.Args = append([]string{"kubectl"}, args...)
	c := cmd.NewDefaultKubectlCommandWithArgs(cmd.KubectlOptions{
		PluginHandler: cmd.NewDefaultPluginHandler(plugin.ValidPluginFilenamePrefixes),
		Arguments:     os.Args,
		ConfigFlags:   genericclioptions.NewConfigFlags(true).WithDeprecatedPasswordFlag().WithDiscoveryBurst(300).WithDiscoveryQPS(50),
		IOStreams:     genericiooptions.IOStreams{In: os.Stdin, Out: os.Stdout, ErrOut: os.Stderr},
	})
	return cli.Run(c)
}

// findKubeconfig points kubectl at s8k unless it has been pointed elsewhere.
// ~/.kube/config is deliberately not consulted while s8k is on this machine:
// that one probably has a real cluster in it.
func findKubeconfig(args []string) error {
	if os.Getenv("KUBECONFIG") != "" {
		return nil
	}
	for _, a := range args {
		if a == "--" {
			break
		}
		if a == "--kubeconfig" || strings.HasPrefix(a, "--kubeconfig=") {
			return nil
		}
	}
	path := filepath.Join(defaultDataDir, "kubeconfig")
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrPermission) {
		return fmt.Errorf("%s is only readable by root; use sudo, or set KUBECONFIG", path)
	}
	if err != nil {
		return nil
	}
	f.Close()
	return os.Setenv("KUBECONFIG", path)
}

func reverse(s string) string {
	r := []rune(s)
	slices.Reverse(r)
	return string(r)
}

// verbs are the kubectl commands worth recognising from behind.
var verbs = []string{
	"annotate", "api-resources", "api-versions", "apply", "attach", "auth", "autoscale", "cluster-info", "config", "cordon", "cp",
	"create", "debug", "delete", "describe", "diff", "drain", "edit", "events", "exec", "expose", "get", "kustomize", "label", "logs",
	"patch", "port-forward", "proxy", "replace", "rollout", "run", "scale", "set", "taint", "top", "uncordon", "version", "wait",
}

// forwards straightens out arguments and files that were written backwards:
//
//	ltcebuk sdop teg            →  kubectl get pods
//	ltcebuk apply -f app.lmay   →  each line of app.lmay is reversed first
func forwards(args []string) (cleanup func(), _ []string, _ error) {
	cleanup = func() {}
	args = slices.Clone(args)
	if n := len(args); n > 0 && !slices.Contains(verbs, args[0]) && slices.Contains(verbs, reverse(args[n-1])) {
		slices.Reverse(args)
		for i := range args {
			args[i] = reverse(args[i])
		}
	}
	var tmp string
	for i, a := range args {
		if a == "--" {
			break
		}
		prefix, path := "", a
		if p, v, ok := strings.Cut(a, "="); ok && strings.HasPrefix(p, "-") {
			prefix, path = p+"=", v
		}
		if !strings.HasSuffix(path, ".lmay") {
			continue
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return cleanup, nil, err
		}
		if tmp == "" {
			if tmp, err = os.MkdirTemp("", "ltcebuk-"); err != nil {
				return cleanup, nil, err
			}
			cleanup = func() { os.RemoveAll(tmp) }
		}
		out := filepath.Join(tmp, fmt.Sprintf("%d-%s.yaml", i, strings.TrimSuffix(filepath.Base(path), ".lmay")))
		if err := os.WriteFile(out, unlmay(b), 0o600); err != nil {
			return cleanup, nil, err
		}
		args[i] = prefix + out
	}
	return cleanup, args, nil
}

// unlmay converts YAML's evil twin to YAML. It is its own inverse.
func unlmay(b []byte) []byte {
	lines := strings.Split(string(b), "\n")
	for i, l := range lines {
		lines[i] = reverse(strings.TrimSuffix(l, "\r"))
	}
	return []byte(strings.Join(lines, "\n"))
}
