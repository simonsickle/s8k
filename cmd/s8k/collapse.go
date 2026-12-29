package main

import (
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/simonsickle/s8k/internal/collapse"
)

func collapseCmd() *cobra.Command {
	var kubeconfig, contextName, out string
	var opt collapse.Options
	c := &cobra.Command{
		Use:   "collapse",
		Short: "Turn a whole cluster into YAML for one computer",
		Long: `collapse reads a running Kubernetes cluster and writes out what is left of it
once the redundancy is gone. The source cluster is only read, never changed.

  s8k collapse --context production -o production.yaml
  s8k up --boat -f production.yaml

Persistent volume CONTENTS are not copied, only the claims.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			rules := clientcmd.NewDefaultClientConfigLoadingRules()
			rules.ExplicitPath = kubeconfig
			loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: contextName})
			cfg, err := loader.ClientConfig()
			if err != nil {
				return err
			}
			cfg.QPS, cfg.Burst = 50, 100
			cfg.WarningHandler = rest.NoWarnings{}
			dyn, err := dynamic.NewForConfig(cfg)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "Reading %s (nothing there will be changed)...\n\n", cfg.Host)
			res, err := collapse.Run(cmd.Context(), dyn, opt)
			if err != nil {
				return err
			}
			var w io.Writer = os.Stdout
			if out != "" && out != "-" {
				f, err := os.OpenFile(out, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) // there are Secrets in it
				if err != nil {
					return err
				}
				defer f.Close()
				w = f
			}
			if err := res.YAML(w); err != nil {
				return err
			}
			res.Report(os.Stderr)
			if out != "" && out != "-" {
				fmt.Fprintf(os.Stderr, "\nWrote %d objects to %s. Next:\n  s8k up --boat -f %s\n", len(res.Objects), out, out)
			}
			return nil
		},
	}
	f := c.Flags()
	f.StringVar(&kubeconfig, "kubeconfig", "", "path to the kubeconfig of the cluster to collapse")
	f.StringVar(&contextName, "context", "", "context of the cluster to collapse (default: the current one)")
	f.StringVarP(&out, "output", "o", "-", "file to write, or - for stdout")
	f.StringSliceVarP(&opt.Namespaces, "namespace", "n", nil, "only these namespaces (default: all but the system ones)")
	f.BoolVar(&opt.SkipSecrets, "skip-secrets", false, "leave Secrets out")
	return c
}
