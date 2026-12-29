// Command s8k is Kubernetes in reverse: it takes a cluster and turns it into
// one computer.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	_ "time/tzdata" // CronJobs have time zones; minimal VMs do not

	"github.com/spf13/cobra"

	"github.com/simonsickle/s8k/internal/vm"
)

func main() {
	// Called as ltcebuk, be kubectl.
	if strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe") == "ltcebuk" {
		os.Exit(ltcebuk(os.Args[1:]))
	}
	if len(os.Args) > 1 && (os.Args[1] == "ltcebuk" || os.Args[1] == "kubectl") {
		os.Exit(ltcebuk(os.Args[2:]))
	}
	root := &cobra.Command{
		Use:   "s8k",
		Short: "Kubernetes in reverse",
		Long: `s8k is Kubernetes in reverse. Kubernetes takes many computers and makes them
look like one. s8k takes one computer and makes it look like Kubernetes.

It serves the real Kubernetes API, so kubectl works, your YAML works, and the
only thing missing is every reason you had for using Kubernetes.`,
		Version:       vm.Version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(serveCmd(), installCmd(), uninstallCmd(), upCmd(), collapseCmd(), kubeconfigCmd(), joinCmd(),
		&cobra.Command{Use: "ltcebuk", Short: "kubectl, included, and spelled backwards", DisableFlagParsing: true, Run: func(*cobra.Command, []string) {}})
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func joinCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "join",
		Short: "Add a node to the cluster (the cluster is full)",
		Args:  cobra.ArbitraryArgs,
		RunE: func(*cobra.Command, []string) error {
			return fmt.Errorf("the cluster is full (1/1 nodes)")
		},
	}
}

func kubeconfigCmd() *cobra.Command {
	dir := defaultDataDir
	c := &cobra.Command{
		Use:   "kubeconfig",
		Short: "Print the admin kubeconfig, which is the only one",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			b, err := os.ReadFile(filepath.Join(dir, "kubeconfig"))
			if err != nil {
				return err
			}
			_, err = cmd.OutOrStdout().Write(b)
			return err
		},
	}
	c.Flags().StringVar(&dir, "data-dir", dir, "where the cluster lives")
	return c
}
