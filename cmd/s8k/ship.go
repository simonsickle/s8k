package main

import (
	"errors"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/simonsickle/s8k/internal/ship"
)

func installCmd() *cobra.Command {
	o := ship.InstallOptions{DataDir: defaultDataDir, Out: os.Stdout}
	c := &cobra.Command{
		Use:   "install [-- flags for s8k serve]",
		Short: "Make this computer a cluster, and keep it one (systemd)",
		Long: `install copies s8k to /usr/local/bin, along with ltcebuk, and runs it as a
systemd service. Running it again upgrades s8k; your pods will not notice.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.ArgsLenAtDash() != 0 && len(args) > 0 {
				return errors.New("put flags for s8k serve after --")
			}
			o.ServeArgs = args
			return ship.Install(cmd.Context(), o)
		},
	}
	c.Flags().StringVar(&o.DataDir, "data-dir", o.DataDir, "where the cluster lives")
	c.Flags().BoolVar(&o.InstallDocker, "install-docker", false, "if Docker is missing, run the script from https://get.docker.com as root")
	return c
}

func uninstallCmd() *cobra.Command {
	o := ship.UninstallOptions{DataDir: defaultDataDir, Out: os.Stdout}
	c := &cobra.Command{
		Use:   "uninstall",
		Short: "Remove s8k and every pod it runs from this computer",
		Args:  cobra.NoArgs,
		RunE:  func(cmd *cobra.Command, _ []string) error { return ship.Uninstall(cmd.Context(), o) },
	}
	c.Flags().StringVar(&o.DataDir, "data-dir", o.DataDir, "where the cluster lives")
	c.Flags().BoolVar(&o.Purge, "purge", false, "also delete the cluster's state and ALL VOLUME DATA")
	return c
}

func upCmd() *cobra.Command {
	o := ship.UpOptions{Out: os.Stderr, In: os.Stdin}
	c := &cobra.Command{
		Use:   "up (--boat | --ssh user@host) [-f manifests]",
		Short: "Turn some other computer into a cluster",
		Long: `up installs s8k on another computer and, optionally, applies manifests there.

  s8k up --boat -f production.yaml          # a new VM from boat.dev
  s8k up --boat --id my-vm -f app.yaml      # one you already have there
  s8k up --ssh root@203.0.113.7             # any Linux VM with systemd

The computer needs Docker (boat.dev's have it; elsewhere, --install-docker) and
root, or sudo that does not ask for a password.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			o.Boat = o.Boat || o.BoatID != ""
			if o.Boat == (o.SSH != "") {
				return errors.New("pick one computer: --boat or --ssh user@host (there is only ever one)")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			return ship.Up(ctx, o)
		},
	}
	f := c.Flags()
	f.StringVar(&o.SSH, "ssh", "", "the computer, as ssh knows it")
	f.BoolVar(&o.Boat, "boat", false, "a VM from boat.dev, using the boat CLI")
	f.StringVar(&o.BoatID, "id", "", "use this existing boat.dev VM instead of a new one")
	f.StringVar(&o.BoatType, "type", "", "boat.dev VM type: small, default, large, xlarge")
	f.BoolVar(&o.NoAutoStop, "no-auto-stop", false, "ask boat.dev not to stop the VM by itself")
	f.IntVar(&o.Expose, "expose", 0, "make this port PUBLIC at an https://...on.boat.dev address: 80 for Ingress, or the port of a LoadBalancer Service")
	f.StringSliceVarP(&o.Files, "filename", "f", nil, "manifests to apply: files, directories, or - for stdin")
	f.StringVar(&o.Binary, "binary", "", "the Linux s8k binary to send (default: this one, or s8k-linux-<arch> next to it)")
	f.BoolVar(&o.InstallDocker, "install-docker", false, "if Docker is missing there, run the script from https://get.docker.com as root")
	return c
}
