package main

import (
	"errors"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/simonsickle/s8k/internal/cluster"
)

func serveCmd() *cobra.Command {
	cfg := cluster.Defaults()
	var ha bool
	c := &cobra.Command{
		Use:   "serve",
		Short: "Run the cluster in this process, on this computer, forever",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if ha {
				return errors.New("no")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			return cluster.Run(ctx, cfg)
		},
	}
	f := c.Flags()
	f.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "where the cluster lives")
	f.StringVar(&cfg.Listen, "listen", cfg.Listen, "API server address; anyone who can reach it and has the token is root")
	f.StringVar(&cfg.PodCIDR, "pod-cidr", cfg.PodCIDR, "addresses for pods (used when the Docker network is first created)")
	f.StringVar(&cfg.ServiceCIDR, "service-cidr", cfg.ServiceCIDR, "addresses for services")
	f.IntVar(&cfg.HTTPPort, "ingress-http-port", cfg.HTTPPort, "where Ingress listens for HTTP, once there is an Ingress; 0 for nowhere")
	f.IntVar(&cfg.HTTPSPort, "ingress-https-port", cfg.HTTPSPort, "where Ingress listens for HTTPS; 0 for nowhere")
	f.StringVar(&cfg.PauseImage, "pause-image", cfg.PauseImage, "the image that does nothing in every pod")
	f.StringVar(&cfg.Network, "docker-network", cfg.Network, "name of the Docker network for pods")
	f.StringVar(&cfg.Bridge, "bridge", cfg.Bridge, "name of its bridge interface")
	f.BoolVar(&ha, "high-availability", false, "enable high availability")
	return c
}
