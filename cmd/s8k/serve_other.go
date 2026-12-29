//go:build !linux

package main

import (
	"errors"
	"runtime"

	"github.com/spf13/cobra"
)

func serveCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the cluster (Linux only)",
		RunE: func(*cobra.Command, []string) error {
			return errors.New("the one computer has to run Linux, and this one runs " + runtime.GOOS + "; try `s8k up`")
		},
	}
}
