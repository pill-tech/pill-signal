// pill-signal reads and sends Signal messages as a linked device.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/pill-tech/pill-signal/internal/cli"
)

var version = "0.1.0"

func main() {
	// Whatever is made is its owner's alone.
	syscall.Umask(0o077)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	code := cli.Run(ctx, version, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
