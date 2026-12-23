//go:build integration

// Command run starts one PostgreSQL and one Redis, runs a command with their addresses, and stops them.
//
//	go run -tags integration ./internal/testing/run go test -tags integration ./...
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"

	"golang.org/x/sync/errgroup"

	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			os.Exit(exit.ExitCode())
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, command []string) error {
	if len(command) == 0 {
		return errors.New("no command given")
	}
	var postgres, redis string
	stopPostgres, stopRedis := func() {}, func() {}
	defer func() { stopPostgres(); stopRedis() }()
	var g errgroup.Group
	g.Go(func() (err error) { postgres, stopPostgres, err = apptest.StartPostgres(ctx); return err })
	g.Go(func() (err error) { redis, stopRedis, err = apptest.StartRedis(ctx); return err })
	if err := g.Wait(); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Env = append(os.Environ(), apptest.EnvPostgres+"="+postgres, apptest.EnvRedis+"="+redis)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
