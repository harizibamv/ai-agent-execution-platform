// Package stack starts the whole platform in a Compose project of its own, for tests that break or load it.
package stack

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
)

// The addresses are set in deploy/test-stack.yml.
const (
	API      = "http://127.0.0.1:18061/api/v1"
	Fakes    = "http://127.0.0.1:18062"
	Postgres = "postgres://postgres:local-owner@127.0.0.1:18060/agentplatform?sslmode=disable"

	project = "ai-agent-execution-platform-test"
)

func Docker(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, out)
	}
	return string(out), nil
}

func Compose(ctx context.Context, args ...string) (string, error) {
	root, err := findRoot()
	if err != nil {
		return "", err
	}
	return Docker(ctx, append([]string{
		"compose", "-p", project, "-f", filepath.Join(root, "docker-compose.yml"), "-f", filepath.Join(root, "deploy", "test-stack.yml"),
	}, args...)...)
}

func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err = os.Stat(filepath.Join(dir, "docker-compose.yml")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("docker-compose.yml was not found in any parent directory")
		}
		dir = parent
	}
}

// Up builds the image and starts an empty platform without monitoring.
func Up(ctx context.Context) error {
	if err := Down(ctx); err != nil { // what an interrupted run left behind
		return err
	}
	_, err := Compose(ctx, "up", "-d", "--build", "postgres", "redis", "api", "worker", "scheduler", "fakes")
	return err
}

// Down removes the containers and data of this project only.
func Down(ctx context.Context) error {
	_, err := Compose(ctx, "down", "--volumes", "--timeout", "5")
	return err
}

func Container(service string, n int) string { return fmt.Sprintf("%s-%s-%d", project, service, n) }

// Issuer signs tokens that the stack's API accepts.
func Issuer() (*auth.LocalIssuer, error) {
	return auth.NewLocalIssuer(&config.Config{
		Primary: config.Primary{Env: "local"},
		Auth:    config.AuthConfig{Provider: "local", LocalSecret: "local-development-secret-not-for-production"},
	}, clock.System{})
}
