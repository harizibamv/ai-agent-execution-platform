package server

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

// The boilerplate closed the database while work was still running.
func TestRunReturnsOnlyAfterWorkHasDrained(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	finish := make(chan struct{})
	var drained atomic.Bool
	worker := func(ctx context.Context) error {
		<-ctx.Done()
		<-finish
		drained.Store(true)
		return nil
	}
	result := make(chan error, 1)
	go func() { result <- Run(ctx, time.Minute, worker) }()
	cancel()
	select {
	case <-result:
		t.Fatal("Run returned while a component was still working")
	case <-time.After(50 * time.Millisecond):
	}
	close(finish)
	require.NoError(t, <-result)
	assert.True(t, drained.Load())
}

func TestRunStopsEverythingWhenOneComponentFails(t *testing.T) {
	boom := errors.New("boom")
	err := Run(t.Context(), time.Minute,
		func(context.Context) error { return boom },
		func(ctx context.Context) error { <-ctx.Done(); return nil })
	require.ErrorIs(t, err, boom)
}

func TestRunGivesUpAfterTheDrainTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	block := make(chan struct{})
	defer close(block)
	err := Run(ctx, 10*time.Millisecond, func(context.Context) error { <-block; return nil })
	require.ErrorIs(t, err, ErrDrainTimeout)
}

func TestHTTPFinishesOpenRequestsOnShutdown(t *testing.T) {
	cfg := &config.ServerConfig{ReadTimeout: time.Minute, WriteTimeout: time.Minute, IdleTimeout: time.Minute, ShutdownTimeout: time.Minute}
	port := freePort(t)
	started, finish := make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-finish
		_, _ = io.WriteString(w, "done")
	})
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- HTTP(cfg, port, handler)(ctx) }()

	addr := (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}).String()
	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			return false
		}
		return conn.Close() == nil
	}, 5*time.Second, 5*time.Millisecond)

	body := make(chan string, 1)
	go func() {
		res, err := http.Get("http://" + addr)
		if err != nil {
			body <- err.Error()
			return
		}
		defer func() { _ = res.Body.Close() }()
		b, _ := io.ReadAll(res.Body)
		body <- string(b)
	}()
	<-started
	cancel()
	close(finish)
	assert.Equal(t, "done", <-body)
	require.NoError(t, <-stopped)
}
