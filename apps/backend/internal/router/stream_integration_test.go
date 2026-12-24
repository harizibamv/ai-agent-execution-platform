//go:build integration

package router

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/auth"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/clock"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/idgen"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/notify"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/telemetry"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	apptest "github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/testing"
)

// streams is an API that runs in the real server, with its timeouts and shutdown.
type streams struct {
	*api
	metrics *telemetry.Metrics
	redis   *redis.Client
	stop    context.CancelFunc
	stopped chan error
}

func newStreams(t *testing.T, change func(*config.ServerConfig)) *streams {
	t.Helper()
	db, client := apptest.NewDB(t), apptest.NewRedis(t)
	cfg := *db.Config
	cfg.Server.Stream = config.StreamConfig{
		MaxOpen: 10, PollInterval: 20 * time.Millisecond, Heartbeat: time.Minute, WriteTimeout: time.Second, MaxDuration: time.Minute,
	}
	if change != nil {
		change(&cfg.Server)
	}
	issuer, err := auth.NewLocalIssuer(&cfg, clock.System{})
	require.NoError(t, err)
	log, metrics, hub := zerolog.Nop(), telemetry.NewMetrics(), notify.NewHub(client)
	s := &server.Server{Config: &cfg, Logger: &log, DB: db.App, Redis: client, Metrics: metrics}

	free, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", ":0")
	require.NoError(t, err)
	port := free.Addr().(*net.TCPAddr).Port
	require.NoError(t, free.Close())
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	stopped := make(chan error, 1)
	go func() {
		stopped <- server.Run(ctx, 10*time.Second, hub.Run, server.HTTP(&cfg.Server, port, NewAPI(s, hub, issuer, clock.System{}, idgen.V7{})))
	}()
	t.Cleanup(stop)
	url := "http://localhost:" + strconv.Itoa(port)
	require.Eventually(t, func() bool {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, url+"/healthz", http.NoBody)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		return res.Body.Close() == nil
	}, 5*time.Second, 10*time.Millisecond)
	return &streams{api: &api{t: t, db: db, url: url, issuer: issuer}, metrics: metrics, redis: client, stop: stop, stopped: stopped}
}

type message struct {
	id, event, data string
}

type client struct {
	t   *testing.T
	res *http.Response
	in  *bufio.Scanner
}

func (s *streams) open(who auth.Identity, id uuid.UUID, last string) *client {
	s.t.Helper()
	token, err := s.issuer.Issue(who, time.Hour)
	require.NoError(s.t, err)
	req, err := http.NewRequestWithContext(s.t.Context(), http.MethodGet, s.url+"/api/v1/executions/"+id.String()+"/events", http.NoBody)
	require.NoError(s.t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	if last != "" {
		req.Header.Set("Last-Event-ID", last)
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { _ = res.Body.Close() })
	return &client{t: s.t, res: res, in: bufio.NewScanner(res.Body)}
}

// next returns the next message, or false at the end of the stream.
func (c *client) next() (m message, ok bool) {
	c.t.Helper()
	for c.in.Scan() {
		key, value, _ := strings.Cut(c.in.Text(), ": ")
		switch key {
		case "id":
			m.id = value
		case "event":
			m.event = value
		case "data":
			m.data = value
		case "":
			if m.event != "" {
				return m, true
			}
		}
	}
	require.NoError(c.t, c.in.Err(), "the stream must end cleanly")
	return message{}, false
}

func (c *client) types(n int) (list []string) {
	c.t.Helper()
	for range n {
		m, ok := c.next()
		require.True(c.t, ok, "the stream ended after %v", list)
		list = append(list, m.event)
	}
	return list
}

func (s *streams) runs() *repository.RunRepository {
	return repository.NewRunRepository(s.db.App, clock.System{}, idgen.V7{})
}

func (s *streams) claim(e *model.Execution) *model.Run {
	s.t.Helper()
	run, err := s.runs().Claim(s.t.Context(), e.TenantID, e.ID, "worker", time.Minute)
	require.NoError(s.t, err)
	return run
}

func (s *streams) finish(run *model.Run) {
	s.t.Helper()
	require.NoError(s.t, s.runs().Commit(s.t.Context(), run,
		&model.Commit{State: model.StateCompleted, Step: &model.Step{Kind: "act"}, Result: json.RawMessage(`{}`)}, time.Minute))
}

func TestStreamSendsOldAndNewEventsUntilTheRunEnds(t *testing.T) {
	t.Parallel()
	s := newStreams(t, nil)
	e := apptest.Submit(t, s.db)
	c := s.open(alice, e.ID, "")
	assert.Equal(t, "text/event-stream", c.res.Header.Get("Content-Type"))
	first, ok := c.next()
	require.True(t, ok)
	assert.Equal(t, "1", first.id)
	assert.Equal(t, "execution.queued", first.event)
	var data map[string]any
	require.NoError(t, json.Unmarshal([]byte(first.data), &data))
	assert.Equal(t, e.ID.String(), data["execution_id"])
	assert.InDelta(t, 1, data["seq"], 0)
	assert.Contains(t, data, "at")

	run := s.claim(e)
	assert.Equal(t, []string{"execution.started"}, c.types(1))
	s.finish(run)
	assert.Equal(t, []string{"step.completed", "execution.completed"}, c.types(2))
	_, ok = c.next()
	assert.False(t, ok, "the stream ends with the run")

	again := s.open(alice, e.ID, "2")
	assert.Equal(t, []string{"step.completed", "execution.completed"}, again.types(2), "only what was missed")
	assert.Equal(t, http.StatusNoContent, s.open(alice, e.ID, "4").res.StatusCode, "nothing is left")
	assert.Zero(t, testutil.ToFloat64(s.metrics.OpenStreams))
}

// Events get their time from the process that writes them, and its clock may be behind.
func TestStreamSendsEventsFromASlowClock(t *testing.T) {
	t.Parallel()
	s := newStreams(t, nil)
	e := apptest.Submit(t, s.db)
	s.finish(s.claim(e))
	s.db.Exec(t, `UPDATE execution_events SET created_at = created_at - interval '1 minute' WHERE execution_id = $1 AND seq > 1`, e.ID)
	c := s.open(alice, e.ID, "")
	assert.Equal(t, []string{"execution.queued", "execution.started", "step.completed", "execution.completed"}, c.types(4))
}

func TestStreamEndsWhenOldEventsWereDeleted(t *testing.T) {
	t.Parallel()
	s := newStreams(t, nil)
	e := apptest.Submit(t, s.db)
	s.finish(s.claim(e))
	s.db.Exec(t, `DELETE FROM execution_events WHERE execution_id = $1`, e.ID)
	assert.Equal(t, http.StatusNoContent, s.open(alice, e.ID, "").res.StatusCode)
}

func TestStreamOutlivesTheServerTimeouts(t *testing.T) {
	t.Parallel()
	const limit = 200 * time.Millisecond
	s := newStreams(t, func(c *config.ServerConfig) {
		c.ReadTimeout, c.WriteTimeout, c.RequestTimeout, c.Stream.Heartbeat = limit, limit, limit, limit/4
	})
	e := apptest.Submit(t, s.db)
	c := s.open(alice, e.ID, "")
	c.types(1)
	for start := time.Now(); time.Since(start) < 5*limit; { // heartbeats arrive all the time
		require.True(t, c.in.Scan(), "the stream was cut off after %s", time.Since(start))
	}
	s.finish(s.claim(e))
	assert.Equal(t, []string{"execution.started", "step.completed", "execution.completed"}, c.types(3))
}

func TestR7_StreamsOfOthersLookNonexistent(t *testing.T) {
	t.Parallel()
	s := newStreams(t, nil)
	e := apptest.Submit(t, s.db)
	for name, who := range map[string]auth.Identity{"other tenant": bob, "other tenant's operator": operator, "other customer": amir} {
		assert.Equal(t, http.StatusNotFound, s.open(who, e.ID, "").res.StatusCode, name)
	}
	assert.Equal(t, http.StatusNotFound, s.open(alice, uuid.New(), "").res.StatusCode)
	assert.Equal(t, http.StatusOK, s.open(agentA, e.ID, "").res.StatusCode, "own tenant's staff")
	assert.Equal(t, http.StatusBadRequest, s.open(alice, e.ID, "-1").res.StatusCode)
}

func TestHintsWakeStreamsBeforeTheNextPoll(t *testing.T) {
	t.Parallel()
	s := newStreams(t, func(c *config.ServerConfig) { c.Stream.PollInterval = time.Hour })
	publisher := notify.NewPublisher(s.redis)
	go func() { _ = publisher.Run(t.Context()) }()
	e := apptest.Submit(t, s.db)
	c := s.open(alice, e.ID, "")
	c.types(1)
	require.Eventually(t, func() bool {
		n, err := s.redis.PubSubNumSub(t.Context(), "agentplatform:events").Result()
		return err == nil && n["agentplatform:events"] >= 1
	}, 5*time.Second, 10*time.Millisecond, "the API listens for hints")
	s.finish(s.claim(e))
	publisher.Notify(e.ID)
	assert.Equal(t, []string{"execution.started", "step.completed", "execution.completed"}, c.types(3))
}

func TestShutdownEndsOpenStreams(t *testing.T) {
	t.Parallel()
	s := newStreams(t, func(c *config.ServerConfig) { c.Stream.PollInterval = time.Hour })
	e := apptest.Submit(t, s.db)
	c := s.open(alice, e.ID, "")
	c.types(1)
	s.stop()
	_, ok := c.next()
	assert.False(t, ok)
	select {
	case err := <-s.stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the stream blocked the shutdown")
	}
}

func TestOpenStreamsAreLimited(t *testing.T) {
	t.Parallel()
	s := newStreams(t, func(c *config.ServerConfig) { c.Stream.MaxOpen = 1 })
	e := apptest.Submit(t, s.db)
	first := s.open(alice, e.ID, "")
	first.types(1)
	refused := s.open(alice, e.ID, "")
	assert.Equal(t, http.StatusServiceUnavailable, refused.res.StatusCode)
	assert.NotEmpty(t, refused.res.Header.Get("Retry-After"))
	require.NoError(t, first.res.Body.Close())
	require.Eventually(t, func() bool { return s.open(alice, e.ID, "").res.StatusCode == http.StatusOK }, 5*time.Second, 20*time.Millisecond)
}

func TestClientThatStopsReadingIsDisconnected(t *testing.T) {
	t.Parallel()
	s := newStreams(t, func(c *config.ServerConfig) { c.Stream.WriteTimeout = 200 * time.Millisecond })
	e := apptest.Submit(t, s.db)
	// 40 MB is more than the socket buffers hold.
	s.db.Exec(t, `INSERT INTO execution_events (tenant_id, execution_id, seq, type, data, created_at)
		SELECT $1, $2, n, 'step.completed', jsonb_build_object('x', repeat('x', 20000)), now() FROM generate_series(2, 2001) n`, e.TenantID, e.ID)
	s.db.Exec(t, `UPDATE executions SET last_event_seq = 2001 WHERE id = $1`, e.ID)
	c := s.open(alice, e.ID, "")
	assert.Equal(t, http.StatusOK, c.res.StatusCode)
	require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.OpenStreams) == 0 }, 20*time.Second, 50*time.Millisecond)
	for c.in.Scan() {
	}
	require.Error(t, c.in.Err(), "the stream was cut, not completed")
}
