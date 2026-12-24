package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/config"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/errs"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/lib/notify"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/middleware"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/model"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/repository"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/server"
	"github.com/harizibamv/ai-agent-execution-platform/apps/backend/internal/service"
)

const (
	headerLastEventID = "Last-Event-ID"
	eventsPerRead     = 100
)

// StreamHandler sends a run's events as they happen, using server-sent events.
type StreamHandler struct {
	executions  *service.ExecutionService
	hub         *notify.Hub
	cfg         config.StreamConfig
	readTimeout time.Duration
	open        atomic.Int64
	gauge       prometheus.Gauge
}

func NewStreamHandler(
	executions *service.ExecutionService, hub *notify.Hub, cfg config.StreamConfig, readTimeout time.Duration, gauge prometheus.Gauge,
) *StreamHandler {
	return &StreamHandler{executions: executions, hub: hub, cfg: cfg, readTimeout: readTimeout, gauge: gauge}
}

// Events streams until the run has ended, the client leaves, the process stops, or the stream gets too old.
// A client continues where it was by sending the number of the last event it received.
func (h *StreamHandler) Events(c echo.Context) error {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		return errs.BadRequest("Validation failed", errs.FieldError{Field: "id", Error: "must be a valid UUID"})
	}
	var after int64
	if last := c.Request().Header.Get(headerLastEventID); last != "" {
		if after, err = strconv.ParseInt(last, 10, 64); err != nil || after < 0 {
			return errs.BadRequest("Validation failed", errs.FieldError{Field: headerLastEventID, Error: "must be the number of an event"})
		}
	}
	defer h.open.Add(-1)
	if h.open.Add(1) > int64(h.cfg.MaxOpen) {
		c.Response().Header().Set(echo.HeaderRetryAfter, "5")
		return errs.New(http.StatusServiceUnavailable, "Too many open streams. Try again later")
	}

	wake, unsubscribe := h.hub.Subscribe(id) // before the first read, so that no hint is missed
	defer unsubscribe()
	ctx, cancel := context.WithTimeout(c.Request().Context(), h.cfg.MaxDuration)
	defer cancel()
	page, err := h.read(ctx, c, id, after)
	if err != nil {
		return err
	}
	if page.State.Terminal() && len(page.Events) == 0 {
		return c.NoContent(http.StatusNoContent) // tells EventSource clients not to connect again
	}

	h.gauge.Inc()
	defer h.gauge.Dec()
	s := stream{c: c, id: id, rc: http.NewResponseController(c.Response()), timeout: h.cfg.WriteTimeout}
	if err = s.start(); err != nil {
		return nil // the client is gone, and there is nobody to tell
	}
	return h.follow(ctx, &s, page, after, wake)
}

func (h *StreamHandler) read(ctx context.Context, c echo.Context, id uuid.UUID, after int64) (*repository.EventPage, error) {
	ctx, cancel := context.WithTimeout(ctx, h.readTimeout)
	defer cancel()
	return h.executions.Events(ctx, middleware.Identity(c), id, after, eventsPerRead)
}

func (h *StreamHandler) follow(ctx context.Context, s *stream, page *repository.EventPage, after int64, wake <-chan struct{}) error {
	poll, heartbeat := time.NewTicker(h.cfg.PollInterval), time.NewTicker(h.cfg.Heartbeat)
	defer poll.Stop()
	defer heartbeat.Stop()
	for {
		if page != nil && len(page.Events) > 0 {
			if s.events(page.Events) != nil {
				return nil // the client is gone or reads too slowly; it can continue later
			}
			after = page.Events[len(page.Events)-1].Seq
		}
		if page != nil && page.State.Terminal() && len(page.Events) < eventsPerRead {
			return nil
		}
		if page == nil || len(page.Events) < eventsPerRead {
			select {
			case <-ctx.Done():
				return nil
			case <-server.Stopping(ctx):
				return nil // the client continues at another process
			case <-heartbeat.C:
				if s.write([]byte(": still here\n\n")) != nil {
					return nil
				}
			case <-wake:
			case <-poll.C:
			}
		}
		var err error
		if page, err = h.read(ctx, s.c, s.id, after); err != nil && ctx.Err() == nil {
			// The database may be back at the next look. The client does not need to know.
			middleware.Logger(s.c).Warn().Err(err).Msg("could not read events for a stream")
		}
	}
}

type stream struct {
	c       echo.Context
	id      uuid.UUID
	rc      *http.ResponseController
	timeout time.Duration
}

func (s *stream) start() error {
	h := s.c.Response().Header()
	h.Set(echo.HeaderContentType, "text/event-stream")
	h.Set(echo.HeaderCacheControl, "no-store")
	h.Set("X-Accel-Buffering", "no") // proxies must not hold events back
	s.c.Response().WriteHeader(http.StatusOK)
	return s.write([]byte("retry: 1000\n\n"))
}

// write gives every write its own deadline, instead of the server's limit for the whole response.
func (s *stream) write(data []byte) error {
	if err := s.rc.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}
	if _, err := s.c.Response().Write(data); err != nil {
		return fmt.Errorf("write to stream: %w", err)
	}
	return s.rc.Flush()
}

type eventMessage struct {
	ExecutionID uuid.UUID `json:"execution_id"`
	model.Event
}

func (s *stream) events(list []model.Event) error {
	var b bytes.Buffer
	for _, e := range list {
		data, err := json.Marshal(eventMessage{ExecutionID: s.id, Event: e})
		if err != nil {
			return fmt.Errorf("encode event: %w", err)
		}
		fmt.Fprintf(&b, "id: %d\nevent: %s\ndata: %s\n\n", e.Seq, e.Type, data)
	}
	return s.write(b.Bytes())
}
