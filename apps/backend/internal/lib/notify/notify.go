// Package notify tells API processes that a run has new events. A hint can be lost at any time: streams
// also look for new events themselves, so a lost hint only costs a short delay.
package notify

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	channel        = "agentplatform:events"
	buffer         = 1024
	publishTimeout = time.Second
)

// Publisher sends hints in the background, so that a slow Redis never delays a run.
type Publisher struct {
	redis *redis.Client
	queue chan uuid.UUID
}

func NewPublisher(client *redis.Client) *Publisher {
	return &Publisher{redis: client, queue: make(chan uuid.UUID, buffer)}
}

// Notify never blocks. It drops the hint when too many are waiting.
func (p *Publisher) Notify(id uuid.UUID) {
	select {
	case p.queue <- id:
	default:
	}
}

// Run sends hints until ctx is cancelled.
func (p *Publisher) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case id := <-p.queue:
			sendCtx, cancel := context.WithTimeout(ctx, publishTimeout)
			_ = p.redis.Publish(sendCtx, channel, id.String()).Err() // see the package comment
			cancel()
		}
	}
}

// Hub passes hints on to the streams that are open in this process.
type Hub struct {
	redis *redis.Client
	mu    sync.Mutex
	subs  map[uuid.UUID]map[chan struct{}]struct{}
}

func NewHub(client *redis.Client) *Hub {
	return &Hub{redis: client, subs: make(map[uuid.UUID]map[chan struct{}]struct{})}
}

// Run receives hints until ctx is cancelled. The client reconnects by itself when Redis comes back.
func (h *Hub) Run(ctx context.Context) error {
	sub := h.redis.Subscribe(ctx, channel)
	defer func() { _ = sub.Close() }()
	messages := sub.Channel(redis.WithChannelSize(buffer))
	for {
		select {
		case <-ctx.Done():
			return nil
		case m, ok := <-messages:
			if !ok {
				return nil
			}
			if id, err := uuid.Parse(m.Payload); err == nil {
				h.wake(id)
			}
		}
	}
}

func (h *Hub) wake(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.subs[id] {
		select {
		case c <- struct{}{}:
		default: // it is already going to look
		}
	}
}

// Subscribe returns a channel that receives a value when the run may have new events. Call stop at the end.
func (h *Hub) Subscribe(id uuid.UUID) (wake <-chan struct{}, stop func()) {
	c := make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[id] == nil {
		h.subs[id] = make(map[chan struct{}]struct{})
	}
	h.subs[id][c] = struct{}{}
	return c, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs[id], c)
		if len(h.subs[id]) == 0 {
			delete(h.subs, id)
		}
	}
}
