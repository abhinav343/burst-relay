// Package watch follows the stored alerts, for the gRPC stream and the web page.
package watch

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/store"
)

// Hub passes the word that something new was stored to everyone waiting.
type Hub struct {
	mu   sync.Mutex
	subs map[chan struct{}]struct{}
}

// Join returns a channel that gets a value after each piece of news, and a
// function to leave. News that comes while an earlier one is unread is merged.
func (h *Hub) Join() (<-chan struct{}, func()) {
	c := make(chan struct{}, 1)
	h.mu.Lock()
	if h.subs == nil {
		h.subs = map[chan struct{}]struct{}{}
	}
	h.subs[c] = struct{}{}
	h.mu.Unlock()
	return c, func() { h.mu.Lock(); delete(h.subs, c); h.mu.Unlock() }
}

// Tell wakes everyone.
func (h *Hub) Tell() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.subs {
		select {
		case c <- struct{}{}:
		default:
		}
	}
}

// Run listens to PostgreSQL and passes the news on until the context ends.
func (h *Hub) Run(ctx context.Context, s *store.Store, log *slog.Logger) error {
	for {
		err := s.Listen(ctx, h.Tell)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warn("lost the line that announces new alerts; will try again", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Item is one step of a stream. Notice is nil when the step only says how far
// the stream has looked.
type Item struct {
	Seq      int64
	Notice   *store.Stored
	Followed bool
}

const page = 200

// Follow calls send for each alert after a number that the filter wants, in
// order, first the stored ones and then new ones as they come. Whenever it has
// caught up, and at least every idle interval, it sends an Item without a
// notice. It ends when the context does or when send fails.
//
// It reads from the database, not from memory, so a slow receiver only falls
// behind and never misses anything.
func Follow(ctx context.Context, s *store.Store, h *Hub, after int64, f filter.Filter, idle time.Duration, send func(Item) error) error {
	news, leave := h.Join()
	defer leave()
	tick := time.NewTicker(idle)
	defer tick.Stop()
	told := int64(-1)
	for {
		for {
			list, err := s.Notices(ctx, store.Query{After: after, OldestFirst: true, Limit: page})
			if err != nil {
				return err
			}
			for i := range list {
				n := &list[i]
				ok, followed, err := Wants(ctx, s, f, n)
				if err != nil {
					return err
				}
				if ok {
					if err := send(Item{Seq: n.Seq, Notice: n, Followed: followed}); err != nil {
						return err
					}
					told = n.Seq
				}
				after = n.Seq
			}
			if len(list) < page {
				break
			}
		}
		if told != after {
			if err := send(Item{Seq: after}); err != nil {
				return err
			}
			told = after
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-news:
		case <-tick.C:
			told = -1 // say that the stream is still open
		}
	}
}

// Wants decides about a stored alert as if at the moment it came in, so that
// reading the past gives the same answer every time. If the alert does not fit
// but an earlier one about the same event did, it is wanted all the same: a
// retraction has no position to filter on.
func Wants(ctx context.Context, s *store.Store, f filter.Filter, n *store.Stored) (ok, followed bool, err error) {
	if ok, _ := f.Match(&n.Notice, n.ReceivedAt); ok {
		return true, false, nil
	}
	if n.EventKey == "" {
		return false, false, nil
	}
	earlier, err := s.Notices(ctx, store.Query{EventKey: n.EventKey, Before: n.Seq, Limit: 500})
	if err != nil {
		return false, false, err
	}
	for i := range earlier {
		if ok, _ := f.Match(&earlier[i].Notice, earlier[i].ReceivedAt); ok {
			return true, true, nil
		}
	}
	return false, false, nil
}
