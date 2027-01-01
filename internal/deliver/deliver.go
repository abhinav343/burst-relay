// Package deliver sends stored alerts to webhooks.
//
// Every subscription has its own sender, so one that is slow or down does not
// hold up the others.
package deliver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/abhinav343/burst-relay/internal/crash"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/trace"
)

// Waits are the pauses after each failed try. The last one repeats.
var Waits = []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second, 2 * time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour}

// refusals is how often a receiver may say that an alert itself is bad before
// the relay believes it. Without this, one alert the receiver cannot stomach
// would hold back the retraction behind it for a day.
const refusals = 5

// Deliverer runs the senders.
type Deliverer struct {
	Store        *store.Store
	Log          *slog.Logger
	Name         string        // of this relay; see store.TakeBack
	AllowPrivate bool          // let webhooks go to private networks and plain http
	Timeout      time.Duration // for one call; default 10 s
	AtOnce       int           // calls at the same time for one subscription; default 4
	Waits        []time.Duration

	Sent, Failed atomic.Int64

	once  sync.Once
	hc    *http.Client
	first prometheus.Histogram
	mu    sync.Mutex
	runs  map[string]*run
}

type run struct {
	cancel context.CancelFunc
	wake   chan struct{}
	sub    atomic.Pointer[store.Subscription]
	done   chan struct{}
}

func (d *Deliverer) init() {
	d.once.Do(func() {
		if d.Timeout == 0 {
			d.Timeout = 10 * time.Second
		}
		if d.AtOnce == 0 {
			d.AtOnce = 4
		}
		if d.Waits == nil {
			d.Waits = Waits
		}
		d.hc = newClient(d.AllowPrivate, d.Timeout)
		d.first = trace.Seconds("burst_relay_first_send_seconds", "From storing an alert to the first try at a receiver.")
		d.runs = map[string]*run{}
	})
}

// FirstSend is how long alerts waited in the store for their first try.
func (d *Deliverer) FirstSend() prometheus.Histogram { d.init(); return d.first }

// Run keeps one sender per active subscription until the context ends. Calls
// already under way are allowed to finish.
func (d *Deliverer) Run(ctx context.Context, wake <-chan struct{}) error {
	d.init()
	tick := time.NewTicker(2 * time.Second) // in case a wake-up got lost
	defer tick.Stop()
	defer func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		for _, r := range d.runs {
			r.cancel()
		}
		for _, r := range d.runs {
			<-r.done
		}
	}()
	for {
		if err := d.sync(ctx); err != nil && ctx.Err() == nil {
			d.Log.Error("read subscriptions; will try again", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-tick.C:
		}
	}
}

// sync starts and stops senders to match the table, and wakes the ones there.
func (d *Deliverer) sync(ctx context.Context) error {
	subs, err := d.Store.Active(ctx)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	live := map[string]bool{}
	for _, s := range subs {
		live[s.ID] = true
		r := d.runs[s.ID]
		if r == nil {
			rctx, cancel := context.WithCancel(ctx)
			r = &run{cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{})}
			r.sub.Store(&s)
			d.runs[s.ID] = r
			go d.send(rctx, r)
		}
		r.sub.Store(&s)
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
	for id, r := range d.runs {
		if !live[id] {
			r.cancel()
			delete(d.runs, id)
		}
	}
	return nil
}

// send works through one subscription's queue.
func (d *Deliverer) send(ctx context.Context, r *run) {
	var wg sync.WaitGroup
	defer close(r.done)
	defer wg.Wait()
	free := make(chan struct{}, d.AtOnce)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		// Take work only when there is room to do it now. Work that waits in
		// memory would use up its lease.
		room := d.AtOnce - len(free)
		if room > 0 && ctx.Err() == nil {
			sub := *r.sub.Load()
			jobs, err := d.Store.Claim(ctx, d.Name, sub.ID, room, time.Now().UTC(), d.Timeout+20*time.Second)
			if err != nil && ctx.Err() == nil {
				d.Log.Error("take deliveries; will try again", "error", err)
			}
			for _, j := range jobs {
				free <- struct{}{}
				wg.Add(1)
				go func() {
					defer wg.Done()
					d.try(sub, j)
					<-free
					select {
					case r.wake <- struct{}{}: // something may have been waiting for this one
					default:
					}
				}()
			}
		}
		wait := time.Minute
		if at, ok, err := d.Store.NextDue(ctx, r.sub.Load().ID); err == nil && ok {
			wait = max(time.Until(at), 50*time.Millisecond)
		}
		timer.Reset(min(wait, time.Minute))
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-timer.C:
		}
	}
}

// try makes one call and writes down what came of it. It does not stop when
// the relay is asked to stop: the call may already have been received.
func (d *Deliverer) try(sub store.Subscription, j store.Job) {
	ctx, cancel := context.WithTimeout(context.Background(), d.Timeout+10*time.Second)
	defer cancel()
	now := time.Now().UTC()
	if j.Attempt == 1 {
		d.first.Observe(max(0, now.Sub(j.Notice.ReceivedAt).Seconds()))
	}
	ctx, span := trace.Tracer().Start(trace.From(ctx, j.Notice.Trace), "deliver.send", oteltrace.WithSpanKind(oteltrace.SpanKindClient), oteltrace.WithAttributes(
		attribute.Int64("burst.notice", j.Notice.Seq), attribute.String("burst.subscription", sub.ID), attribute.Int("burst.try", j.Attempt)))
	defer span.End()
	rep := post(ctx, d.hc, sub, WebhookID(sub.ID, j.Notice.Seq), Payload{
		Type: "notice", Followed: j.Followed, Notice: j.Notice, RawPath: fmt.Sprintf("/v1/notices/%d/raw", j.Notice.Seq)}, now)
	crash.Point("after-webhook")
	now = time.Now().UTC()
	res := d.decide(j, rep, now)
	span.SetAttributes(attribute.Int("http.response.status_code", rep.status), attribute.String("burst.state", res.State))
	if rep.err != nil {
		// Not the error itself: it quotes the receiver, which may say its address.
		span.SetStatus(codes.Error, "the call failed")
	}
	if rep.status == http.StatusGone {
		if err := d.Store.Pause(ctx, sub.ID, "the receiver answered 410 Gone"); err != nil {
			d.Log.Error("pause subscription", "error", err)
		}
	}
	if res.State == "done" {
		d.Sent.Add(1)
	} else {
		d.Failed.Add(1)
		d.Log.Warn("webhook failed", "subscription", sub.ID, "notice", j.Notice.Seq, "try", j.Attempt, "error", rep.err, "state", res.State)
	}
	if err := d.Store.Finish(ctx, sub.ID, j, res, now); err != nil {
		// The lease runs out and the alert is sent again with the same id.
		d.Log.Error("write down the result of a delivery", "error", err)
	}
}

// WebhookID is the same every time the same alert goes to the same receiver.
func WebhookID(subID string, seq int64) string { return fmt.Sprintf("%s_%d", subID, seq) }

func (d *Deliverer) decide(j store.Job, rep reply, now time.Time) store.Result {
	r := store.Result{State: "done", Status: rep.status, Took: rep.took}
	if rep.err == nil {
		return r
	}
	r.State, r.Error = "pending", rep.err.Error()
	wait := d.Waits[min(j.Attempt-1, len(d.Waits)-1)]
	wait = time.Duration(float64(wait) * (0.8 + 0.4*rand.Float64()))
	r.NextAt = now.Add(max(wait, rep.retryAfter))
	if badAlert(rep.status) && j.Attempt >= refusals || r.NextAt.After(j.GiveUpAt) {
		r.State = "dead"
	}
	return r
}

// badAlert: the receiver is up and says that it does not want this request.
func badAlert(status int) bool {
	switch status {
	case http.StatusRequestTimeout, http.StatusConflict, http.StatusTooEarly, http.StatusTooManyRequests, http.StatusGone:
		return false
	}
	return status >= 400 && status < 500
}

// Test sends a made-up alert to a subscription, once, and says what happened.
func (d *Deliverer) Test(ctx context.Context, sub store.Subscription) (status int, took time.Duration, err error) {
	d.init()
	now := time.Now().UTC()
	n := store.Stored{Source: "burst-relay", ReceivedAt: now}
	n.Topic, n.Format, n.Mission, n.Kind, n.AlertType = "burst-relay.test", "json", "Burst Relay", "other", "initial"
	n.Title, n.Test = "This is a test from Burst Relay", true
	rep := post(ctx, d.hc, sub, fmt.Sprintf("%s_test_%d", sub.ID, now.UnixNano()), Payload{Type: "test", Notice: n}, now)
	return rep.status, rep.took, rep.err
}

// ErrPrivate reports whether an error means the address was refused.
func ErrPrivate(err error) bool { return errors.Is(err, errPrivate) }
