// Package ingest moves alerts from Kafka into the store.
package ingest

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/crash"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/trace"
	"github.com/abhinav343/burst-relay/notice"
)

// Reader is the part of gcn.Client this package needs.
type Reader interface {
	Poll(ctx context.Context, max int) ([]gcn.Message, error)
	Commit(ctx context.Context, msgs []gcn.Message) error
	Heartbeats(ctx context.Context, f func(at time.Time)) error
	Behind(ctx context.Context) (int64, error)
	Release()
	Close()
}

// Saver is the part of store.Store this package needs.
type Saver interface {
	Save(ctx context.Context, in []store.Incoming, now time.Time) (int, error)
}

// Line says how the connection to NASA is doing.
type Line string

const (
	Starting Line = "starting" // no heartbeat yet
	Live     Line = "live"
	Silent   Line = "silent" // the heartbeat stopped: this is not a quiet sky
	Off      Line = "off"    // no credentials
)

// Status is a snapshot for the status page.
type Status struct {
	Line          Line              `json:"line"`
	Since         time.Time         `json:"since"`
	LastHeartbeat *time.Time        `json:"last_heartbeat,omitempty"`
	LastAlert     *time.Time        `json:"last_alert,omitempty"`
	Saved         int64             `json:"saved"`
	Repeats       int64             `json:"repeats_skipped"`
	Restarts      int64             `json:"reconnects"`
	Behind        int64             `json:"behind"`                 // alerts NASA has and we have not stored, for all relays together
	BehindSince   *time.Time        `json:"behind_since,omitempty"` // since when that has not been 0
	Problem       string            `json:"problem,omitempty"`
	TopicProblems map[string]string `json:"topic_problems,omitempty"`
}

// Ingester reads until told to stop.
type Ingester struct {
	Source string
	Open   func() (Reader, error)
	Store  Saver
	Log    *slog.Logger

	SilentAfter time.Duration // no heartbeat for this long means silent; default 30 s
	ReopenAfter time.Duration // silent for this long means start a new connection; default 1 min, and up to five times as long when that does not help
	StuckAfter  time.Duration // alerts waiting and none read for this long also means start a new connection; default 5 min
	AskBehind   time.Duration // how often to ask NASA how far behind we are; default 30 s
	Batch       int           // default 200

	mu        sync.Mutex
	st        Status // Problem is the one with the database, if any
	reading   string // the problem with reading, if any
	readingAt time.Time
}

func (g *Ingester) defaults() {
	if g.SilentAfter == 0 {
		g.SilentAfter = 30 * time.Second
	}
	if g.ReopenAfter == 0 {
		g.ReopenAfter = time.Minute
	}
	if g.Batch == 0 {
		g.Batch = 200
	}
	if g.StuckAfter == 0 {
		g.StuckAfter = 5 * time.Minute
	}
	if g.AskBehind == 0 {
		g.AskBehind = 30 * time.Second
	}
}

// Status tells how things are now.
func (g *Ingester) Status() Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.st
	if s.Line == "" {
		s.Line = Starting
	}
	if s.Problem == "" {
		s.Problem = g.reading
	}
	if len(g.st.TopicProblems) > 0 {
		s.TopicProblems = make(map[string]string, len(g.st.TopicProblems))
		for k, v := range g.st.TopicProblems {
			s.TopicProblems[k] = v
		}
	}
	return s
}

func (g *Ingester) update(f func(s *Status)) {
	g.mu.Lock()
	f(&g.st)
	g.mu.Unlock()
}

// Run reads until the context ends. It only returns early if a connection
// cannot be set up at all, which means the settings are wrong.
func (g *Ingester) Run(ctx context.Context) error {
	g.defaults()
	g.update(func(s *Status) { s.Line, s.Since = Starting, time.Now().UTC() })
	wait := g.ReopenAfter
	for ctx.Err() == nil {
		r, err := g.Open()
		if err != nil {
			return err
		}
		opened := time.Now()
		// These two go on while an alert waits for the database.
		side, stop := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() { g.listen(side, r) })
		wg.Go(func() { g.askBehind(side, r) })
		g.read(ctx, r, opened, wait)
		stop()
		r.Close() // with the broker gone both this and listen take seconds to end, so let them do it together
		wg.Wait()
		// Each new connection asks NASA for a token, so do not hurry when the
		// last one heard nothing at all.
		if b := g.Status().LastHeartbeat; b != nil && b.After(opened) {
			wait = g.ReopenAfter
		} else {
			wait = min(wait*2, g.ReopenAfter*5)
		}
		if ctx.Err() == nil {
			g.Log.Warn("starting a new connection")
			g.update(func(s *Status) { s.Restarts++ })
		}
	}
	return ctx.Err()
}

// read works with one connection until the context ends, the line has been
// silent for as long as wait, or alerts are waiting and none come.
func (g *Ingester) read(ctx context.Context, r Reader, opened time.Time, wait time.Duration) {
	heard := opened // the last time alerts came in
	for ctx.Err() == nil {
		// Wake up at least every second to notice silence.
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		msgs, err := r.Poll(pctx, g.Batch)
		cancel()
		if err != nil && ctx.Err() == nil {
			g.problem(err)
		}
		if len(msgs) > 0 {
			if !g.keep(ctx, r, msgs) {
				return
			}
			heard = time.Now()
		}
		r.Release()
		if g.checkLine(opened, heard, wait) {
			return
		}
		if err != nil && len(msgs) == 0 {
			sleep(ctx, 200*time.Millisecond) // an error that comes straight back must not spin
		}
	}
}

// stale is how long a problem with reading must not have come back before a
// heartbeat counts as proof that it is over.
const stale = 5 * time.Second

// listen notes each heartbeat.
func (g *Ingester) listen(ctx context.Context, r Reader) {
	for {
		err := r.Heartbeats(ctx, func(at time.Time) {
			g.update(func(s *Status) {
				if s.Line != Live {
					s.Line, s.Since = Live, at
				}
				s.LastHeartbeat = &at
				delete(s.TopicProblems, notice.HeartbeatTopic)
				if at.Sub(g.readingAt) > stale {
					g.reading = ""
				}
			})
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			g.problem(err)
		}
		if !sleep(ctx, stale) { // the next try opens a new connection
			return
		}
	}
}

// askBehind keeps Behind up to date. The heartbeat only shows that the line is
// open. This shows whether alerts get through it and into the store.
func (g *Ingester) askBehind(ctx context.Context, r Reader) {
	for {
		actx, cancel := context.WithTimeout(ctx, 20*time.Second)
		n, err := r.Behind(actx)
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			g.problem(err) // and the last answer stays
		default:
			now := time.Now().UTC()
			g.update(func(s *Status) {
				s.Behind = n
				if n == 0 {
					s.BehindSince = nil
				} else if s.BehindSince == nil {
					s.BehindSince = &now
				}
			})
		}
		if !sleep(ctx, g.AskBehind) {
			return
		}
	}
}

func (g *Ingester) problem(err error) {
	var topics []*gcn.TopicError
	var walk func(error)
	walk = func(e error) {
		if te, ok := e.(*gcn.TopicError); ok {
			topics = append(topics, te)
		} else if j, ok := e.(interface{ Unwrap() []error }); ok {
			for _, x := range j.Unwrap() {
				walk(x)
			}
		}
	}
	walk(err)
	changed := false
	g.update(func(s *Status) {
		if len(topics) == 0 {
			changed = g.reading != err.Error()
			g.reading, g.readingAt = err.Error(), time.Now()
			return
		}
		if s.TopicProblems == nil {
			s.TopicProblems = map[string]string{}
		}
		for _, t := range topics {
			if s.TopicProblems[t.Topic] != t.Error() {
				s.TopicProblems[t.Topic], changed = t.Error(), true
			}
		}
	})
	if changed { // once each, not once a second
		g.Log.Warn("reading from GCN", "error", err)
	}
}

// keep stores the alerts, trying for as long as it takes, and only then tells
// Kafka. It returns false if the context ended first; the alerts then come
// again next time.
func (g *Ingester) keep(ctx context.Context, r Reader, msgs []gcn.Message) bool {
	now := time.Now().UTC()
	in := make([]store.Incoming, 0, len(msgs))
	for _, m := range msgs {
		if notice.IsHeartbeat(m.Topic) {
			continue // listen has its own
		}
		mctx, span := trace.Tracer().Start(ctx, "gcn.receive", oteltrace.WithSpanKind(oteltrace.SpanKindConsumer), oteltrace.WithAttributes(
			attribute.String("messaging.destination.name", m.Topic), attribute.Int("messaging.destination.partition.id", int(m.Partition)),
			attribute.Int64("messaging.kafka.offset", m.Offset), attribute.String("gcn.published", m.Time.UTC().Format(time.RFC3339Nano))))
		defer span.End() // when they are stored and Kafka knows
		in = append(in, store.Incoming{Source: g.Source, Topic: m.Topic, Partition: m.Partition, Offset: m.Offset,
			Published: m.Time, Raw: m.Value, Notice: notice.Parse(m.Topic, m.Value), Trace: trace.Header(mctx)})
	}
	if len(in) > 0 {
		crash.Point("after-read")
		n, ok := g.save(ctx, in)
		if !ok {
			return false
		}
		g.update(func(s *Status) {
			s.Saved += int64(n)
			s.Repeats += int64(len(in) - n)
			s.LastAlert, s.Problem = &now, ""
			for _, x := range in {
				delete(s.TopicProblems, x.Topic)
			}
		})
	}
	// If this fails the alerts come again, and the store skips them.
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := r.Commit(cctx, msgs); err != nil && ctx.Err() == nil {
		g.Log.Warn("tell Kafka what has been read", "error", err)
	}
	if len(in) > 0 {
		crash.Point("after-kafka-commit")
	}
	return true
}

func (g *Ingester) save(ctx context.Context, in []store.Incoming) (int, bool) {
	wait := 100 * time.Millisecond
	for {
		sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		n, err := g.Store.Save(sctx, in, time.Now().UTC())
		cancel()
		if err == nil {
			return n, true
		}
		if ctx.Err() != nil {
			return 0, false
		}
		g.Log.Error("store alerts; will try again", "error", err, "alerts", len(in), "wait", wait)
		g.update(func(s *Status) { s.Problem = "database: " + err.Error() })
		if !sleep(ctx, wait) {
			return 0, false
		}
		wait = min(wait*2, 5*time.Second)
	}
}

// checkLine looks at the heartbeat, and at whether alerts come if there are any.
// It returns true when it is time to give up on this connection.
func (g *Ingester) checkLine(opened, heard time.Time, wait time.Duration) bool {
	now := time.Now().UTC()
	reopen := false
	g.update(func(s *Status) {
		last := opened
		if s.LastHeartbeat != nil && s.LastHeartbeat.After(opened) {
			last = *s.LastHeartbeat
		}
		quiet := now.Sub(last)
		if quiet > g.SilentAfter && s.Line != Silent {
			s.Line, s.Since = Silent, now
			g.Log.Warn("the heartbeat stopped", "last", last)
		}
		reopen = quiet > wait
		if b := s.BehindSince; b != nil && now.Sub(heard) > g.StuckAfter && now.Sub(*b) > g.StuckAfter {
			reopen = true
			g.Log.Warn("alerts are waiting at GCN and none come in", "waiting", s.Behind, "since", *b)
		}
	})
	return reopen
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// IsSettings reports whether an error from Run means the settings are wrong.
func IsSettings(err error) bool { return err != nil && !errors.Is(err, context.Canceled) }
