package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/notice"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

const topic = "gcn.notices.swift.bat.guano"

func alert(i int) []byte {
	return fmt.Appendf(nil, `{"mission":"Swift","instrument":"BAT-GUANO","id":["%d"],"alert_type":"initial"}`, i)
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("waited 20 s: %s", what)
}

type rig struct {
	sim *sim.Sim
	db  *store.Store
	cfg gcn.Config
}

func newRig(t *testing.T) *rig {
	t.Helper()
	t.Parallel()
	s, err := sim.Start(sim.Options{Topics: []string{topic, notice.HeartbeatTopic}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	db, err := store.Open(context.Background(), pgtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return &rig{s, db, gcn.Config{ClientID: "sim-client", ClientSecret: "sim-secret", Group: "g", Topics: []string{topic},
		Brokers: []string{s.Broker}, TokenURL: s.TokenURL, Insecure: true, Options: []kgo.Opt{kgo.FetchMaxWait(100 * time.Millisecond)}}}
}

func (r *rig) run(t *testing.T, change func(*Ingester)) (g *Ingester, stop func()) {
	t.Helper()
	cfg := r.cfg // the test may change r.cfg for its next relay
	g = &Ingester{Source: "sim", Store: r.db, Log: quiet, Open: func() (Reader, error) { return gcn.New(cfg) }}
	if change != nil {
		change(g)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { g.Run(ctx); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return g, stop
}

func (r *rig) count(t *testing.T) int64 {
	c, err := r.db.Count(context.Background(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return c.Notices
}

func TestRubbishDoesNotBlockTheStream(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	for _, b := range [][]byte{alert(1), []byte("{"), {}, []byte("<voe"), {0, 1, 2, 255}, []byte(`{"id":"a\u0000b","ra":1e308,"dec":5}`), alert(2)} {
		if err := r.sim.Publish(ctx, topic, b); err != nil {
			t.Fatal(err)
		}
	}
	r.run(t, nil)
	eventually(t, "all seven stored", func() bool { return r.count(t) == 7 })
	l, _ := r.db.Notices(ctx, store.Query{Limit: 1})
	if l[0].EventKey != "swift:2" {
		t.Fatalf("%+v", l[0])
	}
}

// flaky fails some saves after they have in fact gone through, which is what a
// lost connection at the wrong moment looks like.
type flaky struct {
	Saver
	mu sync.Mutex
	n  int
}

func (f *flaky) Save(ctx context.Context, in []store.Incoming, now time.Time) (int, error) {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	if n%3 == 1 {
		return 0, errors.New("connection refused")
	}
	k, err := f.Saver.Save(ctx, in, now)
	if n%3 == 2 {
		return 0, errors.New("connection lost while waiting for the answer")
	}
	return k, err
}

func TestDatabaseTroubleLosesAndDoublesNothing(t *testing.T) {
	r := newRig(t)
	g, _ := r.run(t, func(g *Ingester) { g.Store = &flaky{Saver: r.db}; g.Batch = 3 })
	for i := range 30 {
		r.sim.Publish(context.Background(), topic, alert(i))
	}
	eventually(t, "all thirty stored", func() bool { return r.count(t) == 30 })
	eventually(t, "repeats counted", func() bool { return g.Status().Repeats > 0 })
	if n := r.count(t); n != 30 {
		t.Fatalf("%d stored", n)
	}
}

func TestCarriesOnAfterARestart(t *testing.T) {
	r := newRig(t)
	_, stop := r.run(t, nil)
	r.sim.Publish(context.Background(), topic, alert(1))
	eventually(t, "first", func() bool { return r.count(t) == 1 })
	stop()
	r.sim.Publish(context.Background(), topic, alert(2)) // while nobody is reading
	g, _ := r.run(t, nil)
	eventually(t, "second", func() bool { return r.count(t) == 2 })
	if n := g.Status().Repeats; n != 0 {
		t.Errorf("%d repeats after a clean stop", n)
	}
}

func TestHeartbeatTellsSilenceFromAQuietSky(t *testing.T) {
	r := newRig(t)
	g, _ := r.run(t, func(g *Ingester) { g.SilentAfter = 700 * time.Millisecond; g.ReopenAfter = 2 * time.Second })
	bctx, stopBeat := context.WithCancel(context.Background())
	go r.sim.Beat(bctx, 100*time.Millisecond)
	eventually(t, "live", func() bool { return g.Status().Line == Live })
	time.Sleep(time.Second)
	if s := g.Status(); s.Line != Live || r.count(t) != 0 {
		t.Fatalf("no alerts but a heartbeat is a quiet sky: %+v", s)
	}
	stopBeat()
	eventually(t, "silent", func() bool { return g.Status().Line == Silent })
	eventually(t, "a new connection", func() bool { return g.Status().Restarts > 0 })
	bctx, stopBeat = context.WithCancel(context.Background())
	defer stopBeat()
	go r.sim.Beat(bctx, 100*time.Millisecond)
	eventually(t, "live again", func() bool { return g.Status().Line == Live })
}

// TestTheirSideIsRebuilt: a new cluster has the same topic names but knows
// nothing of the old offsets or tokens.
func TestTheirSideIsRebuilt(t *testing.T) {
	r := newRig(t)
	port := func(s string) (n int) { fmt.Sscanf(s[strings.LastIndex(s, ":")+1:], "%d", &n); return n }
	o := sim.Options{Topics: []string{topic, notice.HeartbeatTopic}, BrokerPort: port(r.sim.Broker), TokenPort: port(r.sim.TokenURL)}
	g, stop := r.run(t, func(g *Ingester) { g.SilentAfter = time.Second; g.ReopenAfter = 2 * time.Second })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.sim.Beat(ctx, 100*time.Millisecond)
	r.sim.Publish(ctx, topic, alert(1))
	eventually(t, "first", func() bool { return r.count(t) == 1 && g.Status().Line == Live })
	r.sim.Close()
	eventually(t, "silent", func() bool { return g.Status().Line == Silent })
	s, err := sim.Start(o)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	go s.Beat(ctx, 100*time.Millisecond)
	s.Publish(ctx, topic, alert(2))
	eventually(t, "the alert from the new cluster", func() bool { return r.count(t) == 2 && g.Status().Line == Live })
	s.Close()
	start := time.Now()
	stop()
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("took %v to stop with the broker gone", d)
	}
}

type deaf struct{}

func (deaf) Poll(ctx context.Context, _ int) ([]gcn.Message, error) {
	sleep(ctx, 5*time.Millisecond)
	return nil, nil
}
func (deaf) Heartbeats(ctx context.Context, _ func(time.Time)) error {
	<-ctx.Done()
	return ctx.Err()
}
func (deaf) Behind(context.Context) (int64, error)       { return 0, nil }
func (deaf) Commit(context.Context, []gcn.Message) error { return nil }
func (deaf) Release()                                    {}
func (deaf) Close()                                      {}

// TestLongOutage: every new connection asks NASA for a token, so the waits
// between them must grow.
func TestLongOutage(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	g := &Ingester{Log: quiet, SilentAfter: 10 * time.Millisecond, ReopenAfter: 100 * time.Millisecond, Open: func() (Reader, error) {
		mu.Lock()
		at = append(at, time.Now())
		mu.Unlock()
		return deaf{}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 1900*time.Millisecond)
	defer cancel()
	g.Run(ctx)
	if len(at) < 5 || len(at) > 6 { // at 0, .1, .3, .7, 1.2 and 1.7 s
		t.Fatalf("%d connections, want 6", len(at))
	}
	for i, want := range []time.Duration{100, 200, 400, 500} {
		if d := at[i+1].Sub(at[i]); d < want*time.Millisecond || d > (want+90)*time.Millisecond {
			t.Errorf("wait %d was %v, want about %v ms", i+1, d, int(want))
		}
	}
}

func TestTwoRelaysOnOneDatabase(t *testing.T) {
	r := newRig(t)
	r.run(t, nil)
	r.cfg.Group = "another" // so both really do read everything
	r.run(t, nil)
	for i := range 40 {
		r.sim.Publish(context.Background(), topic, alert(i))
	}
	eventually(t, "forty stored", func() bool { return r.count(t) >= 40 })
	time.Sleep(300 * time.Millisecond)
	if n := r.count(t); n != 40 {
		t.Fatalf("%d stored, want 40", n)
	}
}

// As in Kubernetes: two relays in one group. The heartbeat has one partition,
// so if they shared it, one of them would hear nothing.
func TestBothRelaysHearTheHeartbeat(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.sim.Beat(ctx, 100*time.Millisecond)
	fast := func(g *Ingester) { g.SilentAfter = time.Second; g.ReopenAfter = 2 * time.Second }
	r.cfg.Instance = "one"
	a, _ := r.run(t, fast)
	r.cfg.Instance = "two"
	b, _ := r.run(t, fast)
	eventually(t, "both live", func() bool { return a.Status().Line == Live && b.Status().Line == Live })
	for i := range 40 {
		r.sim.Publish(ctx, topic, alert(i))
	}
	eventually(t, "forty stored", func() bool { return r.count(t) == 40 })
	time.Sleep(2500 * time.Millisecond) // longer than ReopenAfter
	for name, s := range map[string]Status{"one": a.Status(), "two": b.Status()} {
		if s.Line != Live || s.Restarts != 0 {
			t.Errorf("relay %s: %+v", name, s)
		}
	}
	if n := r.count(t); n != 40 {
		t.Errorf("%d stored, want 40", n)
	}
}

// broken is a database that takes nothing until it is mended.
type broken struct {
	Saver
	mended atomic.Bool
}

func (b *broken) Save(ctx context.Context, in []store.Incoming, now time.Time) (int, error) {
	if !b.mended.Load() {
		return 0, errors.New("disk full")
	}
	return b.Saver.Save(ctx, in, now)
}

// On 1 January 2027 the relay read nothing for ten minutes, and the page said
// Live, because the heartbeat was fine. The heartbeat is about the line only.
func TestStuckShowsAsBehind(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.sim.Beat(ctx, 100*time.Millisecond)
	db := &broken{Saver: r.db}
	g, _ := r.run(t, func(g *Ingester) { g.Store = db; g.AskBehind = 100 * time.Millisecond })
	for i := range 3 {
		r.sim.Publish(ctx, topic, alert(i))
	}
	eventually(t, "three behind", func() bool { return g.Status().Behind == 3 })
	since := *g.Status().BehindSince
	time.Sleep(time.Second)
	s := g.Status()
	if s.Line != Live || s.BehindSince == nil || !s.BehindSince.Equal(since) {
		t.Errorf("a heartbeat, and behind since %v: %+v", since, s)
	}
	if !strings.Contains(s.Problem, "disk full") {
		t.Errorf("the heartbeat hides the problem: %q", s.Problem)
	}
	db.mended.Store(true)
	eventually(t, "caught up", func() bool { s := g.Status(); return s.Behind == 0 && s.BehindSince == nil && s.Problem == "" })
}

// numb hears heartbeats but is never given the alerts that wait.
type numb struct{ deaf }

func (numb) Behind(context.Context) (int64, error) { return 3, nil }
func (numb) Heartbeats(ctx context.Context, f func(time.Time)) error {
	for sleep(ctx, 5*time.Millisecond) {
		f(time.Now())
	}
	return ctx.Err()
}

// The alerts have a connection of their own. When only that one is broken, the
// heartbeat does not show it.
func TestNewConnectionWhenAlertsWaitAndNoneCome(t *testing.T) {
	var opened atomic.Int64
	g := &Ingester{Log: quiet, AskBehind: 10 * time.Millisecond, StuckAfter: 300 * time.Millisecond, Open: func() (Reader, error) {
		opened.Add(1)
		return numb{}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 1100*time.Millisecond)
	defer cancel()
	g.Run(ctx)
	if n := opened.Load(); n != 4 { // at 0, .3, .6 and .9 s
		t.Errorf("%d connections, want 4", n)
	}
	if s := g.Status(); s.Line != Live || s.Behind != 3 {
		t.Errorf("%+v", s)
	}
}
