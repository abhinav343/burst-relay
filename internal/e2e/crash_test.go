package e2e

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/notice"
)

var program string

func TestMain(m *testing.M) {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		os.Exit(m.Run())
	}
	dir, err := os.MkdirTemp("", "burst")
	if err == nil {
		program, err = Build(dir, "github.com/abhinav343/burst-relay/cmd/burst-relay", "crashtest")
	}
	if err != nil {
		println(err.Error())
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type system struct {
	*testing.T
	sim   *sim.Sim
	relay *Relay
	recv  *Receiver
	sent  int
}

func newSystem(t *testing.T, dbURL string) *system {
	t.Helper()
	s, err := sim.Start(sim.Options{Topics: []string{Topic, notice.HeartbeatTopic}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go s.Beat(ctx, 200*time.Millisecond)
	x := &system{T: t, sim: s, recv: NewReceiver(0), relay: NewRelay(program, dbURL, s, Topic+","+notice.HeartbeatTopic, filepath.Join(t.TempDir(), "log"))}
	t.Cleanup(x.recv.Close)
	t.Cleanup(x.relay.Kill)
	return x
}

func (x *system) start(extra ...string) {
	x.Helper()
	if err := x.relay.Start(extra...); err != nil {
		x.Fatal(err)
	}
}

func (x *system) up() {
	x.Helper()
	if err := x.relay.Up(20 * time.Second); err != nil {
		x.Fatal(err)
	}
}

func (x *system) send(n int) {
	x.Helper()
	for range n {
		if err := x.sim.Publish(context.Background(), Topic, Alert(x.sent)); err != nil {
			x.Fatal(err)
		}
		x.sent++
	}
}

func (x *system) until(what string, d time.Duration, f func() bool) {
	x.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if f() {
			return
		}
	}
	b, _ := os.ReadFile(x.relay.Log)
	x.Fatalf("waited %v: %s; %+v of %d\n%s", d, what, x.recv.Tally(), x.sent, tail(string(b)))
}

func tail(s string) string { return s[max(0, len(s)-2500):] }

// whole checks the promise: every alert arrived, and stored exactly once.
func (x *system) whole(maxRepeats int) {
	x.Helper()
	x.until("every alert at the receiver", 30*time.Second, func() bool { return x.recv.Tally().Events == x.sent })
	x.until("nothing left to deliver", 60*time.Second, func() bool { m, err := x.relay.Status(); return err == nil && m["deliveries_waiting"] == 0.0 })
	m, _ := x.relay.Status()
	if m["notices"] != float64(x.sent) || m["deliveries_done"] != float64(x.sent) || m["deliveries_dead"] != 0.0 {
		x.Fatalf("sent %d: %v", x.sent, m)
	}
	y := x.recv.Tally()
	if y.Deliveries != x.sent {
		x.Errorf("a receiver that drops repeated ids would see %d alerts, want %d", y.Deliveries, x.sent)
	}
	if y.Calls-y.Events > maxRepeats {
		x.Errorf("%d repeats, want at most %d", y.Calls-y.Events, maxRepeats)
	}
	x.Logf("%d alerts, %d calls", y.Events, y.Calls)
}

// TestStopAtEveryStep stops the relay dead between each two steps an alert
// goes through, the third time it gets there.
func TestStopAtEveryStep(t *testing.T) {
	for _, step := range []string{"after-read", "after-insert", "before-commit", "after-commit", "after-kafka-commit",
		"after-claim", "after-webhook", "after-finish"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			x := newSystem(t, pgtest.URL(t))
			x.start("BURST_CRASH_AT=" + step + ":3")
			x.up()
			if err := x.relay.Subscribe(x.recv.URL, `{}`); err != nil {
				t.Fatal(err)
			}
			for range 8 {
				x.send(1)
				time.Sleep(30 * time.Millisecond)
			}
			x.until("the crash", 20*time.Second, func() bool { return !x.relay.Running() })
			if c := x.relay.ExitCode(); c != 137 {
				t.Fatalf("ended with code %d, not at the step", c)
			}
			x.send(4) // while it is down
			x.start()
			x.up()
			x.send(4)
			x.whole(4) // up to four calls can be under way when it dies
		})
	}
}

func TestKilledAtRandomTimes(t *testing.T) {
	t.Parallel()
	x := newSystem(t, pgtest.URL(t))
	x.start()
	x.up()
	if err := x.relay.Subscribe(x.recv.URL, `{}`); err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(3, 4))
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			x.send(1)
			time.Sleep(time.Duration(r.IntN(20)) * time.Millisecond)
		}
	}()
	for range 8 {
		time.Sleep(time.Duration(300+rand.IntN(1200)) * time.Millisecond)
		x.relay.Kill()
		time.Sleep(time.Duration(rand.IntN(500)) * time.Millisecond)
		x.start()
	}
	time.Sleep(500 * time.Millisecond)
	cancel()
	wg.Wait()
	x.up()
	x.whole(8 * 4)
}

// TestHearsAgainSoonAfterACrash: Kafka keeps the place of a program that
// vanished for a while. The relay must not be deaf for that long.
func TestHearsAgainSoonAfterACrash(t *testing.T) {
	t.Parallel()
	x := newSystem(t, pgtest.URL(t))
	x.start()
	x.up()
	x.relay.Subscribe(x.recv.URL, `{}`)
	x.send(1)
	x.until("first alert", 20*time.Second, func() bool { return x.recv.Tally().Events == 1 })
	x.relay.Kill()
	x.send(1)
	x.start()
	x.up()
	start := time.Now()
	x.until("second alert", 60*time.Second, func() bool { return x.recv.Tally().Events == 2 })
	took := time.Since(start)
	t.Logf("heard again %v after coming back", took.Round(time.Millisecond))
	if took > 3*time.Second {
		t.Errorf("deaf for %v", took)
	}
}

// line is a TCP proxy that can be cut.
type line struct {
	net.Listener
	to    string
	mu    sync.Mutex
	cut   bool
	conns []net.Conn
}

func newLine(t *testing.T, to string) *line {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &line{Listener: l, to: to}
	t.Cleanup(func() { p.set(true); l.Close() })
	go func() {
		for {
			a, err := l.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", to)
			p.mu.Lock()
			if err != nil || p.cut {
				a.Close()
				if b != nil {
					b.Close()
				}
				p.mu.Unlock()
				continue
			}
			p.conns = append(p.conns, a, b)
			p.mu.Unlock()
			pipe := func(x, y net.Conn) {
				buf := make([]byte, 32<<10)
				for {
					n, err := x.Read(buf)
					if n > 0 {
						y.Write(buf[:n])
					}
					if err != nil {
						x.Close()
						y.Close()
						return
					}
				}
			}
			go pipe(a, b)
			go pipe(b, a)
		}
	}()
	return p
}

func (p *line) set(cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = cut
	if cut {
		for _, c := range p.conns {
			c.Close()
		}
		p.conns = nil
	}
}

func TestDatabaseGoesAwayAndComesBack(t *testing.T) {
	t.Parallel()
	u, _ := url.Parse(pgtest.URL(t))
	p := newLine(t, u.Host)
	u.Host = p.Addr().String()
	x := newSystem(t, u.String())
	x.start()
	x.up()
	x.relay.Subscribe(x.recv.URL, `{}`)
	x.send(5)
	for range 4 {
		p.set(true)
		x.send(10)
		time.Sleep(400 * time.Millisecond)
		p.set(false)
		x.send(10)
		time.Sleep(time.Duration(100+rand.IntN(400)) * time.Millisecond)
	}
	if !x.relay.Running() {
		b, _ := os.ReadFile(x.relay.Log)
		t.Fatalf("the relay gave up:\n%s", tail(string(b)))
	}
	x.whole(4 * 4)
	b, _ := os.ReadFile(x.relay.Log)
	if strings.Contains(string(b), "panic") {
		t.Error("panic in the log")
	}
}

// Kubernetes starts a relay again under its old name. If the old one were still
// sending, taking back its deliveries would send them twice.
func TestSameNameWaitsForTheOldOne(t *testing.T) {
	t.Parallel()
	x := newSystem(t, pgtest.URL(t))
	x.recv.Delay = 3 * time.Second
	x.start()
	x.up()
	if err := x.relay.Subscribe(x.recv.URL, `{}`); err != nil {
		t.Fatal(err)
	}
	x.send(1)
	x.until("the call to begin", 20*time.Second, func() bool { return x.recv.Tally().Calls == 1 })
	second := &Proc{Path: x.relay.Path, Args: x.relay.Args, Env: x.relay.Env, Log: filepath.Join(t.TempDir(), "second")}
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	defer second.Kill()
	x.until("the second one to give up", 2*time.Second, func() bool { return !second.Running() })
	if second.ExitCode() == 0 {
		t.Error("it ended as if all were well")
	}
	x.whole(0)
}

// Where the traces go is somebody else's program. Whether it is gone or takes
// calls and never answers, alerts must go out as before.
func TestAlertsGoOutWithoutJaeger(t *testing.T) {
	t.Parallel()
	hang, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer hang.Close()
	var tried atomic.Int64
	go func() {
		for {
			c, err := hang.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			tried.Add(1)
		}
	}()
	took := map[string]time.Duration{}
	for _, x := range []struct{ name, endpoint string }{{"off", ""}, {"refuses", fmt.Sprintf("http://127.0.0.1:%d", FreePort())}, {"hangs", "http://" + hang.Addr().String()}} {
		y := newSystem(t, pgtest.URL(t))
		y.start("OTEL_EXPORTER_OTLP_ENDPOINT=" + x.endpoint)
		y.up()
		if err := y.relay.Subscribe(y.recv.URL, `{}`); err != nil {
			t.Fatal(err)
		}
		var all []time.Duration
		for range 20 {
			began := time.Now()
			y.send(1)
			y.until("the alert", 20*time.Second, func() bool { return y.recv.Tally().Events == y.sent })
			all = append(all, time.Since(began))
		}
		slices.Sort(all)
		took[x.name] = all[len(all)/2]
		y.whole(0)
		// This test may hold a connection that it opened and never used. The
		// relay would wait 5 s for it, as every web server in Go does.
		http.DefaultClient.CloseIdleConnections()
		began := time.Now()
		y.relay.cmd.Process.Signal(os.Interrupt)
		y.until("the end", 15*time.Second, func() bool { return !y.relay.Running() })
		t.Logf("%s: median %v, stopped in %v", x.name, took[x.name].Round(time.Millisecond), time.Since(began).Round(time.Millisecond))
		if more := took[x.name] - took["off"]; more > 100*time.Millisecond {
			t.Errorf("%s: sending takes %v more", x.name, more)
		}
		if d := time.Since(began); d > 5*time.Second { // it gets 15 before it is killed
			t.Errorf("%s: stopping took %v", x.name, d)
		}
		b, _ := os.ReadFile(y.relay.Log)
		if n := strings.Count(string(b), "traces get lost"); n > 1 {
			t.Errorf("%s: %d lines about it:\n%s", x.name, n, b)
		}
	}
	if tried.Load() == 0 {
		t.Error("the relay never tried to send a trace, so this shows nothing")
	}
}
