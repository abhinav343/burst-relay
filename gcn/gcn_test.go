package gcn_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/notice"
)

func start(t *testing.T, topics ...string) (*sim.Sim, gcn.Config) {
	t.Helper()
	s, err := sim.Start(sim.Options{Topics: topics})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, gcn.Config{ClientID: "sim-client", ClientSecret: "sim-secret", Group: "g", Topics: topics,
		Brokers: []string{s.Broker}, TokenURL: s.TokenURL, Insecure: true,
		Options: []kgo.Opt{kgo.FetchMaxWait(100 * time.Millisecond)}}
}

func client(t *testing.T, c gcn.Config) *gcn.Client {
	t.Helper()
	x, err := gcn.New(c)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

func read(t *testing.T, c *gcn.Client, want int) []gcn.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var got []gcn.Message
	for len(got) < want && ctx.Err() == nil {
		m, err := c.Poll(ctx, 100)
		if err != nil {
			t.Logf("poll: %v", err)
		}
		got = append(got, m...)
		c.Release()
	}
	if len(got) != want {
		t.Fatalf("got %d messages, want %d", len(got), want)
	}
	return got
}

func TestNothingIsReadUntilCommit(t *testing.T) {
	ctx := context.Background()
	s, cfg := start(t, "a", "b")
	for i := range 3 {
		if err := s.Publish(ctx, "a", fmt.Appendf(nil, "a%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	c := client(t, cfg)
	got := read(t, c, 3)
	if err := c.Commit(ctx, got[:1]); err != nil {
		t.Fatal(err)
	}
	c.Close()

	c = client(t, cfg)
	defer c.Close()
	if got = read(t, c, 2); string(got[0].Value) != "a1" {
		t.Fatalf("should carry on after the one that was committed, got %s", got[0].Value)
	}
	if n := s.BadSignIns.Load(); n != 0 {
		t.Errorf("%d bad sign-ins", n)
	}
	if n := s.TokenRequests.Load(); n != 2 {
		t.Errorf("%d token requests for 2 clients", n)
	}
}

// NASA keeps a month of heartbeats, more than two million of them. An old one
// says nothing about the line now, neither on the first start nor after a stop.
func TestOldHeartbeatsAreSkipped(t *testing.T) {
	ctx := context.Background()
	const beat = notice.HeartbeatTopic
	s, cfg := start(t, "a", beat)
	send := func(topic, text string) {
		t.Helper()
		if err := s.Publish(ctx, topic, []byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	for _, run := range []string{"first start", "after a stop"} {
		for range 5 {
			send(beat, "old")
		}
		send("a", "alert")
		c := client(t, cfg)
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		var alerts, beats int
		for (alerts == 0 || beats == 0) && ctx.Err() == nil {
			if alerts > 0 { // by now the client has its place in both topics
				send(beat, "new")
			}
			msgs, err := c.Poll(ctx, 100)
			if err != nil {
				t.Logf("poll: %v", err)
			}
			for _, m := range msgs {
				switch {
				case m.Topic == "a":
					alerts++
				case string(m.Value) == "old":
					t.Fatalf("%s: read an old heartbeat", run)
				default:
					beats++
				}
			}
			if err := c.Commit(ctx, msgs); err != nil {
				t.Fatal(err)
			}
			c.Release()
		}
		cancel()
		c.Close()
		if alerts != 1 || beats == 0 {
			t.Fatalf("%s: read %d alerts and %d new heartbeats", run, alerts, beats)
		}
	}
}

// Two programs in one group share the topics, and a topic with one partition
// goes to only one of them. Each still has to know that the line is open.
func TestEveryoneHearsTheHeartbeat(t *testing.T) {
	const beat = notice.HeartbeatTopic
	s, cfg := start(t, "a", beat)
	cfg.Topics = []string{"a"}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s.Publish(ctx, beat, []byte("old"))
	heard := make(chan int, 1000)
	for i := range 2 {
		c := client(t, cfg)
		defer c.Close()
		go c.Heartbeats(ctx, func(at time.Time) {
			if time.Since(at) > 10*time.Second {
				t.Errorf("a heartbeat from %v", at)
			}
			heard <- i
		})
	}
	go s.Beat(ctx, 50*time.Millisecond)
	for n := [2]int{}; n[0] < 3 || n[1] < 3; {
		select {
		case i := <-heard:
			n[i]++
		case <-ctx.Done():
			t.Fatalf("heard %v heartbeats", n)
		}
	}
}

func TestBehindCountsWhatWasNotRead(t *testing.T) {
	ctx := context.Background()
	s, cfg := start(t, "a", notice.HeartbeatTopic)
	for range 5 {
		s.Publish(ctx, "a", []byte("x"))
		s.Publish(ctx, notice.HeartbeatTopic, []byte("beat"))
	}
	c := client(t, cfg)
	defer c.Close()
	got := read(t, c, 5)
	for _, x := range []struct{ upTo, want int }{{2, 3}, {5, 0}} {
		if err := c.Commit(ctx, got[:x.upTo]); err != nil {
			t.Fatal(err)
		}
		if n, err := c.Behind(ctx); err != nil || n != int64(x.want) {
			t.Errorf("%d of 5 read: %d behind, %v, want %d", x.upTo, n, err, x.want)
		}
	}
}

// What OnlyNew skips was never meant to be read.
func TestSkippedIsNotBehind(t *testing.T) {
	ctx := context.Background()
	s, cfg := start(t, "a")
	for range 5 {
		s.Publish(ctx, "a", []byte("old"))
	}
	cfg.OnlyNew = true
	c := client(t, cfg)
	defer c.Close()
	pctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	c.Poll(pctx, 10)
	if n, err := c.Behind(ctx); err != nil || n != 0 {
		t.Errorf("%d behind, %v", n, err)
	}
}

func TestWrongSecret(t *testing.T) {
	s, cfg := start(t, "a")
	cfg.ClientSecret = "wrong"
	c := client(t, cfg)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		if err := c.Ping(ctx); !errors.Is(err, gcn.ErrBadCredentials) && ctx.Err() == nil {
			t.Fatalf("got %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := s.TokenRequests.Load(); n != 1 {
		t.Errorf("asked %d times in 3 seconds; NASA may switch off clients that do that", n)
	}
}

func TestOneForbiddenTopicDoesNotStopTheOthers(t *testing.T) {
	ctx := context.Background()
	s, cfg := start(t, "ok", "secret")
	s.Cluster.Fault(kfake.Fault{Topic: "secret", Err: kerr.TopicAuthorizationFailed})
	s.Publish(ctx, "ok", []byte("hello"))
	c := client(t, cfg)
	defer c.Close()
	if got := read(t, c, 1); string(got[0].Value) != "hello" {
		t.Fatal(got)
	}
}

func TestBigAlert(t *testing.T) {
	s, cfg := start(t, "a")
	if err := s.Publish(context.Background(), "a", []byte(strings.Repeat("x", 4<<20-2000))); err != nil {
		t.Skipf("the stand-in would not take it: %v", err)
	}
	c := client(t, cfg)
	defer c.Close()
	if got := read(t, c, 1); len(got[0].Value) != 4<<20-2000 {
		t.Fatal(len(got[0].Value))
	}
}

// slowLine lets so many bytes a second through.
type slowLine struct {
	net.Conn
	rate int
}

func (s slowLine) Read(b []byte) (int, error) {
	n, err := s.Conn.Read(b[:min(len(b), 64<<10)])
	time.Sleep(time.Duration(n) * time.Second / time.Duration(s.rate))
	return n, err
}

// A request that takes too long is dropped and asked again from the start. If
// one asks for more than the line carries in that time, nothing ever arrives.
// Here that is 8 MB in 2 seconds. From India to NASA it was 11 MB in 15.
func TestManyBigAlertsOverASlowLine(t *testing.T) {
	s, cfg := start(t, "a")
	big := make([]byte, 1<<20-2000)
	for range 12 {
		rand.Read(big) // so that it cannot be made smaller on the way
		if err := s.Publish(context.Background(), "a", big); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Options = append(cfg.Options, kgo.RequestTimeoutOverhead(2*time.Second),
		kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
			c, err := new(net.Dialer).DialContext(ctx, network, host)
			return slowLine{c, 4 << 20}, err
		}))
	c := client(t, cfg)
	defer c.Close()
	read(t, c, 12)
}

func TestConfigSaysWhatIsMissing(t *testing.T) {
	_, err := gcn.New(gcn.Config{ClientID: "x"})
	if err == nil || !strings.Contains(err.Error(), "ClientSecret, Group") {
		t.Fatal(err)
	}
}
