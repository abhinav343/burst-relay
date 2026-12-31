package gcn_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/sim"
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

func TestConfigSaysWhatIsMissing(t *testing.T) {
	_, err := gcn.New(gcn.Config{ClientID: "x"})
	if err == nil || !strings.Contains(err.Error(), "ClientSecret, Group") {
		t.Fatal(err)
	}
}
