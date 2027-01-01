package gcn_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/notice"
)

func since(t *testing.T, cfg gcn.Config, from time.Time) ([]string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var got []string
	err := gcn.Since(ctx, cfg, from, func(m gcn.Message) {
		got = append(got, m.Topic+" "+string(m.Value))
	})
	slices.Sort(got)
	return got, err
}

func TestSinceReadsFromThenToNowAndEnds(t *testing.T) {
	ctx := context.Background()
	s, cfg := start(t, "a", "b", "quiet", notice.HeartbeatTopic)
	cfg.Topics = append(cfg.Topics, "nasa.does.not.have.this")
	s.Publish(ctx, "a", []byte("old"))
	time.Sleep(20 * time.Millisecond)
	from := time.Now()
	for _, v := range []string{"1", "2", "3"} {
		s.Publish(ctx, "a", []byte(v))
		s.Publish(ctx, "b", []byte(v))
		s.Publish(ctx, notice.HeartbeatTopic, []byte("beat"))
	}
	// One more comes after it has looked where the topics end, and before it reads.
	s.Cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		s.Cluster.SleepControl(func() { s.Publish(ctx, "a", []byte("later")) })
		return nil, nil, false
	})
	got, err := since(t, cfg, from)
	if want := []string{"a 1", "a 2", "a 3", "b 1", "b 2", "b 3"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("got %v, %v, want %v", got, err, want)
	}
	if got, err := since(t, cfg, time.Now().Add(time.Hour)); err != nil || len(got) != 0 {
		t.Errorf("nothing was sent since then, and it got %v, %v", got, err)
	}
}

// A topic left out without a word would look as if nothing was missing in it.
func TestSinceSaysWhenItCannotReadATopic(t *testing.T) {
	s, cfg := start(t, "ok", "secret")
	for _, topic := range cfg.Topics {
		s.Publish(context.Background(), topic, []byte("hello"))
	}
	for _, step := range []kmsg.Key{kmsg.Metadata, kmsg.Fetch} {
		f := s.Cluster.Fault(kfake.Fault{Keys: []kmsg.Key{step}, Topic: "secret", Err: kerr.TopicAuthorizationFailed, Count: -1})
		if _, err := since(t, cfg, time.Now().Add(-time.Hour)); !errors.Is(err, kerr.TopicAuthorizationFailed) {
			t.Errorf("refused at %v: got %v", step.Name(), err)
		}
		f.Remove()
	}
	cfg.Topics = []string{"nowhere"}
	if _, err := since(t, cfg, time.Now().Add(-time.Hour)); err == nil {
		t.Error("none of the topics is there, and it said nothing")
	}
}
