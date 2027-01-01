// Package gcn reads alerts from NASA's General Coordinates Network.
//
//	c, err := gcn.New(gcn.Config{ClientID: id, ClientSecret: secret, Group: "my-telescope"})
//	for {
//		msgs, err := c.Poll(ctx, 100)
//		// deal with msgs, then:
//		c.Commit(ctx, msgs)
//	}
//
// You need a free client ID and secret from https://gcn.nasa.gov/quickstart.
//
// Nothing counts as read until Commit. If the program stops first, the same
// alerts come again, so an alert can arrive twice but is not skipped.
package gcn

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/oauth"

	"github.com/abhinav343/burst-relay/notice"
)

// Config says who you are and what you want to read.
type Config struct {
	ClientID     string
	ClientSecret string
	// Group is the name NASA remembers your place under. Keep it the same
	// between runs. With a new name each time, everything sent while you were
	// away is missed or read again.
	Group string
	// Instance names this one program within the group, and must stay the same
	// between runs. With it, a program that crashed gets its topics back the
	// moment it restarts. Without it, Kafka first waits SessionTimeout for the
	// old one to come back. Two running programs must not share an instance.
	Instance string
	// SessionTimeout is how long Kafka waits for a program that went quiet
	// before it gives its topics to another. Default 10 seconds.
	SessionTimeout time.Duration
	// Topics to read. Empty means DefaultTopics.
	Topics []string
	// Domain is gcn.nasa.gov, or test.gcn.nasa.gov for NASA's test system.
	Domain string
	// OnlyNew skips what NASA still holds from the past month when the group
	// is used for the first time. Old heartbeats are always skipped.
	OnlyNew bool

	// The rest is for testing against a broker that is not NASA's.
	Brokers  []string // default kafka.<Domain>:9092
	TokenURL string   // default https://auth.<Domain>/oauth2/token
	Insecure bool     // no TLS
	Options  []kgo.Opt
}

// Message is one alert as NASA sent it.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Time      time.Time
	Value     []byte
	rec       *kgo.Record
}

// Client reads alerts. Use it from one goroutine, except for Heartbeats and
// Behind, which may run beside the rest.
type Client struct {
	cfg    Config
	kc     *kgo.Client
	Tokens *TokenSource
}

func (c *Config) fill() error {
	var missing []string
	for _, x := range []struct{ name, v string }{{"ClientID", c.ClientID}, {"ClientSecret", c.ClientSecret}, {"Group", c.Group}} {
		if strings.TrimSpace(x.v) == "" {
			missing = append(missing, x.name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("gcn: %s missing", strings.Join(missing, ", "))
	}
	if c.SessionTimeout == 0 {
		c.SessionTimeout = 10 * time.Second
	}
	if c.Domain == "" {
		c.Domain = "gcn.nasa.gov"
	}
	if len(c.Topics) == 0 {
		c.Topics = DefaultTopics
	}
	if len(c.Brokers) == 0 {
		c.Brokers = []string{"kafka." + c.Domain + ":9092"}
	}
	if c.TokenURL == "" {
		c.TokenURL = "https://auth." + c.Domain + "/oauth2/token"
	}
	return nil
}

// New makes a client. It does not connect until the first Poll or Ping.
func New(c Config) (*Client, error) {
	if err := c.fill(); err != nil {
		return nil, err
	}
	ts := &TokenSource{URL: c.TokenURL, ClientID: c.ClientID, ClientSecret: c.ClientSecret}
	start := kgo.NewOffset().AtStart()
	if c.OnlyNew {
		start = kgo.NewOffset().AtEnd()
	}
	cl := &Client{cfg: c, Tokens: ts}
	opts := append(cl.connect(),
		kgo.ConsumerGroup(c.Group),
		kgo.SessionTimeout(c.SessionTimeout),
		kgo.HeartbeatInterval(c.SessionTimeout/4),
		kgo.ConsumeTopics(slices.Compact(slices.Sorted(slices.Values(c.Topics)))...),
		kgo.ConsumeResetOffset(start),
		kgo.AdjustFetchOffsetsFn(onlyNewHeartbeats),
		kgo.DisableAutoCommit(),
		// Keep our topics while we work on what we polled, so that nobody
		// else in the group is given the same alerts meanwhile.
		kgo.BlockRebalanceOnPoll(),
		// Ask for little at a time. An answer that is not here after 15 seconds
		// is dropped and asked for again, and on a slow line 32 MB never were.
		// A single alert that is longer than this still comes, whole.
		kgo.FetchMaxBytes(4<<20),
		kgo.FetchMaxPartitionBytes(4<<20),
	)
	if c.Instance != "" {
		opts = append(opts, kgo.InstanceID(c.Instance))
	}
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("gcn: %w", err)
	}
	cl.kc = kc
	return cl, nil
}

// connect says how to reach the broker and sign in. Every connection of this
// client uses the same token.
func (c *Client) connect() []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.cfg.Brokers...),
		kgo.ClientID("burst-relay"),
		kgo.SASL(oauth.Oauth(func(ctx context.Context) (oauth.Auth, error) {
			t, err := c.Tokens.Token(ctx)
			return oauth.Auth{Token: t}, err
		})),
	}
	if !c.cfg.Insecure {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	return append(opts, c.cfg.Options...)
}

// onlyNewHeartbeats starts the heartbeat at its end each time. NASA keeps a
// month of them, and an old one does not show that the line is open now.
func onlyNewHeartbeats(_ context.Context, at map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	for p := range at[notice.HeartbeatTopic] {
		at[notice.HeartbeatTopic][p] = kgo.NewOffset().AtEnd()
	}
	return at, nil
}

// Ping checks that NASA's broker answers and accepts the sign-in.
func (c *Client) Ping(ctx context.Context) error { return c.kc.Ping(ctx) }

// Check asks the broker about each topic. A nil value means the topic can be
// read, even if it holds no alerts. NASA does not have every topic all the time.
func (c *Client) Check(ctx context.Context, topics []string) (map[string]error, error) {
	l, err := kadm.NewClient(c.kc).ListTopics(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("gcn: %w", err)
	}
	out := map[string]error{}
	for _, t := range topics {
		d, ok := l[t]
		switch {
		case !ok:
			out[t] = kerr.UnknownTopicOrPartition
		default:
			out[t] = d.Err
		}
	}
	return out, nil
}

// Poll waits for alerts and returns at most max of them. Problems with single
// topics come back as an error next to whatever was read from the others.
func (c *Client) Poll(ctx context.Context, max int) ([]Message, error) {
	f := c.kc.PollRecords(ctx, max)
	var errs []error
	f.EachError(func(topic string, _ int32, err error) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		if topic != "" {
			err = &TopicError{topic, err}
		}
		errs = append(errs, err)
	})
	out := make([]Message, 0, f.NumRecords())
	f.EachRecord(func(r *kgo.Record) {
		out = append(out, Message{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Time: r.Timestamp, Value: r.Value, rec: r})
	})
	return out, errors.Join(errs...)
}

// TopicError is a problem with one topic only.
type TopicError struct {
	Topic string
	Err   error
}

func (e *TopicError) Error() string {
	if errors.Is(e.Err, kerr.TopicAuthorizationFailed) {
		return e.Topic + ": your credentials do not cover this topic"
	}
	return e.Topic + ": " + e.Err.Error()
}
func (e *TopicError) Unwrap() error { return e.Err }

// Commit tells NASA these alerts have been dealt with.
func (c *Client) Commit(ctx context.Context, msgs []Message) error {
	recs := make([]*kgo.Record, 0, len(msgs))
	for _, m := range msgs {
		if m.rec != nil {
			recs = append(recs, m.rec)
		}
	}
	return c.kc.CommitRecords(ctx, recs...)
}

// Release lets another member of the group take over some topics. Call it once
// everything from the last Poll has been dealt with.
func (c *Client) Release() { c.kc.AllowRebalance() }

// Close leaves the group. Alerts that were not committed will come again.
// It takes at most a few seconds, even when the broker is gone.
func (c *Client) Close() {
	c.kc.AllowRebalance()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c.kc.LeaveGroupContext(ctx)
	c.kc.CloseAllowingRebalance()
}
