// Package lab measures what common ways of reading GCN lose and repeat when
// the program dies.
package lab

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/notice"
)

// Ways to read.
const (
	QuickStart  = "quick-start"
	FixedName   = "fixed-name"
	CommitAfter = "commit-after"
	BurstRelay  = "burst-relay"
)

// Ways lists them in the order of the test plan.
var Ways = []string{QuickStart, FixedName, CommitAfter, BurstRelay}

// Reader is one of the three simple programs. It reads one alert at a time,
// works on it, and posts it to the receiver.
type Reader struct {
	Way    string
	Broker string
	Topic  string
	Group  string
	To     string
	Work   time.Duration
	Timer  time.Duration // between commits, for FixedName
}

// Run reads until the context ends or the process is killed.
func (r Reader) Run(ctx context.Context) error {
	opts := []kgo.Opt{kgo.SeedBrokers(r.Broker), kgo.ConsumeTopics(r.Topic), kgo.DisableAutoCommit(), kgo.FetchMaxWait(100 * time.Millisecond),
		// The same quick return after a crash as Burst Relay has, so that the
		// comparison is about when offsets are committed and nothing else.
		kgo.InstanceID(r.Way), kgo.SessionTimeout(10 * time.Second)}
	switch r.Way {
	case QuickStart:
		b := make([]byte, 16)
		rand.Read(b)
		opts = append(opts, kgo.ConsumerGroup(hex.EncodeToString(b)), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	case FixedName, CommitAfter:
		opts = append(opts, kgo.ConsumerGroup(r.Group), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	default:
		return fmt.Errorf("unknown way %q", r.Way)
	}
	c, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer c.Close()

	var mu sync.Mutex
	var handed *kgo.Record // the last alert given to the program
	if r.Way == FixedName {
		go func() {
			for t := time.NewTicker(r.Timer); ; {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
				mu.Lock()
				rec := handed
				handed = nil
				mu.Unlock()
				if rec != nil {
					c.CommitRecords(ctx, rec)
				}
			}
		}()
	}
	for {
		f := c.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			return nil
		}
		for _, rec := range f.Records() {
			mu.Lock()
			handed = rec
			mu.Unlock()
			if err := r.work(ctx, rec.Value); err != nil {
				return err
			}
			if r.Way == CommitAfter {
				if err := c.CommitRecords(ctx, rec); err != nil {
					return err
				}
			}
		}
	}
}

func (r Reader) work(ctx context.Context, raw []byte) error {
	n := notice.Parse(r.Topic, raw)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(r.Work):
	}
	b, _ := json.Marshal(map[string]string{"event": n.EventKey})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.To, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("webhook-id", n.EventKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return errors.New(resp.Status)
	}
	return nil
}
