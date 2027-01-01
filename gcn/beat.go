package gcn

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/notice"
)

// Heartbeats calls f with the time at which each heartbeat from NASA came in,
// until the context ends or the topic cannot be read.
//
// It has a connection of its own, outside the group. The heartbeat topic has
// one partition, and a group gives each partition to one member, so of two
// programs that shared it one would hear nothing and think the line was down.
func (c *Client) Heartbeats(ctx context.Context, f func(at time.Time)) error {
	kc, err := kgo.NewClient(append(c.connect(),
		kgo.ConsumeTopics(notice.HeartbeatTopic),
		// NASA keeps a month of them, and an old one does not show that the
		// line is open now.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxBytes(1<<20),
	)...)
	if err != nil {
		return err
	}
	defer kc.Close()
	for {
		got := kc.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if got.NumRecords() > 0 {
			f(time.Now().UTC())
		}
		for _, e := range got.Errors() {
			if e.Topic == "" {
				return e.Err
			}
			return &TopicError{e.Topic, e.Err}
		}
	}
}
