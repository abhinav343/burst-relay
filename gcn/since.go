package gcn

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/notice"
)

// quiet is how long Since waits for the next alert that NASA said is there.
const quiet = 2 * time.Minute

// Since calls f with every alert that NASA has from a time until now, and then
// ends. Heartbeats are left out, and so are topics that NASA does not have at
// the moment. If any other topic cannot be read to its end, that is an error.
//
// It is not part of any group: it ignores Config.Group and Config.Instance,
// commits nothing, and takes nothing away from a program that is reading.
func Since(ctx context.Context, c Config, from time.Time, f func(Message)) error {
	c.Group = cmp.Or(c.Group, "none") // asked for by fill, and not used
	if err := c.fill(); err != nil {
		return err
	}
	// Not New, because its connection joins the group.
	cl := &Client{cfg: c, Tokens: &TokenSource{URL: c.TokenURL, ClientID: c.ClientID, ClientSecret: c.ClientSecret}}
	at, ends, err := cl.window(ctx, from)
	if err != nil || len(at) == 0 {
		return err
	}
	kc, err := kgo.NewClient(append(cl.connect(),
		kgo.ConsumePartitions(at),
		// If NASA throws away what we are about to read, say so and do not
		// go on behind the gap.
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		// Kafka's own marks have offsets too, and one can be the last.
		kgo.KeepControlRecords(),
		kgo.FetchMaxBytes(4<<20), // as in New
		kgo.FetchMaxPartitionBytes(4<<20),
	)...)
	if err != nil {
		return fmt.Errorf("gcn: %w", err)
	}
	defer kc.Close()
	for len(ends) > 0 {
		pctx, cancel := context.WithTimeout(ctx, quiet)
		got := kc.PollFetches(pctx)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, e := range got.Errors() {
			if errors.Is(e.Err, context.DeadlineExceeded) {
				return fmt.Errorf("gcn: nothing came for %v, and %d topics are not read to the end", quiet, len(ends))
			}
			if e.Topic == "" {
				return fmt.Errorf("gcn: %w", e.Err)
			}
			return &TopicError{e.Topic, e.Err}
		}
		got.EachRecord(func(r *kgo.Record) {
			p := partition{r.Topic, r.Partition}
			end, open := ends[p]
			if !open || r.Offset >= end {
				return // came after we began
			}
			if r.Offset == end-1 {
				delete(ends, p)
			}
			if !r.Attrs.IsControl() {
				f(Message{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Time: r.Timestamp, Value: r.Value})
			}
		})
	}
	return nil
}

var errSilent = errors.New("NASA did not say where it begins or ends")

type partition struct {
	topic string
	n     int32
}

// window finds where each topic stood at a time and where it ends now. Topics
// with nothing in between are left out.
func (c *Client) window(ctx context.Context, from time.Time) (map[string]map[int32]kgo.Offset, map[partition]int64, error) {
	var topics []string
	for _, t := range c.cfg.Topics {
		if !notice.IsHeartbeat(t) {
			topics = append(topics, t)
		}
	}
	if len(topics) == 0 {
		return nil, nil, errors.New("gcn: no topics with alerts") // no names would mean every topic there is
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	kc, err := kgo.NewClient(c.connect()...)
	if err != nil {
		return nil, nil, fmt.Errorf("gcn: %w", err)
	}
	defer kc.Close()
	adm := kadm.NewClient(kc)
	starts, err := adm.ListOffsetsAfterMilli(ctx, from.UnixMilli(), topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("gcn: where to begin: %w", err)
	}
	stops, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, nil, fmt.Errorf("gcn: where the topics end: %w", err)
	}
	at, ends, found := map[string]map[int32]kgo.Offset{}, map[partition]int64{}, false
	for _, t := range topics {
		if len(stops[t]) == 0 {
			return nil, nil, &TopicError{t, errSilent}
		}
		for p, stop := range stops[t] {
			start, ok := starts.Lookup(t, p)
			err := cmp.Or(stop.Err, start.Err)
			if errors.Is(err, kerr.UnknownTopicOrPartition) {
				continue // NASA does not have every topic all the time
			}
			if err == nil && (!ok || start.Offset < 0) {
				err = errSilent
			}
			if err != nil {
				return nil, nil, &TopicError{t, err}
			}
			found = true
			if start.Offset >= stop.Offset {
				continue
			}
			if at[t] == nil {
				at[t] = map[int32]kgo.Offset{}
			}
			at[t][p] = kgo.NewOffset().At(start.Offset)
			ends[partition{t, p}] = stop.Offset
		}
	}
	if !found {
		return nil, nil, errors.New("gcn: NASA has none of these topics")
	}
	return at, ends, nil
}
