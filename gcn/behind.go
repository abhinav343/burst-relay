package gcn

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/abhinav343/burst-relay/notice"
)

// Behind tells how many alerts NASA holds that the group has not committed yet,
// over all topics of this client and whichever member reads them. Heartbeats do
// not count.
//
// With OnlyNew, a topic counts from the group's first commit in it, because
// before that NASA cannot tell what was skipped from what is waiting.
func (c *Client) Behind(ctx context.Context) (int64, error) {
	var topics []string
	for _, t := range c.cfg.Topics {
		if !notice.IsHeartbeat(t) {
			topics = append(topics, t)
		}
	}
	if len(topics) == 0 {
		return 0, nil // no names would mean every topic there is
	}
	adm := kadm.NewClient(c.kc)
	// What was read first and the ends last, so that an alert that comes in
	// between counts as waiting and never the other way round.
	read, err := adm.FetchOffsets(ctx, c.cfg.Group)
	if err != nil {
		return 0, fmt.Errorf("gcn: how far we have read: %w", err)
	}
	starts, err := adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return 0, fmt.Errorf("gcn: where the topics start: %w", err)
	}
	ends, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return 0, fmt.Errorf("gcn: where the topics end: %w", err)
	}
	var n int64
	for _, t := range topics {
		for p, end := range ends[t] {
			if end.Err != nil {
				continue // NASA does not have every topic all the time
			}
			from := int64(0)
			if s, ok := starts.Lookup(t, p); ok && s.Err == nil {
				from = s.Offset
			}
			if r, ok := read.Lookup(t, p); ok && r.Err == nil && r.At >= 0 {
				from = max(from, r.At) // alerts NASA has thrown away are not waiting
			} else if c.cfg.OnlyNew {
				continue
			}
			n += max(0, end.Offset-from)
		}
	}
	return n, nil
}
