package lab

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/abhinav343/burst-relay/internal/e2e"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/notice"
)

// Load is how fast alerts go through one relay.
type Load struct {
	// One at a time: from handing the alert to the broker until the receiver
	// has it, in milliseconds.
	Calm      int     `json:"calm_alerts"`
	MedianMS  float64 `json:"median_ms"`
	P99MS     float64 `json:"p99_ms"`
	LongestMS float64 `json:"longest_ms"`
	// All at once.
	Flood      int     `json:"flood_alerts"`
	StoredIn   float64 `json:"stored_in_seconds"`
	ReceivedIn float64 `json:"received_in_seconds"`
}

// Measure runs both parts.
func Measure(ctx context.Context, pr Programs, dbURL, dir string, calm, flood int) (l Load, err error) {
	bk, err := sim.Start(sim.Options{Topics: []string{e2e.Topic, notice.HeartbeatTopic}})
	if err != nil {
		return l, err
	}
	defer bk.Close()
	bctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go bk.Beat(bctx, time.Second)
	recv := e2e.NewReceiver(0)
	defer recv.Close()
	rel := e2e.NewRelay(pr.Relay, dbURL, bk, e2e.Topic+","+notice.HeartbeatTopic, filepath.Join(dir, "log"))
	if err := rel.Start(); err != nil {
		return l, err
	}
	defer rel.Kill()
	if err := rel.Up(20 * time.Second); err != nil {
		return l, err
	}
	if err := rel.Subscribe(recv.URL, `{}`); err != nil {
		return l, err
	}
	until := func(f func() bool) error {
		for end := time.Now().Add(2 * time.Minute); !f(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				return fmt.Errorf("waited too long: %+v", recv.Tally())
			}
		}
		return nil
	}
	if err := bk.Publish(ctx, e2e.Topic, e2e.Alert(-1)); err != nil {
		return l, err
	}
	if err := until(func() bool { return recv.Tally().Events == 1 }); err != nil {
		return l, err
	}

	sent := map[string]time.Time{}
	for i := range calm {
		sent[fmt.Sprintf("swift:%d", i)] = time.Now()
		if err := bk.Publish(ctx, e2e.Topic, e2e.Alert(i)); err != nil {
			return l, err
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := until(func() bool { return recv.Tally().Events == calm+1 }); err != nil {
		return l, err
	}
	var ms []float64
	for _, g := range recv.Got() {
		if t, ok := sent[g.Event]; ok {
			ms = append(ms, float64(g.At.Sub(t).Microseconds())/1000)
		}
	}
	slices.Sort(ms)
	l.Calm, l.MedianMS, l.P99MS, l.LongestMS = calm, ms[len(ms)/2], ms[len(ms)*99/100], ms[len(ms)-1]

	// The flood waits in the broker while the relay is down, as after an outage.
	rel.Kill()
	for i := range flood {
		if err := bk.Publish(ctx, e2e.Topic, e2e.Alert(calm+i)); err != nil {
			return l, err
		}
	}
	if err := rel.Start(); err != nil {
		return l, err
	}
	if err := rel.Up(20 * time.Second); err != nil {
		return l, err
	}
	start := time.Now()
	all := calm + flood + 1
	if err := until(func() bool {
		if l.StoredIn == 0 {
			if m, err := rel.Status(); err == nil && m["notices"] == float64(all) {
				l.StoredIn = time.Since(start).Seconds()
			}
		}
		return recv.Tally().Events == all
	}); err != nil {
		return l, err
	}
	l.Flood, l.ReceivedIn = flood, time.Since(start).Seconds()
	if t := recv.Tally(); t.Calls != all {
		return l, fmt.Errorf("%d calls for %d alerts", t.Calls, all)
	}
	return l, nil
}
