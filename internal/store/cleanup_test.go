package store

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/filter"
)

// finish marks the deliveries of these alerts as over at a time.
func finish(t *testing.T, s *Store, state string, at time.Time, seqs ...int64) {
	t.Helper()
	if _, err := s.pool.Exec(ctx, `UPDATE deliveries SET state = $1, finished_at = $2 WHERE notice_seq = ANY($3)`, state, at, seqs); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO attempts SELECT id, 1, $1, 5, 200, '' FROM deliveries WHERE notice_seq = ANY($2)`, at, seqs); err != nil {
		t.Fatal(err)
	}
}

func left(t *testing.T, s *Store, sub string) (seqs []int64) {
	t.Helper()
	for _, d := range must[[]Delivery](t)(s.Deliveries(ctx, op, sub, "", 500)) {
		seqs = append(seqs, d.NoticeSeq)
	}
	slices.Sort(seqs)
	return seqs
}

func TestCleanUpKeepsWhatIsNeeded(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	must[int](t)(s.Save(ctx, []Incoming{
		msg(1, "fermi:1", "initial", nil), // old, and 2 is newer: goes
		msg(2, "fermi:1", "update", nil),  // the newest of its event: stays
		msg(3, "", "initial", nil),        // old, belongs to no event: goes
		msg(4, "", "initial", nil),        // old and given up: goes
		msg(5, "", "initial", nil),        // finished lately: stays
		msg(6, "", "initial", nil),        // still waiting: stays, however old
	}, t0))
	old, limit := t0, t0.Add(KeepDeliveries)
	finish(t, s, "done", old, 1, 2, 3)
	finish(t, s, "dead", old, 4)
	finish(t, s, "done", limit.Add(time.Second), 5)
	if n := must[int64](t)(s.CleanUp(ctx, limit)); n != 3 {
		t.Errorf("removed %d, want 3", n)
	}
	if got, want := left(t, s, sub.ID), []int64{2, 5, 6}; !slices.Equal(got, want) {
		t.Errorf("left %v, want %v", got, want)
	}
	if c := must[Counts](t)(s.Count(ctx, t0)); c.Notices != 6 {
		t.Errorf("%d alerts left, want all 6", c.Notices)
	}
	var tries int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM attempts`).Scan(&tries); err != nil || tries != 2 {
		t.Errorf("%d tries left, want 2 (%v)", tries, err)
	}
}

func TestRetractionAfterCleanUp(t *testing.T) {
	s := open(t)
	sharp := must[Subscription](t)(s.AddSubscription(ctx, op, "sharp", "http://x", filter.Filter{MaxErrorDeg: p(1)}, t0))
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", p(0.5)), msg(2, "fermi:1", "update", p(0.4))}, t0))
	finish(t, s, "done", t0, 1, 2)
	late := t0.Add(3 * KeepDeliveries)
	must[int64](t)(s.CleanUp(ctx, late))
	must[int](t)(s.Save(ctx, []Incoming{msg(3, "fermi:1", "retraction", nil)}, late))
	d := must[[]Delivery](t)(s.Deliveries(ctx, op, sharp.ID, "pending", 0))
	if len(d) != 1 || d[0].AlertType != "retraction" || !d[0].Followed {
		t.Fatalf("the late retraction was not queued: %+v", d)
	}
}

func TestCleanUpInManySteps(t *testing.T) {
	s := open(t)
	must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	var in []Incoming
	for i := range int64(2500) {
		in = append(in, msg(i, "", "initial", nil))
	}
	must[int](t)(s.Save(ctx, in, t0))
	if _, err := s.pool.Exec(ctx, `UPDATE deliveries SET state = 'done', finished_at = $1`, t0); err != nil {
		t.Fatal(err)
	}
	if n := must[int64](t)(s.CleanUp(ctx, t0.Add(time.Hour))); n != 2500 {
		t.Fatalf("removed %d, want 2500", n)
	}
}

func TestKeepCleanRunsByItself(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	cctx, stop := context.WithCancel(ctx)
	over := make(chan struct{})
	go func() { defer close(over); s.KeepClean(cctx, 20*time.Millisecond, slog.New(slog.DiscardHandler)) }()
	defer func() { stop(); <-over }()
	for i := range int64(2) { // the second one shows that it runs again
		must[int](t)(s.Save(ctx, []Incoming{msg(i, "", "initial", nil)}, t0))
		finish(t, s, "done", time.Now().Add(-KeepDeliveries-time.Hour), i+1)
		for end := time.Now().Add(5 * time.Second); len(left(t, s, sub.ID)) > 0; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("delivery %d was not removed", i+1)
			}
		}
	}
}
