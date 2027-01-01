package store

import (
	"bytes"
	"context"
	"errors"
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

// withMap is an alert of a gravitational-wave detector: a megabyte, nearly all
// of it a sky map.
func withMap(offset int64, test bool) Incoming {
	x := msg(offset, "lvk:1", "initial", nil)
	x.Raw = append(x.Raw, bytes.Repeat([]byte("U0lN"), 250_000)...)
	x.Notice.Test, x.Notice.HasSkymap = test, true
	return x
}

func TestOldMapsOfTestAlertsGo(t *testing.T) {
	s := open(t)
	small := msg(3, "lvk:1", "initial", nil) // only a link to its map
	small.Notice.Test, small.Notice.HasSkymap = true, true
	old := []Incoming{withMap(1, true), withMap(2, false), small}
	must[int](t)(s.Save(ctx, old, t0))
	week := t0.Add(KeepTestMaps)
	must[int](t)(s.Save(ctx, []Incoming{withMap(4, true)}, week))
	if n := must[int64](t)(s.DropTestMaps(ctx, week)); n != 1 {
		t.Errorf("removed %d maps, want 1", n)
	}
	for seq, want := range map[int64]error{1: ErrNotKept, 2: nil, 3: nil, 4: nil} {
		if b, _, err := s.Raw(ctx, seq); !errors.Is(err, want) || err == nil && len(b) == 0 {
			t.Errorf("alert %d: %d bytes, error %v, want %v", seq, len(b), err, want)
		}
	}
	if x := must[Stored](t)(s.Notice(ctx, 1)); x.Title == "" || !x.HasSkymap || x.Size != 0 {
		t.Errorf("the alert itself should stay: %+v", x)
	}
	// NASA may send it again, and it must not count as a new one.
	if n := must[int](t)(s.Save(ctx, old[:1], week)); n != 0 {
		t.Error("stored an alert twice")
	}
	if n := must[int64](t)(s.DropTestMaps(ctx, week)); n != 0 {
		t.Errorf("removed %d maps again", n)
	}
}

// The version before keeps them in the first table, and may still be running.
func TestOldMapsGoFromWhereverTheyAre(t *testing.T) {
	s := open(t)
	now := time.Now()
	must[int](t)(s.Save(ctx, []Incoming{withMap(1, true), withMap(2, true)}, now.Add(-KeepTestMaps-time.Hour)))
	asBefore(t, s)
	cctx, stop := context.WithCancel(ctx)
	over := make(chan struct{})
	go func() { defer close(over); s.KeepClean(cctx, time.Hour, slog.New(slog.DiscardHandler)) }()
	defer func() { stop(); <-over }()
	must[int](t)(s.Save(ctx, []Incoming{withMap(3, true)}, now))
	for end := now.Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		_, _, err1 := s.Raw(ctx, 1)
		_, _, err2 := s.Raw(ctx, 2)
		if errors.Is(err1, ErrNotKept) && errors.Is(err2, ErrNotKept) {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("the old maps are still there: %v, %v", err1, err2)
		}
	}
	whole(t, s, 3)
}

func TestAnAlertThatCameEmptyIsNotCalledRemoved(t *testing.T) {
	s := open(t)
	x := msg(1, "", "initial", nil)
	x.Raw = nil
	must[int](t)(s.Save(ctx, []Incoming{x}, t0))
	if b, _, err := s.Raw(ctx, 1); err != nil || len(b) != 0 {
		t.Errorf("%q, %v", b, err)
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
	must[int](t)(s.Save(ctx, []Incoming{withMap(9, true)}, time.Now().Add(-KeepTestMaps-time.Hour)))
	seq := must[int64](t)(s.LastSeq(ctx))
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, _, err := s.Raw(ctx, seq); errors.Is(err, ErrNotKept) {
			return
		}
		if time.Now().After(end) {
			t.Fatal("the old map of a test alert was not removed")
		}
	}
}
