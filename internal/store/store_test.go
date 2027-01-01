package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/notice"
)

var (
	ctx = context.Background()
	t0  = time.Date(2027, 1, 10, 16, 0, 0, 0, time.UTC)
)

func open(t testing.TB) *Store {
	t.Helper()
	s, err := Open(ctx, pgtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func p(v float64) *float64 { return &v }

func msg(offset int64, event, typ string, errDeg *float64) Incoming {
	n := notice.Notice{Topic: "t", Format: "json", Mission: "Fermi", Kind: notice.KindBurst, EventKey: event, AlertType: typ, Title: "Fermi " + event}
	if errDeg != nil {
		n.RA, n.Dec, n.ErrorDeg = p(10), p(20), errDeg
	}
	return Incoming{Source: "test", Topic: "t", Offset: offset, Raw: fmt.Appendf(nil, "%s %d", event, offset), Notice: n}
}

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func TestSavingTwiceKeepsOne(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	in := []Incoming{msg(1, "fermi:1", "initial", nil), msg(2, "fermi:2", "initial", nil)}
	if n := must[int](t)(s.Save(ctx, in, t0)); n != 2 {
		t.Fatalf("saved %d", n)
	}
	in = append(in, msg(3, "fermi:3", "initial", nil))
	if n := must[int](t)(s.Save(ctx, in, t0)); n != 1 {
		t.Fatalf("saved %d the second time, want 1", n)
	}
	if d := must[[]Delivery](t)(s.Deliveries(ctx, op, sub.ID, "", 0)); len(d) != 3 {
		t.Fatalf("%d deliveries, want 3", len(d))
	}
}

func TestRebuiltTopicIsNotMistakenForOldAlerts(t *testing.T) {
	s := open(t)
	a, b := msg(0, "fermi:1", "initial", nil), msg(0, "fermi:2", "initial", nil) // same offset, other content
	must[int](t)(s.Save(ctx, []Incoming{a}, t0))
	if n := must[int](t)(s.Save(ctx, []Incoming{b}, t0)); n != 1 {
		t.Fatal("an alert was lost because its offset had been used before")
	}
}

func TestRetractionFollowsWhateverTheFilterSays(t *testing.T) {
	s := open(t)
	sharp := must[Subscription](t)(s.AddSubscription(ctx, op, "sharp", "http://x", filter.Filter{MaxErrorDeg: p(1)}, t0))
	must[int](t)(s.Save(ctx, []Incoming{
		msg(1, "fermi:1", "initial", p(0.5)), // wanted
		msg(2, "fermi:2", "initial", p(9)),   // too vague
		msg(3, "fermi:1", "update", p(9)),    // follows 1
		msg(4, "fermi:1", "retraction", nil), // follows 1
		msg(5, "fermi:2", "retraction", nil), // was never sent
	}, t0))
	d := must[[]Delivery](t)(s.Deliveries(ctx, op, sharp.ID, "", 0))
	var got []string
	for _, x := range d {
		got = append(got, fmt.Sprintf("%s %v", x.AlertType, x.Followed))
	}
	if want := []string{"retraction true", "update true", "initial false"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestReaderNeverSkipsANumber(t *testing.T) {
	s := open(t)
	const writers, each = 8, 25
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				m := msg(int64(i), fmt.Sprintf("fermi:%d-%d", w, i), "initial", nil)
				m.Partition = int32(w)
				if _, err := s.Save(ctx, []Incoming{m}, t0); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	seen, after, finished := map[int64]bool{}, int64(0), false
	for {
		select {
		case <-done:
			finished = true
		default:
		}
		l := must[[]Stored](t)(s.Notices(ctx, Query{After: after, OldestFirst: true}))
		for _, x := range l {
			seen[x.Seq], after = true, x.Seq
		}
		if finished && len(l) == 0 {
			break
		}
	}
	if len(seen) != writers*each {
		t.Fatalf("the reader saw %d of %d", len(seen), writers*each)
	}
}

func TestOneStrangeAlertDoesNotStopTheRest(t *testing.T) {
	s := open(t)
	bad := msg(2, "fermi:2", "initial", nil)
	bad.Notice.Title = "a\x00b" // PostgreSQL refuses this
	if n := must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil), bad, msg(3, "fermi:3", "initial", nil)}, t0)); n != 3 {
		t.Fatalf("saved %d", n)
	}
	raw, _, err := s.Raw(ctx, must[int64](t)(s.LastSeq(ctx))-1)
	if err != nil || string(raw) != "fermi:2 2" {
		t.Fatalf("the original bytes must survive: %q %v", raw, err)
	}
}

func claim(t *testing.T, s *Store, sub Subscription, now time.Time) []Job {
	t.Helper()
	return must[[]Job](t)(s.Claim(ctx, "me", sub.ID, 10, now, 30*time.Second))
}

func TestClaimKeepsOrderWithinAnEvent(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil), msg(2, "fermi:1", "retraction", nil),
		msg(3, "fermi:2", "initial", nil), msg(4, "", "initial", nil), msg(5, "", "initial", nil)}, t0))
	jobs := claim(t, s, sub, t0)
	if len(jobs) != 4 || jobs[0].Notice.EventKey != "fermi:1" || jobs[1].Notice.EventKey != "fermi:2" {
		t.Fatalf("want the first of each event and both without one, got %+v", jobs)
	}
	if again := claim(t, s, sub, t0.Add(29*time.Second)); len(again) != 0 {
		t.Fatalf("handed out twice: %+v", again)
	}
	// The first sender never came back. After the lease someone else gets them.
	late := claim(t, s, sub, t0.Add(31*time.Second))
	if len(late) != 4 || late[0].Attempt != 2 {
		t.Fatalf("%+v", late)
	}
	// The old sender turns up after all: it must not undo anything.
	if err := s.Finish(ctx, sub.ID, jobs[0], Result{State: "dead"}, t0.Add(32*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.Finish(ctx, sub.ID, late[0], Result{State: "done", Status: 200}, t0.Add(33*time.Second)); err != nil {
		t.Fatal(err)
	}
	next := claim(t, s, sub, t0.Add(34*time.Second))
	if len(next) != 1 || next[0].Notice.AlertType != "retraction" {
		t.Fatalf("the retraction should be free to go now: %+v", next)
	}
}

func TestLateSenderCannotUndoANewerTry(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	older := claim(t, s, sub, t0)
	newer := claim(t, s, sub, t0.Add(31*time.Second)) // the first lease has run out
	if len(older) != 1 || len(newer) != 1 {
		t.Fatal(older, newer)
	}
	fail := Result{State: "dead", Status: 500}
	state := func() string { return must[[]Delivery](t)(s.Deliveries(ctx, op, sub.ID, "", 10))[0].State }
	// The older one gives up while the newer one is still trying.
	if err := s.Finish(ctx, sub.ID, older[0], fail, t0.Add(32*time.Second)); err != nil || state() != "pending" {
		t.Fatal("the older try ended the newer one:", err, state())
	}
	if err := s.Finish(ctx, sub.ID, newer[0], Result{State: "done", Status: 200}, t0.Add(33*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.Finish(ctx, sub.ID, older[0], fail, t0.Add(34*time.Second)); err != nil || state() != "done" {
		t.Fatal("a late failure undid a success:", err, state())
	}
}

func TestARestartedRelayTakesItsWorkBack(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	claim(t, s, sub, t0)
	must[int64](t)(s.TakeBack(ctx, "someone else"))
	if got := claim(t, s, sub, t0); len(got) != 0 {
		t.Fatal("took work from a relay that is still running")
	}
	if n := must[int64](t)(s.TakeBack(ctx, "me")); n != 1 {
		t.Fatal(n)
	}
	if got := claim(t, s, sub, t0); len(got) != 1 {
		t.Fatal("should be free at once")
	}
}

func TestTwoSendersNeverGetTheSameJob(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	var in []Incoming
	for i := range int64(60) {
		in = append(in, msg(i, fmt.Sprintf("fermi:%d", i), "initial", nil))
	}
	must[int](t)(s.Save(ctx, in, t0))
	var mu sync.Mutex
	got := map[int64]int{}
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 40 {
				jobs, err := s.Claim(ctx, "me", sub.ID, 3, t0, time.Minute)
				if err != nil {
					t.Error(err)
				}
				mu.Lock()
				for _, j := range jobs {
					got[j.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	for id, n := range got {
		if n != 1 {
			t.Errorf("delivery %d handed out %d times", id, n)
		}
	}
	if len(got) != 60 {
		t.Errorf("%d of 60 handed out", len(got))
	}
}

func TestRecoveryPullsTheRestForward(t *testing.T) {
	s := open(t)
	sub := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", filter.Filter{}, t0))
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil), msg(2, "fermi:2", "initial", nil)}, t0))
	jobs := claim(t, s, sub, t0)
	for _, j := range jobs {
		s.Finish(ctx, sub.ID, j, Result{State: "pending", NextAt: t0.Add(time.Hour), Status: 503, Error: "down"}, t0)
	}
	if x := must[Subscription](t)(s.Subscription(ctx, op, sub.ID)); x.FailingSince == nil || x.Waiting != 2 {
		t.Fatalf("%+v", x)
	}
	if got := claim(t, s, sub, t0.Add(time.Minute)); len(got) != 0 {
		t.Fatal("too early")
	}
	s.SendAgain(ctx, op, jobs[0].ID, t0.Add(time.Minute))
	j := claim(t, s, sub, t0.Add(time.Minute))
	s.Finish(ctx, sub.ID, j[0], Result{State: "done", Status: 200}, t0.Add(time.Minute))
	if got := claim(t, s, sub, t0.Add(time.Minute)); len(got) != 1 {
		t.Fatal("the other one should not wait an hour once the receiver is back")
	}
	if tr := must[[]Try](t)(s.Tries(ctx, op, jobs[0].ID)); len(tr) != 2 || tr[0].Status != 503 || tr[1].Status != 200 {
		t.Fatalf("%+v", tr)
	}
}

func TestSubscriptionLife(t *testing.T) {
	s := open(t)
	f := filter.Filter{Kinds: []string{"burst"}, Visible: &filter.Site{Lat: 1, Lon: 2}}
	x := must[Subscription](t)(s.AddSubscription(ctx, op, "a", "http://x", f, t0))
	name, off := "b", false
	if err := s.ChangeSubscription(ctx, op, x.ID, Change{Name: &name, Active: &off}); err != nil {
		t.Fatal(err)
	}
	got := must[Subscription](t)(s.Subscription(ctx, op, x.ID))
	if got.Name != "b" || got.Active || got.PausedReason != "paused by hand" || got.Filter.Visible == nil || got.URL != "http://x" {
		t.Fatalf("%+v", got)
	}
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	if d := must[[]Delivery](t)(s.Deliveries(ctx, op, x.ID, "", 0)); len(d) != 0 {
		t.Fatal("a paused subscription should not queue")
	}
	on, empty := true, filter.Filter{}
	s.ChangeSubscription(ctx, op, x.ID, Change{Active: &on, Filter: &empty})
	got = must[Subscription](t)(s.Subscription(ctx, op, x.ID))
	if !got.Active || got.PausedReason != "" || got.Filter.Visible != nil {
		t.Fatalf("%+v", got)
	}
	secret := must[string](t)(s.NewSecret(ctx, op, x.ID))
	if secret == x.Secret || must[[]Subscription](t)(s.Active(ctx))[0].Secret != secret {
		t.Fatal("secret not replaced")
	}
	must[int](t)(s.Save(ctx, []Incoming{msg(2, "fermi:2", "initial", nil)}, t0))
	if err := s.DeleteSubscription(ctx, op, x.ID); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{s.DeleteSubscription(ctx, op, x.ID), s.ChangeSubscription(ctx, op, "no", Change{}), s.SendAgain(ctx, op, 999, t0), s.Pause(ctx, "no", "")} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("got %v", err)
		}
	}
	if _, err := s.Notice(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Errorf("got %v", err)
	}
}

func TestSearch(t *testing.T) {
	s := open(t)
	a, b, c := msg(1, "fermi:1", "initial", nil), msg(2, "fermi:100%", "initial", nil), msg(3, "fermi:3", "initial", nil)
	c.Notice.Test, c.Notice.Mission = true, "Swift"
	must[int](t)(s.Save(ctx, []Incoming{a, b, c}, t0))
	for _, x := range []struct {
		q    Query
		want int
	}{{Query{}, 3}, {Query{Text: "100%"}, 1}, {Query{Text: "FERMI"}, 3}, {Query{Text: "_"}, 0}, {Query{Mission: "swift"}, 1},
		{Query{HideTests: true}, 2}, {Query{EventKey: "fermi:1"}, 1}, {Query{Kind: "neutrino"}, 0}, {Query{Limit: 2}, 2}} {
		if l := must[[]Stored](t)(s.Notices(ctx, x.q)); len(l) != x.want {
			t.Errorf("%+v: %d, want %d", x.q, len(l), x.want)
		}
	}
	if c := must[Counts](t)(s.Count(ctx, t0)); c.Notices != 3 {
		t.Errorf("%+v", c)
	}
}

func TestListen(t *testing.T) {
	s := open(t)
	lctx, cancel := context.WithCancel(ctx)
	hit := make(chan struct{}, 10)
	end := make(chan error, 1)
	go func() { end <- s.Listen(lctx, func() { hit <- struct{}{} }) }()
	<-hit // listening
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	select {
	case <-hit:
	case <-time.After(5 * time.Second):
		t.Fatal("no word of the new alert")
	}
	cancel()
	if err := <-end; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
