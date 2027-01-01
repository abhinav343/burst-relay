package store

import (
	"errors"
	"sync"
	"testing"

	"github.com/abhinav343/burst-relay/internal/filter"
)

var (
	op  = Who{Operator: true}
	ann = Who{Owner: "ann"}
	ben = Who{Owner: "ben"}
)

func ids(l []Subscription) (out []string) {
	for _, x := range l {
		out = append(out, x.ID)
	}
	return out
}

func rows(t *testing.T, s *Store, sql string, args ...any) (n int) {
	t.Helper()
	if err := s.pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestOwnersAreApart(t *testing.T) {
	s := open(t)
	a := must[Subscription](t)(s.AddSubscription(ctx, ann, "ann's", "http://a", filter.Filter{}, t0))
	b := must[Subscription](t)(s.AddSubscription(ctx, ben, "ben's", "http://b", filter.Filter{}, t0.Add(1)))
	if _, err := s.pool.Exec(ctx, `UPDATE subscriptions SET active = true`); err != nil {
		t.Fatal(err)
	}
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	d := must[[]Delivery](t)(s.Deliveries(ctx, ann, a.ID, "", 0))[0].ID
	before := must[Subscription](t)(s.Subscription(ctx, ann, a.ID))

	name := "taken"
	for what, err := range map[string]error{
		"see":        second(s.Subscription(ctx, ben, a.ID)),
		"change":     s.ChangeSubscription(ctx, ben, a.ID, Change{Name: &name}),
		"secret":     second(s.NewSecret(ctx, ben, a.ID)),
		"deliveries": second(s.Deliveries(ctx, ben, a.ID, "", 0)),
		"tries":      second(s.Tries(ctx, ben, d)),
		"again":      s.SendAgain(ctx, ben, d, t0),
		"delete":     s.DeleteSubscription(ctx, ben, a.ID),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("ben can %s what is ann's: %v", what, err)
		}
	}
	after := must[Subscription](t)(s.Subscription(ctx, ann, a.ID))
	if after.Name != before.Name || after.Secret != before.Secret {
		t.Error("ben changed what is ann's")
	}
	if l := ids(must[[]Subscription](t)(s.Subscriptions(ctx, ben))); len(l) != 1 || l[0] != b.ID {
		t.Errorf("ben sees %v", l)
	}
	if l := ids(must[[]Subscription](t)(s.Subscriptions(ctx, op))); len(l) != 2 {
		t.Errorf("the operator sees %v", l)
	}
}

func second[T any](_ T, err error) error { return err }

func TestOwnersCanDoEverythingWithTheirOwn(t *testing.T) {
	s := open(t)
	a := must[Subscription](t)(s.AddSubscription(ctx, ann, "a", "http://a", filter.Filter{}, t0))
	if _, err := s.pool.Exec(ctx, `UPDATE subscriptions SET active = true`); err != nil {
		t.Fatal(err)
	}
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	d := must[[]Delivery](t)(s.Deliveries(ctx, ann, a.ID, "", 0))[0].ID
	name := "dome"
	if err := errors.Join(second(s.Tries(ctx, ann, d)), s.SendAgain(ctx, ann, d, t0), second(s.NewSecret(ctx, ann, a.ID)),
		s.ChangeSubscription(ctx, ann, a.ID, Change{Name: &name}), s.DeleteSubscription(ctx, ann, a.ID)); err != nil {
		t.Fatal(err)
	}
}

func TestNobodyFindsNothing(t *testing.T) {
	s := open(t)
	x := must[Subscription](t)(s.AddSubscription(ctx, op, "the operator's", "http://x", filter.Filter{}, t0))
	if l := must[[]Subscription](t)(s.Subscriptions(ctx, Who{})); len(l) != 0 {
		t.Error("nobody sees", ids(l))
	}
	if _, err := s.Subscription(ctx, Who{}, x.ID); !errors.Is(err, ErrNotFound) {
		t.Error(err)
	}
	if err := s.DeleteSubscription(ctx, Who{}, x.ID); !errors.Is(err, ErrNotFound) {
		t.Error(err)
	}
	if _, err := s.AddSubscription(ctx, Who{}, "x", "http://x", filter.Filter{}, t0); !errors.Is(err, ErrRemoved) {
		t.Error("nobody added a receiver:", err)
	}
	if err := s.RemoveOwner(ctx, "", t0); err == nil || rows(t, s, `SELECT count(*) FROM subscriptions`) != 1 {
		t.Error("removing nobody removed the operator's receivers")
	}
}

func TestFiveReceivers(t *testing.T) {
	s := open(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	full := 0
	for range 2 * MaxReceivers {
		wg.Go(func() {
			_, err := s.AddSubscription(ctx, ann, "a", "http://a", filter.Filter{}, t0)
			if errors.Is(err, ErrTooMany) {
				mu.Lock()
				full++
				mu.Unlock()
			} else if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := rows(t, s, `SELECT count(*) FROM subscriptions WHERE owner = 'ann'`); n != MaxReceivers || full != MaxReceivers {
		t.Errorf("%d receivers and %d refusals, want %d of each", n, full, MaxReceivers)
	}
	for range MaxReceivers + 1 {
		must[Subscription](t)(s.AddSubscription(ctx, op, "o", "http://o", filter.Filter{}, t0))
	}
	must[Subscription](t)(s.AddSubscription(ctx, ben, "b", "http://b", filter.Filter{}, t0))
}

func TestRemovedOwnerStaysRemoved(t *testing.T) {
	s := open(t)
	must[Subscription](t)(s.AddSubscription(ctx, ann, "a", "http://a", filter.Filter{}, t0))
	b := must[Subscription](t)(s.AddSubscription(ctx, ben, "b", "http://b", filter.Filter{}, t0))
	if _, err := s.pool.Exec(ctx, `UPDATE subscriptions SET active = true`); err != nil {
		t.Fatal(err)
	}
	must[int](t)(s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0))
	for range 2 { // the second time there is nothing left, which is fine
		if err := s.RemoveOwner(ctx, ann.Owner, t0); err != nil {
			t.Fatal(err)
		}
	}
	if l := ids(must[[]Subscription](t)(s.Subscriptions(ctx, op))); len(l) != 1 || l[0] != b.ID {
		t.Errorf("left are %v", l)
	}
	if n := rows(t, s, `SELECT count(*) FROM deliveries`); n != 1 {
		t.Errorf("%d deliveries left, want ben's one", n)
	}
	if n := rows(t, s, `SELECT count(*) FROM notices`); n != 1 {
		t.Error("the alert went too")
	}
	if _, err := s.AddSubscription(ctx, ann, "a", "http://a", filter.Filter{}, t0); !errors.Is(err, ErrRemoved) {
		t.Error("a removed account added a receiver:", err)
	}
}

// The version before this one knows nothing of owners, and must go on working
// with these tables if a release is undone.
func TestVersionBeforeStillWorks(t *testing.T) {
	s := open(t)
	if _, err := s.pool.Exec(ctx, `INSERT INTO subscriptions (id, name, url, secret, filter, created_at) VALUES ('sub_old','o','http://o','s','{}',$1)`, t0); err != nil {
		t.Fatal(err)
	}
	x := must[Subscription](t)(s.Subscription(ctx, op, "sub_old"))
	if !x.Active || rows(t, s, `SELECT count(*) FROM subscriptions WHERE owner = '' AND confirmed_at IS NOT NULL`) != 1 {
		t.Errorf("%+v", x)
	}
	if _, err := s.Subscription(ctx, ann, "sub_old"); !errors.Is(err, ErrNotFound) {
		t.Error(err)
	}
}

func TestNewReceiversWaitForTheCheck(t *testing.T) {
	s := open(t)
	if x := must[Subscription](t)(s.AddSubscription(ctx, op, "o", "http://o", filter.Filter{}, t0)); !x.Active || x.ConfirmedAt == nil {
		t.Errorf("the operator's: %+v", x)
	}
	a := must[Subscription](t)(s.AddSubscription(ctx, ann, "a", "http://a", filter.Filter{}, t0))
	waits := func(when string) {
		t.Helper()
		x := must[Subscription](t)(s.Subscription(ctx, ann, a.ID))
		if x.Active || x.ConfirmedAt != nil || x.PausedReason != Unchecked {
			t.Errorf("%s: %+v", when, x)
		}
	}
	if a.Active || a.ConfirmedAt != nil || a.PausedReason != Unchecked {
		t.Errorf("as it was added: %+v", a)
	}
	waits("new")
	yes, no, name, other, same := true, false, "dome", "http://b", "http://a"
	if err := s.ChangeSubscription(ctx, ann, a.ID, Change{Active: &yes}); !errors.Is(err, ErrUnconfirmed) {
		t.Error("the check was skipped:", err)
	}
	if err := s.ChangeSubscription(ctx, ann, a.ID, Change{Active: &no}); err != nil {
		t.Error(err)
	}
	waits("paused by hand while waiting")
	if err := s.Confirm(ctx, ben, a.ID, a.URL, t0); !errors.Is(err, ErrNotFound) {
		t.Error("ben confirmed what is ann's:", err)
	}
	if err := s.Confirm(ctx, ann, a.ID, other, t0); !errors.Is(err, ErrChanged) {
		t.Error("the answer came from another address:", err)
	}
	waits("answered from another address")
	if err := s.Confirm(ctx, ann, a.ID, a.URL, t0); err != nil {
		t.Fatal(err)
	}
	if x := must[Subscription](t)(s.Subscription(ctx, ann, a.ID)); !x.Active || x.ConfirmedAt == nil || x.PausedReason != "" {
		t.Errorf("after the check: %+v", x)
	}
	// Nothing but a new address asks for a new check.
	if err := s.ChangeSubscription(ctx, ann, a.ID, Change{Name: &name, URL: &same, Filter: &filter.Filter{IncludeTests: true}}); err != nil {
		t.Fatal(err)
	}
	if x := must[Subscription](t)(s.Subscription(ctx, ann, a.ID)); !x.Active || x.Name != name || !x.Filter.IncludeTests {
		t.Errorf("after a new name: %+v", x)
	}
	// Checking one again that was paused by hand does not start it.
	if err := errors.Join(s.ChangeSubscription(ctx, ann, a.ID, Change{Active: &no}), s.Confirm(ctx, ann, a.ID, a.URL, t0)); err != nil {
		t.Fatal(err)
	}
	if x := must[Subscription](t)(s.Subscription(ctx, ann, a.ID)); x.Active || x.PausedReason != "paused by hand" {
		t.Errorf("paused by hand, then checked: %+v", x)
	}
	if err := s.ChangeSubscription(ctx, ann, a.ID, Change{URL: &other, Active: &yes}); !errors.Is(err, ErrUnconfirmed) {
		t.Error("a new address was started without a check:", err)
	}
	if err := s.ChangeSubscription(ctx, ann, a.ID, Change{URL: &other}); err != nil {
		t.Fatal(err)
	}
	waits("new address")
	if x := must[Subscription](t)(s.Subscription(ctx, ann, a.ID)); x.URL != other {
		t.Error(x.URL)
	}
}
