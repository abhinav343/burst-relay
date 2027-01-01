package deliver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/notice"
)

var op = store.Who{Operator: true}

var (
	bg    = context.Background()
	quiet = slog.New(slog.NewTextHandler(io.Discard, nil))
	fast  = []time.Duration{20 * time.Millisecond}
)

type rig struct {
	*testing.T
	db   *store.Store
	d    *Deliverer
	wake chan struct{}
	next int64
}

func newRig(t *testing.T, change func(*Deliverer)) *rig {
	t.Helper()
	t.Parallel()
	db, err := store.Open(bg, pgtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	r := &rig{t, db, &Deliverer{Store: db, Log: quiet, AllowPrivate: true, Timeout: time.Second, Waits: fast}, make(chan struct{}, 1), 0}
	if change != nil {
		change(r.d)
	}
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { r.d.Run(ctx, r.wake); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return r
}

func (r *rig) sub(url string) store.Subscription {
	r.Helper()
	s, err := r.db.AddSubscription(bg, op, "x", url, filter.Filter{}, time.Now().UTC())
	if err != nil {
		r.Fatal(err)
	}
	return s
}

func (r *rig) alert(event, typ string) {
	r.Helper()
	r.next++
	_, err := r.db.Save(bg, []store.Incoming{{Source: "t", Topic: "t", Offset: r.next, Raw: strconv.AppendInt(nil, r.next, 10),
		Notice: notice.Notice{Mission: "Fermi", Kind: "burst", EventKey: event, AlertType: typ, Title: event}}}, time.Now().UTC())
	if err != nil {
		r.Fatal(err)
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *rig) until(what string, f func() bool) {
	r.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if f() {
			return
		}
	}
	r.Fatalf("waited 15 s: %s", what)
}

func (r *rig) states(id string) (l []string) {
	d, err := r.db.Deliveries(bg, op, id, "", 0)
	if err != nil {
		r.Fatal(err)
	}
	for _, x := range d {
		l = append(l, x.State)
	}
	return l
}

// receiver writes down what it gets and answers as told.
type receiver struct {
	*httptest.Server
	mu     sync.Mutex
	got    []string // "event type"
	ids    []string
	answer func(n int, p Payload, w http.ResponseWriter)
}

func newReceiver(t *testing.T, answer func(n int, p Payload, w http.ResponseWriter)) *receiver {
	v := &receiver{answer: answer}
	v.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p Payload
		json.NewDecoder(r.Body).Decode(&p)
		v.mu.Lock()
		v.got = append(v.got, p.Notice.EventKey+" "+p.Notice.AlertType)
		v.ids = append(v.ids, r.Header.Get("webhook-id"))
		n := len(v.got)
		v.mu.Unlock()
		if v.answer != nil {
			v.answer(n, p, w)
		}
	}))
	t.Cleanup(v.Close)
	return v
}

func (v *receiver) list() []string { v.mu.Lock(); defer v.mu.Unlock(); return slices.Clone(v.got) }

func TestRetriesUntilItWorks(t *testing.T) {
	r := newRig(t, nil)
	v := newReceiver(t, func(n int, _ Payload, w http.ResponseWriter) {
		if n < 4 {
			w.WriteHeader(500)
		}
	})
	s := r.sub(v.URL)
	r.alert("fermi:1", "initial")
	r.until("delivered", func() bool { return slices.Equal(r.states(s.ID), []string{"done"}) })
	if len(v.list()) != 4 {
		t.Fatalf("%d calls", len(v.list()))
	}
	if len(slices.Compact(slices.Clone(v.ids))) != 1 {
		t.Fatalf("every try must carry the same id: %v", v.ids)
	}
}

func TestUpdateNeverOvertakesTheFirstAlert(t *testing.T) {
	r := newRig(t, nil)
	v := newReceiver(t, func(n int, p Payload, w http.ResponseWriter) {
		if p.Notice.EventKey == "fermi:1" && n < 6 {
			w.WriteHeader(503)
		}
	})
	s := r.sub(v.URL)
	r.alert("fermi:1", "initial")
	r.alert("fermi:1", "retraction")
	r.alert("fermi:2", "initial")
	r.until("all three", func() bool { return slices.Equal(r.states(s.ID), []string{"done", "done", "done"}) })
	l := v.list()
	first, last := slices.Index(l, "fermi:1 retraction"), len(l)-1
	if first != last {
		t.Fatalf("the retraction should come last, after the first alert got through: %v", l)
	}
}

func TestOneBadAlertDoesNotHoldBackTheRetraction(t *testing.T) {
	r := newRig(t, nil)
	v := newReceiver(t, func(_ int, p Payload, w http.ResponseWriter) {
		if p.Notice.AlertType == "initial" {
			w.WriteHeader(422)
			io.WriteString(w, "cannot\nread this")
		}
	})
	s := r.sub(v.URL)
	r.alert("fermi:1", "initial")
	r.alert("fermi:1", "retraction")
	r.until("the retraction got through", func() bool { return slices.Equal(r.states(s.ID), []string{"done", "dead"}) })
	d, _ := r.db.Deliveries(bg, op, s.ID, "dead", 0)
	if d[0].Attempts != refusals || d[0].LastError != "the receiver answered 422 cannot read this" {
		t.Fatalf("%+v", d[0])
	}
}

func TestSlowReceiverDoesNotHoldUpTheOthers(t *testing.T) {
	r := newRig(t, nil)
	block := make(chan struct{})
	slow := newReceiver(t, func(int, Payload, http.ResponseWriter) { <-block })
	defer close(block)
	quick := newReceiver(t, nil)
	r.sub(slow.URL)
	s := r.sub(quick.URL)
	start := time.Now()
	for i := range 30 {
		r.alert(fmt.Sprintf("fermi:%d", i), "initial")
	}
	r.until("thirty at the quick one", func() bool { return len(quick.list()) == 30 })
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("took %v", took)
	}
	r.until("all written down", func() bool { x, _ := r.db.Subscription(bg, op, s.ID); return x.Sent == 30 })
}

func TestGonePauses(t *testing.T) {
	r := newRig(t, nil)
	v := newReceiver(t, func(_ int, _ Payload, w http.ResponseWriter) { w.WriteHeader(410) })
	s := r.sub(v.URL)
	r.alert("fermi:1", "initial")
	r.until("paused", func() bool { x, _ := r.db.Subscription(bg, op, s.ID); return !x.Active })
	time.Sleep(200 * time.Millisecond)
	if n := len(v.list()); n != 1 {
		t.Fatalf("called %d times", n)
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	r := newRig(t, nil)
	other := newReceiver(t, nil)
	v := newReceiver(t, func(_ int, _ Payload, w http.ResponseWriter) {
		w.Header().Set("Location", other.URL)
		w.WriteHeader(307)
	})
	r.sub(v.URL)
	r.alert("fermi:1", "initial")
	r.until("tried twice", func() bool { return len(v.list()) >= 2 })
	if len(other.list()) != 0 {
		t.Fatal("followed a redirect")
	}
}

func TestDecide(t *testing.T) {
	d := &Deliverer{}
	d.init()
	now := time.Now()
	job := func(n int) store.Job { return store.Job{Attempt: n, GiveUpAt: now.Add(store.GiveUpAfter)} }
	fail := func(status int) reply { return reply{status: status, err: io.EOF} }
	for i, want := range Waits {
		got := d.decide(job(i+1), fail(500), now).NextAt.Sub(now)
		if got < want*8/10 || got > want*12/10 {
			t.Errorf("try %d: wait %v, want about %v", i+1, got, want)
		}
	}
	if r := d.decide(job(50), fail(500), now); r.State != "pending" {
		t.Error("a receiver that is down gets the full day")
	}
	if r := d.decide(store.Job{Attempt: 9, GiveUpAt: now.Add(time.Minute)}, fail(500), now); r.State != "dead" {
		t.Error("should give up when the next try would be too late")
	}
	if r := d.decide(job(1), reply{status: 429, err: io.EOF, retryAfter: 10 * time.Minute}, now); r.NextAt.Sub(now) < 10*time.Minute {
		t.Error("Retry-After ignored")
	}
	if r := d.decide(job(20), fail(429), now); r.State != "pending" {
		t.Error("429 is about speed, not about the alert")
	}
}

func TestSignatureMatchesTheStandard(t *testing.T) {
	// The worked example from the Standard Webhooks specification.
	got := Sign("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek", time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`))
	if got != "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=" {
		t.Error(got)
	}
}

func TestPrivateAddressesAreRefused(t *testing.T) {
	for _, u := range []string{"https://127.0.0.1/x", "https://10.0.0.1", "https://192.168.1.1", "https://169.254.169.254/latest", "https://[::1]/",
		"https://[fd00::1]/", "https://[::ffff:127.0.0.1]/", "https://0.0.0.0", "https://100.64.0.1", "http://example.com", "ftp://example.com",
		"https://a:b@example.com", "nonsense", "", "https://"} {
		if CheckURL(u, false) == nil {
			t.Errorf("%q accepted", u)
		}
	}
	for _, u := range []string{"https://example.com/hook?x=1", "https://93.184.216.34:8443/"} {
		if err := CheckURL(u, false); err != nil {
			t.Errorf("%q: %v", u, err)
		}
	}
}

// A name that looks harmless but leads to this computer.
func TestPrivateAddressBehindAName(t *testing.T) {
	v := newReceiver(t, nil)
	port := v.URL[strings.LastIndex(v.URL, ":"):]
	d := &Deliverer{Log: quiet, Timeout: 2 * time.Second}
	_, _, err := d.Test(bg, store.Subscription{ID: "s", URL: "http://localhost" + port})
	if !ErrPrivate(err) || len(v.list()) != 0 {
		t.Fatalf("got %v, %d calls", err, len(v.list()))
	}
	d = &Deliverer{Log: quiet, AllowPrivate: true}
	if status, _, err := d.Test(bg, store.Subscription{ID: "s", URL: "http://localhost" + port}); err != nil || status != 200 {
		t.Fatalf("%d %v", status, err)
	}
}

func TestFirstSendIsMeasuredOnce(t *testing.T) {
	x := newReceiver(t, func(n int, _ Payload, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(500)
		}
	})
	r := newRig(t, nil)
	r.sub(x.URL)
	r.alert("e:1", "initial")
	r.until("the second try", func() bool { return r.d.Sent.Load() == 1 })
	var m dto.Metric
	if err := r.d.FirstSend().Write(&m); err != nil {
		t.Fatal(err)
	}
	if h := m.GetHistogram(); h.GetSampleCount() != 1 || h.GetSampleSum() < 0 || h.GetSampleSum() > 10 {
		t.Errorf("two tries of one alert: %v", h)
	}
}
