// Package api serves the HTTP side: alerts and status for everyone, and
// receivers for the operator and for people with an account.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/abhinav343/burst-relay/internal/account"
	"github.com/abhinav343/burst-relay/internal/deliver"
	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/ingest"
	"github.com/abhinav343/burst-relay/internal/limit"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/watch"
)

// Server answers HTTP requests.
type Server struct {
	Store        *store.Store
	Hub          *watch.Hub
	Deliver      *deliver.Deliverer
	Line         func() ingest.Status
	Log          *slog.Logger
	Token        string        // the operator's; empty means there is none
	Accounts     *account.Keys // nil means nobody else can manage receivers
	AllowPrivate bool
	Proxy        bool // everybody comes through a proxy, which says who they are
	Version      string
	Source       string // where alerts come from: a GCN domain, "sim", or empty
	Pages        fs.FS
	Idle         time.Duration // for the live stream; default 15 s

	start   time.Time
	slots   *limit.Slots
	asks    *limit.Limiter // for each address
	manages *limit.Limiter // for each account
	sends   *limit.Limiter // what makes the relay call somebody at once, for each account
	targets *limit.Limiter // the same, for each server that is called
}

// wrongToken is the answer to everybody who may not come in, whatever the reason.
const wrongToken = "wrong or missing token"

type handler func(w http.ResponseWriter, r *http.Request) error

// problem is an error the caller should see.
type problem struct {
	status int
	msg    string
}

func (p *problem) Error() string { return p.msg }

func bad(status int, format string, a ...any) error {
	return &problem{status, fmt.Sprintf(format, a...)}
}

// Handler builds the routes.
func (s *Server) Handler() http.Handler {
	if s.Idle == 0 {
		s.Idle = 15 * time.Second
	}
	s.start, s.slots = time.Now(), limit.NewSlots(200, 30)
	s.asks, s.manages = limit.New(300, 100), limit.New(60, 20)
	s.sends, s.targets = limit.New(1, 5), limit.New(5, 10)
	mux := http.NewServeMux()
	free := func(pattern string, h handler) { mux.Handle(pattern, s.wrap(h)) }
	open := func(pattern string, h handler) { free(pattern, s.paced(h)) }
	locked := func(pattern string, h ownHandler) { open(pattern, s.forOwner(h)) }

	free("GET /healthz", func(w http.ResponseWriter, _ *http.Request) error {
		return reply(w, 200, map[string]string{"status": "ok"})
	})
	free("GET /readyz", s.ready)
	open("GET /metrics", s.metrics)
	open("GET /v1/status", s.status)
	open("GET /v1/notices", s.notices)
	open("GET /v1/notices/{seq}", s.notice)
	open("GET /v1/notices/{seq}/raw", s.raw)
	open("GET /v1/live", s.live)
	open("POST /v1/filters/check", s.checkFilter)

	locked("GET /v1/subscriptions", s.listSubs)
	locked("POST /v1/subscriptions", s.addSub)
	locked("GET /v1/subscriptions/{id}", s.getSub)
	locked("PATCH /v1/subscriptions/{id}", s.changeSub)
	locked("DELETE /v1/subscriptions/{id}", s.deleteSub)
	locked("POST /v1/subscriptions/{id}/secret", s.newSecret)
	locked("POST /v1/subscriptions/{id}/confirm", s.confirmSub)
	locked("POST /v1/subscriptions/{id}/test", s.testSub)
	locked("GET /v1/subscriptions/{id}/deliveries", s.deliveries)
	locked("GET /v1/deliveries/{id}/tries", s.tries)
	locked("POST /v1/deliveries/{id}/again", s.again)

	open("DELETE /v1/owner", s.removeOwner)

	open("/v1/", func(http.ResponseWriter, *http.Request) error { return bad(404, "no such address") })
	if s.Pages != nil {
		mux.Handle("/", http.FileServerFS(s.Pages))
	}
	return secure(mux)
}

func secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) wrap(h handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := h(w, r)
		var p *problem
		switch {
		case err == nil:
		case errors.As(err, &p):
			reply(w, p.status, map[string]string{"error": p.msg})
		case errors.Is(err, store.ErrNotFound):
			reply(w, 404, map[string]string{"error": "not found"})
		case errors.Is(err, store.ErrNotKept):
			reply(w, 410, map[string]string{"error": err.Error()})
		case errors.Is(err, store.ErrTooMany):
			reply(w, 409, map[string]string{"error": fmt.Sprintf("you already have %d receivers", store.MaxReceivers)})
		case errors.Is(err, store.ErrUnconfirmed):
			reply(w, 409, map[string]string{"error": "the receiver has to answer the check first"})
		case errors.Is(err, store.ErrChanged):
			reply(w, 409, map[string]string{"error": "the address was changed during the check; check it again"})
		case errors.Is(err, store.ErrRemoved):
			reply(w, 401, map[string]string{"error": wrongToken})
		case store.IsBadValue(err):
			reply(w, 400, map[string]string{"error": "the request has a character that cannot be used"})
		case r.Context().Err() != nil: // they hung up
		default:
			s.Log.Error("HTTP", "path", r.URL.Path, "error", err)
			reply(w, 503, map[string]string{"error": "the relay cannot reach its database right now"})
		}
	})
}

// ownHandler serves a request about receivers. It is told who is asking, and
// must hand that on to the store.
type ownHandler func(w http.ResponseWriter, r *http.Request, who store.Who) error

// operator says whether the request has the token of whoever runs the relay.
func (s *Server) operator(r *http.Request) bool {
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	have, want := sha256.Sum256([]byte(got)), sha256.Sum256([]byte(s.Token))
	return ok && s.Token != "" && subtle.ConstantTimeCompare(have[:], want[:]) == 1
}

func (s *Server) address(r *http.Request) string {
	return limit.Address(r.RemoteAddr, strings.Join(r.Header.Values("X-Forwarded-For"), ","), s.Proxy)
}

// slow refuses a request if there were too many under this name.
func slow(w http.ResponseWriter, l *limit.Limiter, name string) error {
	ok, wait := l.Allow(name, time.Now())
	if ok {
		return nil
	}
	sec := int(math.Ceil(wait.Seconds()))
	w.Header().Set("Retry-After", strconv.Itoa(sec))
	return bad(429, "too many requests; try again in %d s", sec)
}

// paced limits what one address can ask. The operator is not limited.
func (s *Server) paced(h handler) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		if !s.operator(r) {
			if err := slow(w, s.asks, s.address(r)); err != nil {
				return err
			}
		}
		return h(w, r)
	}
}

// caller finds out who is asking, and what their pass is good for.
func (s *Server) caller(w http.ResponseWriter, r *http.Request) (who store.Who, scope string, err error) {
	if s.Token == "" && s.Accounts == nil {
		return who, "", bad(403, "managing subscriptions is switched off: BURST_TOKEN is not set")
	}
	if s.operator(r) {
		return store.Who{Operator: true}, account.Receivers, nil
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if p, err := s.Accounts.Check(got, time.Now()); ok && err == nil {
		return store.Who{Owner: p.Owner}, p.Scope, nil
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	return who, "", bad(401, wrongToken)
}

func (s *Server) forOwner(h ownHandler) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		who, scope, err := s.caller(w, r)
		if err != nil {
			return err
		}
		if scope != account.Receivers {
			return bad(403, "this token is for something else")
		}
		if err := slow(w, s.manages, who.Owner); err != nil {
			return err
		}
		return h(w, r, who)
	}
}

// removeOwner is called by the accounts service when somebody deletes their
// account. It needs a pass made for this, so that the ordinary one of a script
// cannot do it by mistake.
func (s *Server) removeOwner(w http.ResponseWriter, r *http.Request) error {
	who, scope, err := s.caller(w, r)
	if err != nil {
		return err
	}
	if who.Operator || scope != account.Remove {
		return bad(403, "this token is for something else")
	}
	if err := s.Store.RemoveOwner(r.Context(), who.Owner, time.Now().UTC()); err != nil {
		return err
	}
	s.Hub.Tell()
	w.WriteHeader(204)
	return nil
}

func reply(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // an error here means they hung up
	return nil
}

func read(w http.ResponseWriter, r *http.Request, v any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	d.DisallowUnknownFields() // a misspelled filter must not quietly match everything
	if err := d.Decode(v); err != nil {
		var big *http.MaxBytesError
		if errors.As(err, &big) {
			return bad(413, "the request is too long")
		}
		return bad(400, "the request is not understood: %s", strings.TrimPrefix(err.Error(), "json: "))
	}
	if _, err := d.Token(); err != io.EOF {
		return bad(400, "the request has something after its end")
	}
	return nil
}

func number(s, name string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, bad(400, "%s must be a whole number", name)
	}
	return n, nil
}

func pathID(r *http.Request, name string) (int64, error) {
	n, err := number(r.PathValue(name), name)
	if err == nil && n == 0 {
		err = bad(400, "%s must be above zero", name)
	}
	return n, err
}

// StatusReply is what /v1/status says.
type StatusReply struct {
	Version string        `json:"version"`
	Source  string        `json:"source"`
	Signup  bool          `json:"accounts"` // whether people can have an account
	Up      int64         `json:"up_seconds"`
	Now     time.Time     `json:"now"`
	Line    ingest.Status `json:"gcn"`
	store.Counts
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) error {
	now := time.Now().UTC()
	c, err := s.Store.Count(r.Context(), now)
	if err != nil {
		return err
	}
	return reply(w, 200, StatusReply{s.Version, s.Source, s.Accounts != nil, int64(time.Since(s.start).Seconds()), now, s.Line(), c})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.Store.Ping(ctx); err != nil {
		return bad(503, "no database")
	}
	if l := s.Line().Line; l != ingest.Live {
		return bad(503, "the line to GCN is %s", l)
	}
	return reply(w, 200, map[string]string{"status": "ready"})
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) error {
	now := time.Now().UTC()
	c, err := s.Store.Count(r.Context(), now)
	if err != nil {
		return err
	}
	l := s.Line()
	live, beat := 0.0, -1.0
	if l.Line == ingest.Live {
		live = 1
	}
	if l.LastHeartbeat != nil {
		beat = now.Sub(*l.LastHeartbeat).Seconds()
	}
	behind := 0.0
	if l.BehindSince != nil {
		behind = now.Sub(*l.BehindSince).Seconds()
	}
	const gauge, counter = prometheus.GaugeValue, prometheus.CounterValue
	reg := prometheus.NewRegistry()
	reg.MustRegister(s.Store.Delay(), s.Deliver.FirstSend())
	for _, m := range []struct {
		name string
		kind prometheus.ValueType
		help string
		v    float64
	}{
		{"burst_relay_line_live", gauge, "1 while the heartbeat from GCN is arriving.", live},
		{"burst_relay_heartbeat_age_seconds", gauge, "Time since the last heartbeat, -1 before the first.", beat},
		{"burst_relay_reconnects_total", counter, "Connections given up because the heartbeat stopped, or because alerts were waiting and none came.", float64(l.Restarts)},
		{"burst_relay_behind", gauge, "Alerts GCN holds that no relay of the group has stored yet.", float64(l.Behind)},
		{"burst_relay_behind_seconds", gauge, "Time since that was last 0.", behind},
		{"burst_relay_repeats_skipped_total", counter, "Alerts Kafka sent again that were already stored.", float64(l.Repeats)},
		{"burst_relay_notices", gauge, "Alerts stored.", float64(c.Notices)},
		{"burst_relay_notices_unreadable", gauge, "Alerts stored with a parse error.", float64(c.Unreadable)},
		{"burst_relay_deliveries_waiting", gauge, "Webhook deliveries still to do.", float64(c.Waiting)},
		{"burst_relay_deliveries_oldest_waiting_seconds", gauge, "Age of the oldest delivery still to do.", float64(c.OldestWaitS)},
		{"burst_relay_deliveries_done", gauge, "Webhook deliveries that worked.", float64(c.Done)},
		{"burst_relay_deliveries_dead", gauge, "Webhook deliveries given up.", float64(c.Dead)},
		{"burst_relay_webhook_failures_total", counter, "Webhook calls that failed since the start.", float64(s.Deliver.Failed.Load())},
	} {
		reg.MustRegister(value{prometheus.MustNewConstMetric(prometheus.NewDesc(m.name, m.help, nil, nil), m.kind, m.v)})
	}
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(w, r)
	return nil
}

// value is a metric that somebody else counts.
type value struct{ prometheus.Metric }

func (v value) Describe(c chan<- *prometheus.Desc) { c <- v.Desc() }
func (v value) Collect(c chan<- prometheus.Metric) { c <- v.Metric }

func (s *Server) notices(w http.ResponseWriter, r *http.Request) error {
	v := r.URL.Query()
	q := store.Query{EventKey: v.Get("event"), Mission: v.Get("mission"), Kind: v.Get("kind"), Text: v.Get("q"), HideTests: v.Get("tests") == "no"}
	var err error
	if q.Before, err = number(v.Get("before"), "before"); err != nil {
		return err
	}
	if v.Has("after") {
		if q.After, err = number(v.Get("after"), "after"); err != nil {
			return err
		}
		q.OldestFirst = true
	}
	limit, err := number(v.Get("limit"), "limit")
	if err != nil {
		return err
	}
	if limit > 500 {
		return bad(400, "limit must be at most 500")
	}
	if strings.ContainsRune(q.EventKey+q.Mission+q.Kind+q.Text, 0) {
		return bad(400, "the search has a zero byte in it")
	}
	q.Limit = int(limit)
	l, err := s.Store.Notices(r.Context(), q)
	if err != nil {
		return err
	}
	if l == nil {
		l = []store.Stored{}
	}
	return reply(w, 200, map[string]any{"notices": l})
}

func (s *Server) notice(w http.ResponseWriter, r *http.Request) error {
	seq, err := pathID(r, "seq")
	if err != nil {
		return err
	}
	n, err := s.Store.Notice(r.Context(), seq)
	if err != nil {
		return err
	}
	return reply(w, 200, n)
}

func (s *Server) raw(w http.ResponseWriter, r *http.Request) error {
	seq, err := pathID(r, "seq")
	if err != nil {
		return err
	}
	b, _, err := s.Store.Raw(r.Context(), seq)
	if err != nil {
		return err
	}
	// Always as plain text: XML from elsewhere must not run as a page of ours.
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.Write(b)
	return nil
}

// live is a Server-Sent Events stream. A browser that reconnects sends the
// last id it saw, so it does not miss anything either.
func (s *Server) live(w http.ResponseWriter, r *http.Request) error {
	back, ok := s.slots.Take(s.address(r))
	if !ok {
		return bad(503, "too many open streams")
	}
	defer back()
	from := r.Header.Get("Last-Event-ID")
	if from == "" {
		from = r.URL.Query().Get("after")
	}
	after, err := number(from, "after")
	if err != nil {
		return err
	}
	if from == "" {
		if after, err = s.Store.LastSeq(r.Context()); err != nil {
			return err
		}
	}
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(200)
	watch.Follow(r.Context(), s.Store, s.Hub, after, filter.Filter{IncludeTests: true}, s.Idle, func(i watch.Item) error {
		event, v := "alive", any(s.Line())
		if i.Notice != nil {
			event, v = "notice", i.Notice
		}
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		rc.SetWriteDeadline(time.Now().Add(20 * time.Second))
		if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", i.Seq, event, b); err != nil {
			return err
		}
		return rc.Flush()
	})
	return nil
}

// checkFilter tries a filter on the latest alerts, so people can see what they
// would have been sent before they rely on it.
func (s *Server) checkFilter(w http.ResponseWriter, r *http.Request) error {
	var f filter.Filter
	if err := read(w, r, &f); err != nil {
		return err
	}
	if err := f.Validate(); err != nil {
		return bad(400, "%s", err)
	}
	l, err := s.Store.Notices(r.Context(), store.Query{Limit: 200})
	if err != nil {
		return err
	}
	type row struct {
		Seq      int64  `json:"seq"`
		Title    string `json:"title"`
		Wanted   bool   `json:"wanted"`
		Followed bool   `json:"followed,omitempty"`
		Why      string `json:"why,omitempty"`
	}
	rows, wanted := make([]row, 0, len(l)), 0
	for i := range l {
		ok, followed, err := watch.Wants(r.Context(), s.Store, f, &l[i])
		if err != nil {
			return err
		}
		x := row{Seq: l[i].Seq, Title: l[i].Title, Wanted: ok, Followed: followed}
		if ok {
			wanted++
		} else {
			_, x.Why = f.Match(&l[i].Notice, l[i].ReceivedAt)
		}
		rows = append(rows, x)
	}
	return reply(w, 200, map[string]any{"looked_at": len(rows), "wanted": wanted, "notices": rows})
}

type subRequest struct {
	Name   *string        `json:"name"`
	URL    *string        `json:"url"`
	Filter *filter.Filter `json:"filter"`
	Active *bool          `json:"active"`
}

func (s *Server) checkSub(q *subRequest) error {
	if q.Name != nil {
		*q.Name = strings.TrimSpace(*q.Name)
		if *q.Name == "" || len(*q.Name) > 100 || strings.ContainsRune(*q.Name, 0) {
			return bad(400, "name must be 1 to 100 bytes long")
		}
	}
	if q.URL != nil {
		if len(*q.URL) > 2000 {
			return bad(400, "url is too long")
		}
		if err := deliver.CheckURL(*q.URL, s.AllowPrivate); err != nil {
			return bad(400, "url: %s", err)
		}
	}
	if q.Filter != nil {
		if err := q.Filter.Validate(); err != nil {
			return bad(400, "%s", err)
		}
	}
	return nil
}

func (s *Server) listSubs(w http.ResponseWriter, r *http.Request, who store.Who) error {
	l, err := s.Store.Subscriptions(r.Context(), who)
	if err != nil {
		return err
	}
	if l == nil {
		l = []store.Subscription{}
	}
	return reply(w, 200, map[string]any{"subscriptions": l})
}

type withSecret struct {
	store.Subscription
	Secret string `json:"secret"`
}

func (s *Server) addSub(w http.ResponseWriter, r *http.Request, who store.Who) error {
	var q subRequest
	if err := read(w, r, &q); err != nil {
		return err
	}
	if q.Name == nil || q.URL == nil {
		return bad(400, "name and url are needed")
	}
	if q.Active != nil {
		return bad(400, "a new subscription is always active")
	}
	if err := s.checkSub(&q); err != nil {
		return err
	}
	var f filter.Filter
	if q.Filter != nil {
		f = *q.Filter
	}
	x, err := s.Store.AddSubscription(r.Context(), who, *q.Name, *q.URL, f, time.Now().UTC())
	if err != nil {
		return err
	}
	s.Hub.Tell()
	w.Header().Set("Location", "/v1/subscriptions/"+x.ID)
	return reply(w, 201, withSecret{x, x.Secret}) // the only time it is shown
}

func (s *Server) getSub(w http.ResponseWriter, r *http.Request, who store.Who) error {
	x, err := s.Store.Subscription(r.Context(), who, r.PathValue("id"))
	if err != nil {
		return err
	}
	return reply(w, 200, x)
}

func (s *Server) changeSub(w http.ResponseWriter, r *http.Request, who store.Who) error {
	var q subRequest
	if err := read(w, r, &q); err != nil {
		return err
	}
	if q == (subRequest{}) {
		return bad(400, "nothing to change")
	}
	if err := s.checkSub(&q); err != nil {
		return err
	}
	err := s.Store.ChangeSubscription(r.Context(), who, r.PathValue("id"), store.Change{Name: q.Name, URL: q.URL, Filter: q.Filter, Active: q.Active})
	if err != nil {
		return err
	}
	s.Hub.Tell()
	return s.getSub(w, r, who)
}

func (s *Server) deleteSub(w http.ResponseWriter, r *http.Request, who store.Who) error {
	if err := s.Store.DeleteSubscription(r.Context(), who, r.PathValue("id")); err != nil {
		return err
	}
	s.Hub.Tell()
	w.WriteHeader(204)
	return nil
}

func (s *Server) newSecret(w http.ResponseWriter, r *http.Request, who store.Who) error {
	secret, err := s.Store.NewSecret(r.Context(), who, r.PathValue("id"))
	if err != nil {
		return err
	}
	s.Hub.Tell()
	return reply(w, 200, map[string]string{"secret": secret})
}

// mayCall limits what makes the relay call a server at once. The server counts
// too, and not only the account: a deleted account can be made again.
func (s *Server) mayCall(w http.ResponseWriter, who store.Who, to string) error {
	if who.Operator {
		return nil
	}
	if err := slow(w, s.sends, who.Owner); err != nil {
		return err
	}
	u, err := url.Parse(to)
	if err != nil {
		return err
	}
	return slow(w, s.targets, strings.ToLower(u.Hostname()))
}

// confirmSub sends a new receiver the check, and lets it in if it answers.
func (s *Server) confirmSub(w http.ResponseWriter, r *http.Request, who store.Who) error {
	x, err := s.Store.Subscription(r.Context(), who, r.PathValue("id"))
	if err != nil {
		return err
	}
	if err := s.mayCall(w, who, x.URL); err != nil {
		return err
	}
	if err := s.Deliver.Challenge(r.Context(), x); err != nil {
		return reply(w, 200, map[string]any{"ok": false, "error": err.Error()})
	}
	if err := s.Store.Confirm(r.Context(), who, x.ID, x.URL, time.Now().UTC()); err != nil {
		return err
	}
	s.Hub.Tell()
	return reply(w, 200, map[string]any{"ok": true})
}

func (s *Server) testSub(w http.ResponseWriter, r *http.Request, who store.Who) error {
	x, err := s.Store.Subscription(r.Context(), who, r.PathValue("id"))
	if err != nil {
		return err
	}
	if x.ConfirmedAt == nil {
		return store.ErrUnconfirmed
	}
	if err := s.mayCall(w, who, x.URL); err != nil {
		return err
	}
	status, took, err := s.Deliver.Test(r.Context(), x)
	out := map[string]any{"ok": err == nil, "status": status, "took_ms": took.Milliseconds()}
	if err != nil {
		out["error"] = err.Error()
	}
	return reply(w, 200, out)
}

func (s *Server) deliveries(w http.ResponseWriter, r *http.Request, who store.Who) error {
	state := r.URL.Query().Get("state")
	switch state {
	case "", "pending", "done", "dead":
	default:
		return bad(400, "state must be pending, done or dead")
	}
	l, err := s.Store.Deliveries(r.Context(), who, r.PathValue("id"), state, 100)
	if err != nil {
		return err
	}
	if l == nil {
		l = []store.Delivery{}
	}
	return reply(w, 200, map[string]any{"deliveries": l})
}

func (s *Server) tries(w http.ResponseWriter, r *http.Request, who store.Who) error {
	id, err := pathID(r, "id")
	if err != nil {
		return err
	}
	l, err := s.Store.Tries(r.Context(), who, id)
	if err != nil {
		return err
	}
	if l == nil {
		l = []store.Try{}
	}
	return reply(w, 200, map[string]any{"tries": l})
}

func (s *Server) again(w http.ResponseWriter, r *http.Request, who store.Who) error {
	id, err := pathID(r, "id")
	if err != nil {
		return err
	}
	if err := s.Store.SendAgain(r.Context(), who, id, time.Now().UTC()); err != nil {
		return err
	}
	return reply(w, 202, map[string]string{"status": "queued"})
}
