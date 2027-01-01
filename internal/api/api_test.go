package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/account"
	"github.com/abhinav343/burst-relay/internal/account/accounttest"
	"github.com/abhinav343/burst-relay/internal/deliver"
	"github.com/abhinav343/burst-relay/internal/ingest"
	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/watch"
	"github.com/abhinav343/burst-relay/internal/web"
	"github.com/abhinav343/burst-relay/notice"
)

const token = "a-long-enough-token"

type rig struct {
	*testing.T
	s   *Server
	url string
	n   int64
}

func newRig(t *testing.T) *rig {
	t.Helper()
	t.Parallel()
	db, err := store.Open(context.Background(), pgtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := &Server{Store: db, Hub: &watch.Hub{}, Log: log, Token: token, AllowPrivate: true, Version: "test", Pages: web.Files,
		Deliver: &deliver.Deliverer{Store: db, Log: log, AllowPrivate: true}, Line: func() ingest.Status { return ingest.Status{Line: ingest.Live} }}
	h := httptest.NewServer(s.Handler())
	t.Cleanup(h.Close)
	return &rig{T: t, s: s, url: h.URL}
}

func (r *rig) call(method, path, body, tok string) (int, map[string]any, http.Header) {
	r.Helper()
	req, _ := http.NewRequest(method, r.url+path, strings.NewReader(body))
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	json.Unmarshal(b, &m)
	if m == nil {
		m = map[string]any{"text": string(b)}
	}
	return resp.StatusCode, m, resp.Header
}

func (r *rig) add(event, raw string) {
	r.Helper()
	r.n++
	_, err := r.s.Store.Save(context.Background(), []store.Incoming{{Topic: "t", Offset: r.n, Raw: []byte(raw),
		Notice: notice.Notice{Mission: "Fermi", Kind: "burst", EventKey: event, AlertType: "initial", Title: event}}}, time.Now().UTC())
	if err != nil {
		r.Fatal(err)
	}
	r.s.Hub.Tell()
}

func TestSubscriptionsNeedTheToken(t *testing.T) {
	r := newRig(t)
	paths := []string{"GET /v1/subscriptions", "POST /v1/subscriptions", "GET /v1/subscriptions/x", "PATCH /v1/subscriptions/x", "DELETE /v1/subscriptions/x",
		"POST /v1/subscriptions/x/secret", "POST /v1/subscriptions/x/test", "POST /v1/subscriptions/x/confirm", "GET /v1/subscriptions/x/deliveries", "GET /v1/deliveries/1/tries", "POST /v1/deliveries/1/again"}
	for _, p := range paths {
		method, path, _ := strings.Cut(p, " ")
		for _, tok := range []string{"", "wrong", token + "x"} {
			if code, _, _ := r.call(method, path, "{}", tok); code != 401 {
				t.Errorf("%s with %q: %d", p, tok, code)
			}
		}
	}
	r.s.Token = ""
	h := httptest.NewServer(r.s.Handler())
	defer h.Close()
	r.url = h.URL
	if code, _, _ := r.call("GET", "/v1/subscriptions", "", ""); code != 403 {
		t.Errorf("no token set should mean nobody gets in, got %d", code)
	}
}

func TestSubscriptionFromStartToEnd(t *testing.T) {
	r := newRig(t)
	got := make(chan string, 9)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) { got <- q.Header.Get("webhook-signature") }))
	defer hook.Close()
	code, m, h := r.call("POST", "/v1/subscriptions", `{"name":" dome ","url":"`+hook.URL+`","filter":{"max_error_deg":1}}`, token)
	if code != 201 || m["name"] != "dome" || !strings.HasPrefix(m["secret"].(string), "whsec_") {
		t.Fatal(code, m)
	}
	path := h.Get("Location")
	if _, m, _ = r.call("GET", path, "", token); m["secret"] != nil || m["active"] != true {
		t.Fatalf("the secret must be shown once only: %v", m)
	}
	if code, m, _ = r.call("POST", path+"/test", "", token); code != 200 || m["ok"] != true || !strings.HasPrefix(<-got, "v1,") {
		t.Fatal(code, m)
	}
	if code, m, _ = r.call("PATCH", path, `{"active":false,"filter":{}}`, token); code != 200 || m["active"] != false || m["paused_reason"] != "paused by hand" {
		t.Fatal(code, m)
	}
	if code, m, _ = r.call("POST", path+"/secret", "", token); code != 200 || m["secret"] == nil {
		t.Fatal(code, m)
	}
	r.call("PATCH", path, `{"active":true}`, token)
	r.add("e:1", "x")
	_, m, _ = r.call("GET", path+"/deliveries?state=pending", "", token)
	l := m["deliveries"].([]any)
	if len(l) != 1 {
		t.Fatal(m)
	}
	id := l[0].(map[string]any)["id"]
	if code, _, _ = r.call("POST", fmt.Sprintf("/v1/deliveries/%v/again", id), "", token); code != 202 {
		t.Fatal(code)
	}
	if code, m, _ = r.call("GET", fmt.Sprintf("/v1/deliveries/%v/tries", id), "", token); code != 200 {
		t.Fatal(code, m)
	}
	if code, _, _ = r.call("DELETE", path, "", token); code != 204 {
		t.Fatal(code)
	}
	if code, _, _ = r.call("GET", path, "", token); code != 404 {
		t.Fatal(code)
	}
}

func TestBadRequests(t *testing.T) {
	r := newRig(t)
	r.s.AllowPrivate = false
	sub := func(s string) string { return `{"name":"a","url":"https://example.com"` + s + `}` }
	for _, c := range []struct {
		method, path, body string
		want               int
		say                string
	}{
		{"POST", "/v1/subscriptions", `{`, 400, "not understood"},
		{"POST", "/v1/subscriptions", `{"name":"a"}`, 400, "url are needed"},
		{"POST", "/v1/subscriptions", `{"name":" ","url":"https://example.com"}`, 400, "name must be"},
		{"POST", "/v1/subscriptions", `{"name":"a","url":"http://example.com"}`, 400, "https"},
		{"POST", "/v1/subscriptions", `{"name":"a","url":"https://127.0.0.1"}`, 400, "private"},
		{"POST", "/v1/subscriptions", sub(`,"filter":{"max_eror_deg":1}`), 400, "max_eror_deg"},
		{"POST", "/v1/subscriptions", sub(`,"filter":{"max_error_deg":-1}`), 400, "above zero"},
		{"POST", "/v1/subscriptions", sub(`,"filter":{"kinds":["bursts"]}`), 400, "unknown kind"},
		{"POST", "/v1/subscriptions", sub(``) + `{}`, 400, "after its end"},
		{"POST", "/v1/subscriptions", `{"name":"` + strings.Repeat("a", 70000) + `"}`, 413, "too long"},
		{"PATCH", "/v1/subscriptions/nope", `{"name":"b"}`, 404, "not found"},
		{"PATCH", "/v1/subscriptions/nope", `{}`, 400, "nothing to change"},
		{"GET", "/v1/subscriptions/nope/deliveries", ``, 404, "not found"},
		{"POST", "/v1/deliveries/0/again", ``, 400, "above zero"},
		{"POST", "/v1/deliveries/99/again", ``, 404, "not found"},
		{"GET", "/v1/notices?before=x", ``, 400, "whole number"},
		{"GET", "/v1/notices?limit=501", ``, 400, "at most 500"},
		{"GET", "/v1/notices?q=%00", ``, 400, "zero byte"},
		{"GET", "/v1/notices?q=%ff", ``, 400, "cannot be used"},
		{"GET", "/v1/notices/abc", ``, 400, "whole number"},
		{"GET", "/v1/notices/12", ``, 404, "not found"},
		{"GET", "/v1/notices/12/raw", ``, 404, "not found"},
		{"GET", "/v1/live?after=-1", ``, 400, "whole number"},
		{"GET", "/v1/nothing", ``, 404, "no such address"},
		{"POST", "/v1/filters/check", `{"visible":{"lat":100}}`, 400, "lat must be"},
	} {
		code, m, _ := r.call(c.method, c.path, c.body, token)
		if code != c.want || !strings.Contains(fmt.Sprint(m["error"]), c.say) {
			t.Errorf("%s %s %.60s: %d %v", c.method, c.path, c.body, code, m)
		}
	}
}

func TestRawIsNeverServedAsAPage(t *testing.T) {
	r := newRig(t)
	r.add("e:1", `<html xmlns="http://www.w3.org/1999/xhtml"><script>alert(1)</script></html>`)
	code, m, h := r.call("GET", "/v1/notices/1/raw", "", "")
	if code != 200 || !strings.HasPrefix(h.Get("Content-Type"), "text/plain") || h.Get("X-Content-Type-Options") != "nosniff" || !strings.Contains(m["text"].(string), "alert(1)") {
		t.Fatal(code, m, h)
	}
}

func TestOriginalThatWasNotKept(t *testing.T) {
	r := newRig(t)
	long := time.Now().Add(-store.KeepTestMaps - time.Hour)
	_, err := r.s.Store.Save(context.Background(), []store.Incoming{{Topic: "t", Raw: bytes.Repeat([]byte("x"), 1_000_000),
		Notice: notice.Notice{Mission: "LVK", Kind: "gravitational-wave", AlertType: "initial", Title: "MS1", Test: true, HasSkymap: true}}}, long)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.Store.DropTestMaps(context.Background(), time.Now().Add(-store.KeepTestMaps)); err != nil {
		t.Fatal(err)
	}
	if code, m, _ := r.call("GET", "/v1/notices/1/raw", "", ""); code != 410 || !strings.Contains(fmt.Sprint(m["error"]), "7 days") {
		t.Errorf("the original: %d %v", code, m)
	}
	if code, m, _ := r.call("GET", "/v1/notices/1", "", ""); code != 200 || m["title"] != "MS1" {
		t.Errorf("the alert: %d %v", code, m)
	}
}

func TestListAndStatus(t *testing.T) {
	r := newRig(t)
	for i := range 5 {
		r.add(fmt.Sprintf("e:%d", i), "x")
	}
	first := func(path string) (int, float64) {
		_, m, _ := r.call("GET", path, "", "")
		l := m["notices"].([]any)
		if len(l) == 0 {
			return 0, 0
		}
		return len(l), l[0].(map[string]any)["seq"].(float64)
	}
	if n, seq := first("/v1/notices?limit=2"); n != 2 || seq != 5 {
		t.Error(n, seq)
	}
	if n, seq := first("/v1/notices?after=2"); n != 3 || seq != 3 {
		t.Error(n, seq)
	}
	if n, _ := first("/v1/notices?event=e:1"); n != 1 {
		t.Error(n)
	}
	if n, _ := first("/v1/notices?q=nothing"); n != 0 {
		t.Error(n)
	}
	if _, m, _ := r.call("GET", "/v1/status", "", ""); m["notices"] != 5.0 || m["gcn"].(map[string]any)["line"] != "live" {
		t.Error(m)
	}
	if _, m, _ := r.call("GET", "/metrics", "", ""); !strings.Contains(m["text"].(string), "\nburst_relay_notices 5\n") {
		t.Error(m)
	}
	if code, _, _ := r.call("GET", "/readyz", "", ""); code != 200 {
		t.Error(code)
	}
	since := time.Now().Add(-time.Minute)
	r.s.Line = func() ingest.Status { return ingest.Status{Line: ingest.Live, Behind: 7, BehindSince: &since} }
	if _, m, _ := r.call("GET", "/metrics", "", ""); !strings.Contains(m["text"].(string), "\nburst_relay_behind 7\n") || !strings.Contains(m["text"].(string), "\nburst_relay_behind_seconds 60.") {
		t.Error(m)
	}
	r.s.Line = func() ingest.Status { return ingest.Status{Line: ingest.Silent} }
	if code, m, _ := r.call("GET", "/readyz", "", ""); code != 503 || !strings.Contains(m["error"].(string), "silent") {
		t.Error(code, m)
	}
}

func TestFilterCheckGivesReasons(t *testing.T) {
	r := newRig(t)
	r.add("e:1", "x")
	_, m, _ := r.call("POST", "/v1/filters/check", `{"missions":["Swift"]}`, "")
	row := m["notices"].([]any)[0].(map[string]any)
	if m["wanted"] != 0.0 || row["why"] != "mission" {
		t.Fatal(m)
	}
}

func TestLiveStreamCarriesOnWhereItStopped(t *testing.T) {
	r := newRig(t)
	r.add("e:1", "x")
	r.add("e:2", "x")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", r.url+"/v1/live", nil)
	req.Header.Set("Last-Event-ID", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	id := func() string {
		id := ""
		for sc.Scan() {
			if s, ok := strings.CutPrefix(sc.Text(), "id: "); ok {
				id = s
			}
			if sc.Text() == "event: notice" {
				return id
			}
		}
		t.Fatal("stream ended")
		return ""
	}
	if got := id(); got != "2" {
		t.Fatal(got)
	}
	r.add("e:3", "x")
	if got := id(); got != "3" {
		t.Fatal(got)
	}
}

const (
	annID = "0b9c1f0e-6a52-4c5e-9a39-0e6a1f4f7c11"
	benID = "7d0c9a52-0f43-4a7e-8d55-3a0f6f1f2b22"
)

// withAccounts switches accounts on and returns what makes the passes.
func (r *rig) withAccounts() *accounttest.Signer {
	r.Helper()
	g := accounttest.New(r)
	k, err := account.ParseKeys(g.Public())
	if err != nil {
		r.Fatal(err)
	}
	r.s.Accounts = k
	return g
}

func TestTwoPeople(t *testing.T) {
	r := newRig(t)
	g := r.withAccounts()
	ann, ben := g.Pass(annID, account.Receivers, time.Now()), g.Pass(benID, account.Receivers, time.Now())
	code, m, _ := r.call("POST", "/v1/subscriptions", `{"name":"dome","url":"`+r.hook(func() {})+`"}`, ann)
	if code != 201 {
		t.Fatal(code, m)
	}
	id := m["id"].(string)
	if _, m, _ = r.call("POST", "/v1/subscriptions/"+id+"/confirm", "", ann); m["ok"] != true {
		t.Fatal(m)
	}
	r.add("e:1", "x")
	_, m, _ = r.call("GET", "/v1/subscriptions/"+id+"/deliveries", "", ann)
	d := fmt.Sprint(m["deliveries"].([]any)[0].(map[string]any)["id"])

	for _, p := range []string{"GET /v1/subscriptions/" + id, "PATCH /v1/subscriptions/" + id, "POST /v1/subscriptions/" + id + "/secret", "POST /v1/subscriptions/" + id + "/test", "POST /v1/subscriptions/" + id + "/confirm",
		"GET /v1/subscriptions/" + id + "/deliveries", "GET /v1/deliveries/" + d + "/tries", "POST /v1/deliveries/" + d + "/again", "DELETE /v1/subscriptions/" + id} {
		method, path, _ := strings.Cut(p, " ")
		code, m, _ := r.call(method, path, `{"name":"taken"}`, ben)
		_, none, _ := r.call(method, strings.NewReplacer(id, "sub_none", "/"+d+"/", "/999/").Replace(path), `{"name":"taken"}`, ben)
		if code != 404 || fmt.Sprint(m) != fmt.Sprint(none) {
			t.Errorf("ben, %s: %d %v, and for one that is not there %v", p, code, m, none)
		}
	}
	if _, m, _ = r.call("GET", "/v1/subscriptions", "", ben); len(m["subscriptions"].([]any)) != 0 {
		t.Error("ben sees", m)
	}
	if _, m, _ = r.call("GET", "/v1/subscriptions/"+id, "", ann); m["name"] != "dome" || m["owner"] != nil {
		t.Error("ann sees", m)
	}
	// The operator has to know whose receiver it is, to be able to block somebody.
	if _, m, _ = r.call("GET", "/v1/subscriptions", "", token); len(m["subscriptions"].([]any)) != 1 || m["subscriptions"].([]any)[0].(map[string]any)["owner"] != annID {
		t.Error("the operator sees", m)
	}
}

// hook starts a receiver that answers the check, and calls f each time first.
func (r *rig) hook(f func()) string {
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		var m struct{ Challenge string }
		json.NewDecoder(q.Body).Decode(&m)
		f()
		io.WriteString(w, m.Challenge)
	}))
	r.Cleanup(h.Close)
	return h.URL
}

func TestTheCheck(t *testing.T) {
	r := newRig(t)
	ann := r.withAccounts().Pass(annID, account.Receivers, time.Now())
	add := func(url string) string {
		_, m, _ := r.call("POST", "/v1/subscriptions", `{"name":"a","url":"`+url+`"}`, ann)
		if m["active"] != false || m["paused_reason"] != store.Unchecked || m["secret"] == nil {
			t.Fatal(m)
		}
		return "/v1/subscriptions/" + m["id"].(string)
	}
	silent := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer silent.Close()
	path := add(silent.URL)
	if code, m, _ := r.call("POST", path+"/confirm", "", ann); code != 200 || m["ok"] != false || m["error"] == nil {
		t.Error(code, m)
	}
	for _, c := range [][3]string{{"PATCH", path, `{"active":true}`}, {"POST", path + "/test", ""}} {
		if code, m, _ := r.call(c[0], c[1], c[2], ann); code != 409 || !strings.Contains(m["error"].(string), "check first") {
			t.Error("the check can be skipped:", c, code, m)
		}
	}
	good := r.hook(func() {})
	if code, m, _ := r.call("PATCH", path, `{"url":"`+good+`"}`, ann); code != 200 || m["active"] != false {
		t.Error(code, m)
	}
	if code, m, _ := r.call("POST", path+"/confirm", "", ann); code != 200 || m["ok"] != true {
		t.Error(code, m)
	}
	if _, m, _ := r.call("GET", path, "", ann); m["active"] != true || m["confirmed_at"] == nil {
		t.Error(m)
	}
	if code, m, _ := r.call("POST", path+"/test", "", ann); code != 200 || m["ok"] != true {
		t.Error(code, m)
	}

	// A receiver of Ann's answers, but while it does, the address becomes one
	// of somebody else, who was never asked.
	var tricky string
	tricky = add(r.hook(func() { r.call("PATCH", tricky, `{"url":"`+silent.URL+`"}`, ann) }))
	if code, m, _ := r.call("POST", tricky+"/confirm", "", ann); code != 409 || !strings.Contains(m["error"].(string), "changed") {
		t.Error(code, m)
	}
	if _, m, _ := r.call("GET", tricky, "", ann); m["active"] != false || m["url"] != silent.URL {
		t.Error("an address that was never asked is let in:", m)
	}
}

func TestPassesAreForOneThing(t *testing.T) {
	r := newRig(t)
	if code, _, _ := r.call("GET", "/v1/subscriptions", "", accounttest.New(t).Pass(annID, account.Receivers, time.Now())); code != 401 {
		t.Error("accounts are off, but a pass was taken:", code)
	}
	if _, m, _ := r.call("GET", "/v1/status", "", ""); m["accounts"] != false {
		t.Error(m)
	}
	g := r.withAccounts()
	now := time.Now()
	if _, m, _ := r.call("GET", "/v1/status", "", ""); m["accounts"] != true {
		t.Error(m)
	}
	for _, c := range []struct {
		what, method, path, pass string
		want                     int
	}{
		{"own receivers", "GET", "/v1/subscriptions", g.Pass(annID, account.Receivers, now), 200},
		{"old pass", "GET", "/v1/subscriptions", g.Pass(annID, account.Receivers, now.Add(-time.Hour)), 401},
		{"somebody else's key", "GET", "/v1/subscriptions", accounttest.New(t).Pass(annID, account.Receivers, now), 401},
		{"pass for removing, used to look", "GET", "/v1/subscriptions", g.Pass(annID, account.Remove, now), 403},
		{"pass for receivers, used to remove", "DELETE", "/v1/owner", g.Pass(annID, account.Receivers, now), 403},
		{"the operator has no account", "DELETE", "/v1/owner", token, 403},
		{"no pass", "DELETE", "/v1/owner", "", 401},
	} {
		if code, m, _ := r.call(c.method, c.path, "", c.pass); code != c.want {
			t.Errorf("%s: %d %v", c.what, code, m)
		}
	}
}

func TestRemovingAnAccount(t *testing.T) {
	r := newRig(t)
	g := r.withAccounts()
	now := time.Now()
	ann, ben := g.Pass(annID, account.Receivers, now), g.Pass(benID, account.Receivers, now)
	add := func(pass string) int {
		code, _, _ := r.call("POST", "/v1/subscriptions", `{"name":"a","url":"http://example.com"}`, pass)
		return code
	}
	for range store.MaxReceivers {
		if code := add(ann); code != 201 {
			t.Fatal(code)
		}
	}
	if code := add(ann); code != 409 {
		t.Error("one too many:", code)
	}
	if code := add(ben); code != 201 {
		t.Error(code)
	}
	if code, m, _ := r.call("DELETE", "/v1/owner", "", g.Pass(annID, account.Remove, now)); code != 204 {
		t.Fatal(code, m)
	}
	if code := add(ann); code != 401 {
		t.Error("the account is gone, but a pass from before still adds:", code)
	}
	if _, m, _ := r.call("GET", "/v1/subscriptions", "", token); len(m["subscriptions"].([]any)) != 1 {
		t.Error(m)
	}
}

func TestLimits(t *testing.T) {
	r := newRig(t)
	g := r.withAccounts()
	r.s.Proxy = true
	from := func(address, method, path, body, pass string) (int, http.Header) {
		req, _ := http.NewRequest(method, r.url+path, strings.NewReader(body))
		req.Header.Set("X-Forwarded-For", address)
		req.Header.Set("Authorization", "Bearer "+pass)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode, resp.Header
	}
	until429 := func(address, method, path, body, pass string) (n int) {
		for n = range 1000 {
			if code, h := from(address, method, path, body, pass); code == 429 {
				if s, err := strconv.Atoi(h.Get("Retry-After")); err != nil || s < 1 || s > 60 {
					t.Error("Retry-After:", h.Get("Retry-After"))
				}
				return n
			}
		}
		return -1
	}
	// A few more than the burst get through, because time passes.
	about := func(what string, got, want int) {
		t.Helper()
		if got < want || got > want+want/4+2 {
			t.Errorf("%s: stopped after %d, want about %d", what, got, want)
		}
	}
	about("one address", until429("203.0.113.1", "GET", "/v1/nothing", "", ""), 100)
	if n := until429("1.1.1.1, 203.0.113.1", "GET", "/v1/nothing", "", ""); n > 2 {
		t.Error("a made-up address in front got round the limit:", n)
	}
	if code, _ := from("203.0.113.2", "GET", "/v1/status", "", ""); code != 200 {
		t.Error("another address pays for it:", code)
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		if code, _ := from("203.0.113.1", "GET", path, "", ""); code != 200 {
			t.Error(path, code)
		}
	}
	if code, _ := from("203.0.113.1", "GET", "/v1/subscriptions", "", token); code != 200 {
		t.Error("the operator is limited:", code)
	}
	now := time.Now()
	ann, ben := g.Pass(annID, account.Receivers, now), g.Pass(benID, account.Receivers, now)
	about("one account", until429("203.0.113.3", "GET", "/v1/subscriptions", "", ann), 20)
	if code, _ := from("203.0.113.3", "GET", "/v1/subscriptions", "", ben); code != 200 {
		t.Error("another account pays for it:", code)
	}
	_, m, _ := r.call("POST", "/v1/subscriptions", `{"name":"a","url":"`+r.hook(func() {})+`"}`, ben)
	hook := m["url"].(string)
	about("checks", until429("203.0.113.4", "POST", "/v1/subscriptions/"+m["id"].(string)+"/confirm", "", ben), 5)

	// Whoever deletes the account and signs in again is somebody new to the
	// relay, but the server they aim at is the same.
	asked := 0
	for i := range 9 {
		pass := g.Pass(fmt.Sprintf("00000000-0000-0000-0000-%012d", i), account.Receivers, now)
		_, m, _ := r.call("POST", "/v1/subscriptions", `{"name":"a","url":"`+hook+`/`+fmt.Sprint(i)+`"}`, pass)
		for range 5 {
			if code, _ := from("203.0.113.5", "POST", "/v1/subscriptions/"+m["id"].(string)+"/confirm", "", pass); code == 200 {
				asked++
			}
		}
	}
	if asked > 8 {
		t.Errorf("new accounts had the same server asked %d more times", asked)
	}
}

func TestOpenStreamsPerAddress(t *testing.T) {
	r := newRig(t)
	r.s.Proxy = true
	open := func(address string) int {
		req, _ := http.NewRequestWithContext(t.Context(), "GET", r.url+"/v1/live", nil)
		req.Header.Set("X-Forwarded-For", address)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp.StatusCode
	}
	for i := range 30 {
		if code := open("203.0.113.1"); code != 200 {
			t.Fatal(i, code)
		}
	}
	if code := open("203.0.113.1"); code != 503 {
		t.Error("one more:", code)
	}
	if code := open("203.0.113.2"); code != 200 {
		t.Error("another address:", code)
	}
}

func TestMetricsKeepTheirNames(t *testing.T) {
	r := newRig(t)
	now := time.Now().UTC()
	r.add("e:1", "x") // without a time from NASA there is nothing to measure
	for i, old := range []time.Duration{3 * time.Second, 40 * time.Second} {
		if _, err := r.s.Store.Save(context.Background(), []store.Incoming{{Topic: "t", Offset: int64(100 + i), Raw: []byte("y"), Published: now.Add(-old),
			Notice: notice.Notice{EventKey: "e:2"}}}, now); err != nil {
			t.Fatal(err)
		}
	}
	code, m, h := r.call("GET", "/metrics", "", "")
	text, _ := m["text"].(string)
	if code != 200 || !strings.HasPrefix(h.Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Errorf("%d, %q", code, h.Get("Content-Type"))
	}
	for _, x := range []string{"line_live gauge", "heartbeat_age_seconds gauge", "reconnects_total counter", "behind gauge", "behind_seconds gauge",
		"repeats_skipped_total counter", "notices gauge", "notices_unreadable gauge", "deliveries_waiting gauge", "deliveries_oldest_waiting_seconds gauge",
		"deliveries_done gauge", "deliveries_dead gauge", "webhook_failures_total counter", "store_seconds histogram", "first_send_seconds histogram"} {
		name, _, _ := strings.Cut(x, " ")
		if !strings.Contains(text, "# TYPE burst_relay_"+x+"\n") || !strings.Contains(text, "\nburst_relay_"+name) {
			t.Errorf("%s is not there", x)
		}
	}
	for _, line := range []string{"burst_relay_notices 3", `burst_relay_store_seconds_bucket{le="2"} 0`, `burst_relay_store_seconds_bucket{le="5"} 1`,
		`burst_relay_store_seconds_bucket{le="30"} 1`, `burst_relay_store_seconds_bucket{le="60"} 2`, "burst_relay_store_seconds_count 2", "burst_relay_first_send_seconds_count 0"} {
		if !strings.Contains(text, "\n"+line+"\n") {
			t.Errorf("no line %q", line)
		}
	}
	if t.Failed() {
		t.Log(text)
	}
}
