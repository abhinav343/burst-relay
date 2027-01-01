package deliver

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/store"
)

func TestChallenge(t *testing.T) {
	type question struct{ Type, Challenge string }
	secret := "whsec_c2VjcmV0"
	for _, c := range []struct {
		what   string
		answer func(w http.ResponseWriter, q question, body []byte)
		say    string // empty: the receiver is let in
	}{
		{"as text", func(w http.ResponseWriter, q question, _ []byte) { io.WriteString(w, q.Challenge) }, ""},
		{"as text with a new line", func(w http.ResponseWriter, q question, _ []byte) { io.WriteString(w, q.Challenge+"\r\n") }, ""},
		{"as JSON", func(w http.ResponseWriter, q question, _ []byte) {
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(map[string]string{"challenge": q.Challenge})
		}, ""},
		{"nothing", func(http.ResponseWriter, question, []byte) {}, "did not send back"},
		{"ok", func(w http.ResponseWriter, _ question, _ []byte) { io.WriteString(w, `{"status":"ok"}`) }, "did not send back"},
		{"something else", func(w http.ResponseWriter, _ question, _ []byte) {
			io.WriteString(w, strings.Repeat("0", 32))
		}, "did not send back"},
		{"only part", func(w http.ResponseWriter, q question, _ []byte) { io.WriteString(w, q.Challenge[:31]) }, "did not send back"},
		{"a server that repeats whatever it hears", func(w http.ResponseWriter, _ question, b []byte) { w.Write(b) }, "did not send back"},
		{"right, in a page", func(w http.ResponseWriter, q question, _ []byte) { io.WriteString(w, "<p>"+q.Challenge+"</p>") }, "did not send back"},
		{"right, but an error", func(w http.ResponseWriter, q question, _ []byte) {
			w.WriteHeader(500)
			io.WriteString(w, q.Challenge+" private words")
		}, "answered 500"},
		{"a redirect", func(w http.ResponseWriter, q question, _ []byte) {
			w.Header().Set("Location", "http://127.0.0.1/")
			w.WriteHeader(302)
			io.WriteString(w, q.Challenge)
		}, "answered 302"},
		{"too slow", func(w http.ResponseWriter, q question, _ []byte) {
			time.Sleep(400 * time.Millisecond)
			io.WriteString(w, q.Challenge)
		}, "took too long"},
	} {
		t.Run(c.what, func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				var q question
				if json.Unmarshal(b, &q) != nil || q.Type != "challenge" || len(q.Challenge) != 32 {
					t.Errorf("asked %s", b)
				}
				at, _ := strconv.ParseInt(r.Header.Get("webhook-timestamp"), 10, 64)
				if r.Header.Get("webhook-signature") != Sign(secret, r.Header.Get("webhook-id"), time.Unix(at, 0), b) {
					t.Error("not signed")
				}
				c.answer(w, q, b)
			}))
			defer h.Close()
			d := &Deliverer{Log: quiet, AllowPrivate: true, Timeout: 200 * time.Millisecond}
			err := d.Challenge(t.Context(), store.Subscription{ID: "sub_1", URL: h.URL, Secret: secret})
			switch {
			case c.say == "" && err != nil:
				t.Error(err)
			case c.say != "" && (err == nil || !strings.Contains(err.Error(), c.say)):
				t.Errorf("got %v, want %q", err, c.say)
			case err != nil && strings.Contains(err.Error(), "private words"):
				t.Error("what the other side said was passed on:", err)
			}
		})
	}
}

func TestChallengeNeverGoesToPrivateNetworks(t *testing.T) {
	asked := false
	h := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked = true }))
	defer h.Close()
	err := (&Deliverer{Log: quiet}).Challenge(t.Context(), store.Subscription{URL: h.URL})
	if !ErrPrivate(err) || asked {
		t.Error(err, asked)
	}
}

// The relay must not tell people what a server that is not theirs has said.
func TestChallengeKeepsWhatItHeardToItself(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			io.WriteString(c, "220 mail.inside.example ESMTP\r\n")
			c.Close()
		}
	}()
	tls := httptest.NewTLSServer(http.NotFoundHandler())
	defer tls.Close()
	d := &Deliverer{Log: quiet, AllowPrivate: true}
	for url, want := range map[string]string{
		"http://" + l.Addr().String(): "the receiver did not answer as a web server does",
		"http://127.0.0.1:1":          "could not connect to the receiver",
		tls.URL:                       "the receiver's HTTPS certificate is not valid",
	} {
		if err := d.Challenge(t.Context(), store.Subscription{URL: url}); err == nil || err.Error() != want {
			t.Errorf("%s: got %q, want %q", url, err, want)
		}
	}
}

func TestNothingBeforeTheCheck(t *testing.T) {
	r := newRig(t, nil)
	got := make(chan string, 9)
	h := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, q *http.Request) { got <- q.Header.Get("webhook-id") }))
	defer h.Close()
	ann := store.Who{Owner: "ann"}
	s, err := r.db.AddSubscription(bg, ann, "x", h.URL, filter.Filter{}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	r.alert("e:1", "initial")
	select {
	case id := <-got:
		t.Fatal("sent before the check:", id)
	case <-time.After(300 * time.Millisecond):
	}
	if err := r.db.Confirm(bg, ann, s.ID, s.URL, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	r.alert("e:2", "initial")
	select {
	case id := <-got:
		if id != WebhookID(s.ID, 2) {
			t.Error("the first one sent is", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was sent after the check")
	}
}
