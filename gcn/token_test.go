package gcn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakePage struct {
	*httptest.Server
	asked atomic.Int64
	down  atomic.Bool
}

func page(t *testing.T) (*fakePage, *TokenSource, *time.Time) {
	p := &fakePage{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.asked.Add(1)
		if p.down.Load() {
			w.WriteHeader(503)
			return
		}
		w.Write([]byte(`{"access_token":"tok","expires_in":3600}`))
	}))
	t.Cleanup(p.Close)
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	return p, &TokenSource{URL: p.URL, ClientID: "a", ClientSecret: "b", now: func() time.Time { return now }}, &now
}

func TestTokenIsAskedForAboutOnceAnHour(t *testing.T) {
	p, s, now := page(t)
	for range 24 * 60 { // every minute for a day
		if _, err := s.Token(context.Background()); err != nil {
			t.Fatal(err)
		}
		*now = now.Add(time.Minute)
	}
	if n := p.asked.Load(); n < 24 || n > 27 {
		t.Errorf("asked %d times in a day", n)
	}
}

func TestTokenPageDownIsNotHammered(t *testing.T) {
	p, s, now := page(t)
	p.down.Store(true)
	for range 24 * 60 * 6 { // every ten seconds for a day
		if _, err := s.Token(context.Background()); err == nil {
			t.Fatal("no token to give")
		}
		*now = now.Add(10 * time.Second)
	}
	if n := p.asked.Load(); n > 150 {
		t.Errorf("asked %d times in a day while the page was down", n)
	}
	p.down.Store(false)
	*now = now.Add(longestWait)
	if _, err := s.Token(context.Background()); err != nil {
		t.Errorf("should recover: %v", err)
	}
}

func TestOldTokenIsUsedWhileThePageIsDown(t *testing.T) {
	p, s, now := page(t)
	s.Token(context.Background())
	p.down.Store(true)
	*now = now.Add(58 * time.Minute) // time to renew, but still good
	if tok, err := s.Token(context.Background()); err != nil || tok != "tok" {
		t.Errorf("%q %v", tok, err)
	}
	*now = now.Add(3 * time.Minute)
	if _, err := s.Token(context.Background()); err == nil {
		t.Error("handed out a token that had run out")
	}
}

func TestManyAtOnceAskOnce(t *testing.T) {
	p, s, _ := page(t)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() { defer wg.Done(); s.Token(context.Background()) }()
	}
	wg.Wait()
	if n := p.asked.Load(); n != 1 {
		t.Errorf("asked %d times", n)
	}
}
