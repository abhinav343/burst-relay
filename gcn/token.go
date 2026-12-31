package gcn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// TokenSource gets access tokens from NASA and keeps each one until shortly
// before it runs out. NASA asks clients not to request tokens often and may
// switch off credentials that do, so after a failure it waits, longer each
// time, before asking again.
type TokenSource struct {
	URL          string
	ClientID     string
	ClientSecret string
	Scope        string // optional
	HTTP         *http.Client

	now func() time.Time // for tests

	mu      sync.Mutex
	token   string
	renewAt time.Time
	dead    time.Time // when the token stops working
	waitTil time.Time
	fails   int
	lastErr error
}

const (
	firstWait   = 30 * time.Second
	longestWait = 10 * time.Minute
)

// Token returns a token that is good for at least a little while.
func (s *TokenSource) Token(ctx context.Context) (string, error) {
	s.mu.Lock() // one request at a time; the others wait for its answer
	defer s.mu.Unlock()
	now := time.Now()
	if s.now != nil {
		now = s.now()
	}
	if s.token != "" && now.Before(s.renewAt) {
		return s.token, nil
	}
	if now.Before(s.waitTil) {
		return s.oldToken(now, fmt.Errorf("waiting until %s before asking for a token again: %w", s.waitTil.UTC().Format("15:04:05"), s.lastErr))
	}
	token, life, err := s.fetch(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return "", err // we stopped asking; that is not NASA saying no
		}
		wait := longestWait
		if s.fails < 5 {
			wait = min(firstWait<<s.fails, longestWait)
		}
		s.fails++
		s.lastErr, s.waitTil = err, now.Add(wait)
		return s.oldToken(now, err)
	}
	early := min(life/10, 5*time.Minute)
	s.token, s.renewAt, s.dead = token, now.Add(life-early), now.Add(life)
	s.fails, s.lastErr, s.waitTil = 0, nil, time.Time{}
	return token, nil
}

// oldToken hands out the last token if it still has some life in it.
func (s *TokenSource) oldToken(now time.Time, err error) (string, error) {
	if s.token != "" && now.Before(s.dead) {
		return s.token, nil
	}
	return "", err
}

func (s *TokenSource) fetch(ctx context.Context) (token string, life time.Duration, err error) {
	form := url.Values{"grant_type": {"client_credentials"}}
	if s.Scope != "" {
		form.Set("scope", s.Scope)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(url.QueryEscape(s.ClientID), url.QueryEscape(s.ClientSecret))
	hc := s.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("ask for a token: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", 0, fmt.Errorf("ask for a token: %w", err)
	}
	var a struct {
		AccessToken string  `json:"access_token"`
		ExpiresIn   float64 `json:"expires_in"`
		Error       string  `json:"error"`
	}
	jsonErr := json.Unmarshal(body, &a)
	switch {
	case a.Error == "invalid_client":
		return "", 0, ErrBadCredentials
	case resp.StatusCode != http.StatusOK:
		return "", 0, fmt.Errorf("ask for a token: %s %s", resp.Status, a.Error)
	case jsonErr != nil || a.AccessToken == "" || strings.ContainsRune(a.AccessToken, 1):
		return "", 0, errors.New("ask for a token: the answer has no token in it")
	}
	life = time.Duration(a.ExpiresIn * float64(time.Second))
	if life < time.Minute || life > 24*time.Hour {
		life = time.Hour
	}
	return a.AccessToken, life, nil
}

// ErrBadCredentials means NASA does not know the client ID or the secret is wrong.
var ErrBadCredentials = errors.New("GCN did not accept the client ID and secret")
