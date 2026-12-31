// Package sim is a stand-in for NASA's side: a Kafka broker that wants the
// same kind of sign-in, a page that hands out tokens, and a heartbeat. It is
// built on kfake from the franz-go project.
//
// One difference from the real thing: a client that does not sign in at all
// is let in. A client that signs in with a wrong token is refused.
package sim

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/abhinav343/burst-relay/notice"
)

// Options for Start. Zero values are fine.
type Options struct {
	ClientID, ClientSecret string
	Topics                 []string
	BrokerPort, TokenPort  int // 0 picks a free one
	TokenLife              time.Duration
}

// Sim is a running stand-in.
type Sim struct {
	Cluster  *kfake.Cluster
	Broker   string // host:port
	TokenURL string

	TokenRequests atomic.Int64 // how often a token was asked for
	RefuseTokens  atomic.Bool  // answer like a page that is down
	BadSignIns    atomic.Int64

	opt    Options
	srv    *http.Server
	kc     *kgo.Client
	mu     sync.Mutex
	tokens map[string]time.Time
}

// Start brings the stand-in up on this computer only.
func Start(o Options) (*Sim, error) {
	if o.ClientID == "" {
		o.ClientID, o.ClientSecret = "sim-client", "sim-secret"
	}
	if o.TokenLife == 0 {
		o.TokenLife = time.Hour
	}
	s := &Sim{opt: o, tokens: map[string]time.Time{}}

	c, err := kfake.NewCluster(
		kfake.NumBrokers(1), kfake.Ports(o.BrokerPort), kfake.SeedTopics(1, o.Topics...),
		// A program that was killed should not hold on to its topics for long.
		kfake.GroupMinSessionTimeout(time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("stand-in broker: %w", err)
	}
	s.Cluster, s.Broker = c, c.ListenAddrs()[0]
	c.ControlKey(int16(kmsg.SASLHandshake), s.handshake)
	c.ControlKey(int16(kmsg.SASLAuthenticate), s.authenticate)

	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", o.TokenPort))
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("stand-in token page: %w", err)
	}
	s.TokenURL = "http://" + l.Addr().String() + "/oauth2/token"
	mux := http.NewServeMux()
	mux.HandleFunc("POST /oauth2/token", s.token)
	s.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go s.srv.Serve(l)

	s.kc, err = kgo.NewClient(kgo.SeedBrokers(s.Broker), kgo.ProducerLinger(0), kgo.ProducerBatchMaxBytes(16<<20))
	if err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// Close stops everything.
func (s *Sim) Close() {
	if s.kc != nil {
		s.kc.Close()
	}
	s.srv.Close()
	s.Cluster.Close()
}

// Publish sends one alert.
func (s *Sim) Publish(ctx context.Context, topic string, value []byte) error {
	return s.kc.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: value}).FirstErr()
}

// Beat sends a heartbeat every so often until the context ends.
func (s *Sim) Beat(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			b, _ := json.Marshal(map[string]string{
				"$schema":        "https://gcn.nasa.gov/schema/v7.4.0/gcn/notices/core/Alert.schema.json",
				"alert_datetime": now.UTC().Format("2006-01-02T15:04:05.000000Z"),
			})
			s.Publish(ctx, notice.HeartbeatTopic, b)
		}
	}
}

func (s *Sim) token(w http.ResponseWriter, r *http.Request) {
	s.TokenRequests.Add(1)
	w.Header().Set("Content-Type", "application/json")
	if s.RefuseTokens.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	id, secret, _ := r.BasicAuth()
	if id != s.opt.ClientID || secret != s.opt.ClientSecret || r.FormValue("grant_type") != "client_credentials" {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error":"invalid_client"}`))
		return
	}
	b := make([]byte, 16)
	rand.Read(b)
	tok := hex.EncodeToString(b)
	s.mu.Lock()
	s.tokens[tok] = time.Now().Add(s.opt.TokenLife)
	s.mu.Unlock()
	json.NewEncoder(w).Encode(map[string]any{"access_token": tok, "expires_in": s.opt.TokenLife.Seconds(), "token_type": "Bearer"})
}

func (s *Sim) handshake(kreq kmsg.Request) (kmsg.Response, error, bool) {
	s.Cluster.KeepControl()
	req := kreq.(*kmsg.SASLHandshakeRequest)
	resp := req.ResponseKind().(*kmsg.SASLHandshakeResponse)
	resp.SupportedMechanisms = []string{"OAUTHBEARER"}
	if req.Mechanism != "OAUTHBEARER" {
		resp.ErrorCode = kerr.UnsupportedSaslMechanism.Code
	}
	return resp, nil, true
}

func (s *Sim) authenticate(kreq kmsg.Request) (kmsg.Response, error, bool) {
	s.Cluster.KeepControl()
	req := kreq.(*kmsg.SASLAuthenticateRequest)
	resp := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
	_, rest, _ := bytes.Cut(req.SASLAuthBytes, []byte("\x01auth=Bearer "))
	tok, _, _ := bytes.Cut(rest, []byte("\x01"))
	s.mu.Lock()
	until, known := s.tokens[string(tok)]
	s.mu.Unlock()
	if !known || time.Now().After(until) {
		s.BadSignIns.Add(1)
		resp.ErrorCode = kerr.SaslAuthenticationFailed.Code
		msg := "invalid token"
		resp.ErrorMessage = &msg
	}
	return resp, nil, true
}
