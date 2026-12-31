package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/notice"
)

// TestRealKafka does the crash test against Apache Kafka itself and not the
// stand-in. TEST_KAFKA is a listener that wants OAUTHBEARER, and
// TEST_KAFKA_PLAIN one that wants nothing. The workflow file shows a broker
// set up like that.
func TestRealKafka(t *testing.T) {
	addr, plain := os.Getenv("TEST_KAFKA"), os.Getenv("TEST_KAFKA_PLAIN")
	if addr == "" || plain == "" {
		t.Skip("TEST_KAFKA and TEST_KAFKA_PLAIN are not set")
	}
	// Kafka's own test setting takes tokens without a signature.
	part := func(v map[string]any) string {
		b, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(b)
	}
	page := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		now := time.Now().Unix()
		tok := part(map[string]any{"alg": "none"}) + "." + part(map[string]any{"sub": "sim-client", "iat": now, "exp": now + 3600}) + "."
		json.NewEncoder(w).Encode(map[string]any{"access_token": tok, "expires_in": 3600})
	}))
	defer page.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	pub, err := kgo.NewClient(kgo.SeedBrokers(plain), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	send := func(topic string, b []byte) {
		if err := pub.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: b}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	send(notice.HeartbeatTopic, []byte("{}"))

	x := &system{T: t, recv: NewReceiver(0)}
	defer x.recv.Close()
	x.relay = NewRelay(program, pgtest.URL(t), &sim.Sim{Broker: addr, TokenURL: page.URL}, Topic+","+notice.HeartbeatTopic, filepath.Join(t.TempDir(), "log"))
	defer x.relay.Kill()
	x.start()
	x.up()
	if err := x.relay.Subscribe(x.recv.URL, `{}`); err != nil {
		t.Fatal(err)
	}
	const crashes = 4
	for i := range crashes + 1 {
		for range 30 {
			send(Topic, Alert(x.sent))
			x.sent++
			time.Sleep(time.Duration(rand.IntN(40)) * time.Millisecond)
		}
		if i == crashes {
			break
		}
		x.relay.Kill()
		send(Topic, Alert(x.sent)) // while it is down
		x.sent++
		x.start()
	}
	x.up()
	x.whole(crashes * 4)
}
