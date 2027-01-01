package trace_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/deliver"
	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/ingest"
	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/trace"
)

// These tests do not run side by side: there is one tracer for the whole program.

const topic = "gcn.notices.swift.bat.guano"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// clean forgets what an earlier test set up.
func clean(t *testing.T) {
	otel.SetTracerProvider(noop.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
}

// remember keeps every span in memory, as a new program would begin with none.
func remember(t *testing.T) *tracetest.InMemoryExporter {
	e := tracetest.NewInMemoryExporter()
	clean(t)
	otel.SetTracerProvider(sdk.NewTracerProvider(sdk.WithSyncer(e)))
	return e
}

func until(t *testing.T, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("waited 15 s: %s", what)
}

// during runs f until the test is done with it.
func during(f func(ctx context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f(ctx) }()
	return sync.OnceFunc(func() { cancel(); <-done })
}

func open(t *testing.T, url string) *store.Store {
	t.Helper()
	db, err := store.Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

// read takes one alert from a broker into the store.
func read(t *testing.T, db *store.Store) {
	t.Helper()
	s, err := sim.Start(sim.Options{Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	in := &ingest.Ingester{Source: "sim", Store: db, Log: quiet, Open: func() (ingest.Reader, error) {
		return gcn.New(gcn.Config{ClientID: "sim-client", ClientSecret: "sim-secret", Group: "g", Topics: []string{topic}, Brokers: []string{s.Broker},
			TokenURL: s.TokenURL, Insecure: true, Options: []kgo.Opt{kgo.FetchMaxWait(100 * time.Millisecond)}})
	}}
	stop := during(func(ctx context.Context) { in.Run(ctx) })
	defer stop()
	if err := s.Publish(context.Background(), topic, []byte(`{"mission":"Swift","instrument":"BAT-GUANO","id":["1"],"alert_type":"initial"}`)); err != nil {
		t.Fatal(err)
	}
	until(t, "the alert in the store", func() bool { return in.Status().Saved == 1 })
}

// send delivers whatever waits until the receiver had so many calls.
func send(t *testing.T, db *store.Store, calls func() int, want int) {
	t.Helper()
	d := &deliver.Deliverer{Store: db, Log: quiet, AllowPrivate: true, Waits: []time.Duration{20 * time.Millisecond}}
	stop := during(func(ctx context.Context) { d.Run(ctx, nil) })
	defer stop() // it waits for what is under way
	until(t, "the calls", func() bool { return calls() >= want })
}

// receiver fails the first time, and says its own address while it does.
func receiver(t *testing.T) (address string, bodies func() []string) {
	var mu sync.Mutex
	var got []string
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if got = append(got, string(b)); len(got) == 1 {
			w.WriteHeader(503)
			fmt.Fprintf(w, "http://%s is busy", r.Host)
		}
	}))
	t.Cleanup(h.Close)
	return h.URL, func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), got...) }
}

func subscribe(t *testing.T, db *store.Store, address string) store.Subscription {
	t.Helper()
	s, err := db.AddSubscription(context.Background(), store.Who{Operator: true}, "x", address, filter.Filter{}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func attrs(s tracetest.SpanStub) map[string]string {
	m := map[string]string{}
	for _, a := range s.Attributes {
		m[string(a.Key)] = a.Value.Emit()
	}
	return m
}

func TestOneTraceFromKafkaToReceiver(t *testing.T) {
	spans := remember(t)
	db := open(t, pgtest.URL(t))
	address, bodies := receiver(t)
	sub := subscribe(t, db, address)
	read(t, db)
	send(t, db, func() int { return len(bodies()) }, 2)

	got := map[string][]tracetest.SpanStub{}
	for _, s := range spans.GetSpans() {
		got[s.Name] = append(got[s.Name], s)
	}
	if len(got) != 3 || len(got["gcn.receive"]) != 1 || len(got["store.save"]) != 1 || len(got["deliver.send"]) != 2 {
		t.Fatalf("spans: %v", got)
	}
	root := got["gcn.receive"][0]
	if root.Parent.IsValid() {
		t.Error("gcn.receive is not the beginning")
	}
	if a := attrs(root); a["messaging.destination.name"] != topic || a["messaging.destination.partition.id"] != "0" || a["messaging.kafka.offset"] != "0" || a["gcn.published"] == "" {
		t.Errorf("gcn.receive says %v", a)
	}
	if a := attrs(got["store.save"][0]); a["burst.receivers"] != "1" || a["burst.notice"] != "1" || a["burst.repeat"] != "false" {
		t.Errorf("store.save says %v", a)
	}
	for i, want := range []map[string]string{
		{"burst.try": "1", "http.response.status_code": "503", "burst.subscription": sub.ID, "burst.state": "pending", "burst.notice": "1"},
		{"burst.try": "2", "http.response.status_code": "200", "burst.subscription": sub.ID, "burst.state": "done", "burst.notice": "1"},
	} {
		s := got["deliver.send"][i]
		for k, v := range want {
			if a := attrs(s); a[k] != v {
				t.Errorf("try %d: %s is %q, want %q", i+1, k, a[k], v)
			}
		}
		if failed := s.Status.Code == codes.Error; failed != (i == 0) {
			t.Errorf("try %d: status %v", i+1, s.Status)
		}
	}
	u, _ := url.Parse(address)
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID() != root.SpanContext.TraceID() {
			t.Errorf("%s is in another trace", s.Name)
		}
		if s.Name != "gcn.receive" && s.Parent.SpanID() != root.SpanContext.SpanID() {
			t.Errorf("%s does not hang on gcn.receive", s.Name)
		}
		if all := fmt.Sprintf("%+v", s); strings.Contains(all, u.Host) || strings.Contains(all, u.Port()) {
			t.Errorf("%s gives the receiver's address away: %s", s.Name, all)
		}
	}
	for _, b := range bodies() {
		if strings.Contains(b, root.SpanContext.TraceID().String()) {
			t.Error("the receiver got the trace number")
		}
	}
}

func TestTraceSurvivesARestart(t *testing.T) {
	at := pgtest.URL(t)
	address, bodies := receiver(t)

	first := remember(t)
	db := open(t, at)
	subscribe(t, db, address)
	read(t, db)
	db.Close()

	second := remember(t) // another relay, which knows only what the store holds
	send(t, open(t, at), func() int { return len(bodies()) }, 2)
	a, b := first.GetSpans(), second.GetSpans()
	if len(a) != 2 || len(b) != 2 {
		t.Fatalf("%d spans before and %d after", len(a), len(b))
	}
	for _, s := range b {
		if s.SpanContext.TraceID() != a[0].SpanContext.TraceID() {
			t.Errorf("%s began a new trace", s.Name)
		}
	}
}

func TestNothingIsFollowedUnlessAsked(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	clean(t)
	before := otel.GetTracerProvider()
	stop, err := trace.Start(context.Background(), "test", quiet)
	if err != nil || stop(context.Background()) != nil || otel.GetTracerProvider() != before {
		t.Error("it began to trace", err)
	}
	db := open(t, pgtest.URL(t))
	read(t, db)
	if n, err := db.Notice(context.Background(), 1); err != nil || n.Trace != "" {
		t.Errorf("trace %q, %v", n.Trace, err)
	}
}

func begin(t *testing.T, endpoint string, log *slog.Logger) (stop func(context.Context) error) {
	t.Helper()
	clean(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
	stop, err := trace.Start(context.Background(), "v-test", log)
	if err != nil {
		t.Fatal(err)
	}
	return stop
}

func TestSpansGoToTheEndpoint(t *testing.T) {
	var mu sync.Mutex
	var got []byte
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/v1/traces" {
			got = append(got, b...)
		}
	}))
	defer h.Close()
	stop := begin(t, h.URL, quiet)
	_, s := trace.Tracer().Start(context.Background(), "a-span")
	s.End()
	if err := stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"a-span", "burst-relay", "v-test"} {
		if !bytes.Contains(got, []byte(want)) {
			t.Errorf("%q is not in what was sent", want)
		}
	}
}

// Nobody at the other end is not worth a line in the log every few seconds.
func TestATraceProblemIsSaidOnce(t *testing.T) {
	var log bytes.Buffer
	begin(t, "http://127.0.0.1:1", slog.New(slog.NewTextHandler(&log, nil)))
	for range 5 {
		otel.Handle(fmt.Errorf("could not send"))
	}
	if n := strings.Count(log.String(), "could not send"); n != 1 {
		t.Errorf("said %d times:\n%s", n, log.String())
	}
}
