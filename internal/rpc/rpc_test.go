package rpc

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/abhinav343/burst-relay/internal/ingest"
	"github.com/abhinav343/burst-relay/internal/pb"
	"github.com/abhinav343/burst-relay/internal/pgtest"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/watch"
	"github.com/abhinav343/burst-relay/notice"
)

type rig struct {
	db   *store.Store
	hub  *watch.Hub
	c    pb.RelayServiceClient
	cc   *grpc.ClientConn
	stop func()
	n    int64
}

func newRig(t *testing.T, change func(*Server)) *rig {
	t.Helper()
	t.Parallel()
	db, err := store.Open(context.Background(), pgtest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	r := &rig{db: db, hub: &watch.Hub{}}
	srv := &Server{Store: db, Hub: r.hub, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Version: "test",
		Line: func() ingest.Status { return ingest.Status{Line: ingest.Live} }}
	if change != nil {
		change(srv)
	}
	var g *grpc.Server
	g, r.stop = New(srv)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go g.Serve(l)
	t.Cleanup(g.Stop)
	cc, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	r.c, r.cc = pb.NewRelayServiceClient(cc), cc
	return r
}

func p(v float64) *float64 { return &v }

func (r *rig) add(t *testing.T, event, typ string, errDeg *float64) {
	t.Helper()
	r.n++
	n := notice.Notice{Topic: "t", Mission: "Fermi", Kind: "burst", EventKey: event, AlertType: typ, Title: event}
	if errDeg != nil {
		n.RA, n.Dec, n.ErrorDeg = p(1), p(2), errDeg
	}
	if _, err := r.db.Save(context.Background(), []store.Incoming{{Topic: "t", Offset: r.n, Raw: fmt.Append(nil, r.n), Notice: n}}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	r.hub.Tell()
}

func ctx10(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return c
}

// next skips messages that only say how far the stream is.
func next(t *testing.T, s grpc.ServerStreamingClient[pb.WatchResponse]) *pb.WatchResponse {
	t.Helper()
	for {
		m, err := s.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if m.Notice != nil {
			return m
		}
	}
}

func TestWatchGivesOldThenNew(t *testing.T) {
	r := newRig(t, nil)
	r.add(t, "e:1", "initial", nil)
	r.add(t, "e:2", "initial", nil)
	s, err := r.c.Watch(ctx10(t), &pb.WatchRequest{AfterSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if m := next(t, s); m.Seq != 2 || m.Line != "live" {
		t.Fatalf("%v", m)
	}
	r.add(t, "e:3", "initial", nil)
	if m := next(t, s); m.Notice.EventKey != "e:3" {
		t.Fatalf("%v", m)
	}
}

func TestRetractionComesEvenAfterABreak(t *testing.T) {
	r := newRig(t, nil)
	sharp := &pb.Filter{MaxErrorDeg: p(1)}
	r.add(t, "e:1", "initial", p(.5)) // wanted
	r.add(t, "e:2", "initial", p(9))  // not wanted
	r.add(t, "e:2", "retraction", nil)
	r.add(t, "e:1", "retraction", nil)
	// A new stream, which never sent e:1 itself.
	s, err := r.c.Watch(ctx10(t), &pb.WatchRequest{AfterSeq: 1, Filter: sharp})
	if err != nil {
		t.Fatal(err)
	}
	if m := next(t, s); m.Seq != 4 || !m.Followed || m.Notice.AlertType != "retraction" {
		t.Fatalf("%v", m)
	}
}

func TestQuietStreamSaysHowFarItIs(t *testing.T) {
	r := newRig(t, func(s *Server) { s.Idle = 100 * time.Millisecond })
	r.add(t, "e:1", "initial", nil)
	s, _ := r.c.Watch(ctx10(t), &pb.WatchRequest{Filter: &pb.Filter{Missions: []string{"Swift"}}})
	for range 3 {
		if m, err := s.Recv(); err != nil || m.Seq != 1 || m.Notice != nil {
			t.Fatalf("%v %v", m, err)
		}
	}
}

func TestLongBacklog(t *testing.T) {
	r := newRig(t, nil)
	var in []store.Incoming
	for i := range int64(1050) {
		in = append(in, store.Incoming{Topic: "t", Offset: i, Raw: fmt.Append(nil, i), Notice: notice.Notice{Mission: "Fermi", Kind: "burst"}})
	}
	if _, err := r.db.Save(context.Background(), in, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	s, _ := r.c.Watch(ctx10(t), &pb.WatchRequest{})
	for want := int64(1); want <= 1050; want++ {
		if m := next(t, s); m.Seq != want {
			t.Fatalf("got %d, want %d", m.Seq, want)
		}
	}
}

func TestShutdownTellsStreams(t *testing.T) {
	r := newRig(t, nil)
	s, _ := r.c.Watch(ctx10(t), &pb.WatchRequest{})
	s.Recv()
	r.stop()
	_, err := s.Recv()
	for err == nil {
		_, err = s.Recv()
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
}

func TestTooManyStreams(t *testing.T) {
	r := newRig(t, func(s *Server) { s.Max = 1 })
	a, _ := r.c.Watch(ctx10(t), &pb.WatchRequest{})
	a.Recv()
	b, _ := r.c.Watch(ctx10(t), &pb.WatchRequest{})
	if _, err := b.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
}

func TestBadRequests(t *testing.T) {
	r := newRig(t, nil)
	c := ctx10(t)
	watchErr := func(q *pb.WatchRequest) error { s, _ := r.c.Watch(c, q); _, err := s.Recv(); return err }
	_, e1 := r.c.GetNotice(c, &pb.GetNoticeRequest{Seq: 99})
	_, e2 := r.c.GetNotice(c, &pb.GetNoticeRequest{})
	_, e3 := r.c.ListNotices(c, &pb.ListNoticesRequest{Text: "a\x00b"})
	for i, x := range []struct {
		err  error
		want codes.Code
	}{{watchErr(&pb.WatchRequest{AfterSeq: -1}), codes.InvalidArgument},
		{watchErr(&pb.WatchRequest{Filter: &pb.Filter{Kinds: []string{"x"}}}), codes.InvalidArgument},
		{watchErr(&pb.WatchRequest{Filter: &pb.Filter{Near: &pb.Filter_Circle{Ra: 1, Dec: 1}}}), codes.InvalidArgument},
		{e1, codes.NotFound}, {e2, codes.InvalidArgument}, {e3, codes.InvalidArgument}} {
		if status.Code(x.err) != x.want {
			t.Errorf("%d: %v, want %v", i, x.err, x.want)
		}
	}
}

func TestListGetStatus(t *testing.T) {
	r := newRig(t, nil)
	r.add(t, "e:1", "initial", p(1))
	r.add(t, "e:2", "initial", nil)
	c := ctx10(t)
	l, err := r.c.ListNotices(c, &pb.ListNoticesRequest{Limit: 1})
	if err != nil || len(l.Notices) != 1 || l.Notices[0].Seq != 2 || l.Notices[0].Ra != nil {
		t.Fatal(l, err)
	}
	g, err := r.c.GetNotice(c, &pb.GetNoticeRequest{Seq: 1, Raw: true})
	if err != nil || string(g.Raw) != "1" || g.Notice.GetErrorDeg() != 1 {
		t.Fatal(g, err)
	}
	st, err := r.c.GetStatus(c, &pb.GetStatusRequest{})
	if err != nil || st.Notices != 2 || st.Line != "live" {
		t.Fatal(st, err)
	}
}

func TestOriginalThatWasNotKept(t *testing.T) {
	r := newRig(t, nil)
	c := ctx10(t)
	_, err := r.db.Save(c, []store.Incoming{{Topic: "t", Raw: make([]byte, 1_000_000), Notice: notice.Notice{Title: "MS1", Test: true, HasSkymap: true}}}, time.Now().Add(-store.KeepTestMaps-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.db.DropTestMaps(c, time.Now().Add(-store.KeepTestMaps)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.c.GetNotice(c, &pb.GetNoticeRequest{Seq: 1, Raw: true}); status.Code(err) != codes.NotFound || !strings.Contains(err.Error(), "7 days") {
		t.Errorf("the original: %v", err)
	}
	if g, err := r.c.GetNotice(c, &pb.GetNoticeRequest{Seq: 1}); err != nil || g.Notice.Title != "MS1" {
		t.Errorf("the alert: %v, %v", g, err)
	}
}

func TestEveryKindOfStreamIsCounted(t *testing.T) {
	r := newRig(t, func(s *Server) { s.Proxy = true })
	refused := 0
	for range 31 {
		w, err := healthpb.NewHealthClient(r.cc).Watch(metadata.AppendToOutgoingContext(t.Context(), "x-forwarded-for", "203.0.113.4"), &healthpb.HealthCheckRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Recv(); status.Code(err) == codes.ResourceExhausted {
			refused++
		}
	}
	if refused != 1 {
		t.Errorf("%d of 31 health streams were refused, want 1", refused)
	}
}

func TestLimitPerAddress(t *testing.T) {
	r := newRig(t, func(s *Server) { s.Proxy = true })
	ask := func(address string) error {
		_, err := r.c.ListNotices(metadata.AppendToOutgoingContext(t.Context(), "x-forwarded-for", address), &pb.ListNoticesRequest{})
		return err
	}
	n := 0
	for ; n < 1000 && ask("203.0.113.1") == nil; n++ {
	}
	if err := ask("203.0.113.1"); n < 100 || n > 130 || status.Code(err) != codes.ResourceExhausted {
		t.Error(n, err)
	}
	if err := ask("203.0.113.2"); err != nil {
		t.Error("another address pays for it:", err)
	}
	var open []pb.RelayService_WatchClient
	for range 31 {
		w, err := r.c.Watch(metadata.AppendToOutgoingContext(t.Context(), "x-forwarded-for", "203.0.113.3"), &pb.WatchRequest{})
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, w)
	}
	full := 0
	for _, w := range open {
		if _, err := w.Recv(); status.Code(err) == codes.ResourceExhausted {
			full++
		}
	}
	if full != 1 {
		t.Errorf("%d of 31 streams were refused, want 1", full)
	}
}
