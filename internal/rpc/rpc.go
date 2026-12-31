// Package rpc serves alerts over gRPC.
package rpc

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/ingest"
	"github.com/abhinav343/burst-relay/internal/pb"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/watch"
)

// Server answers gRPC calls.
type Server struct {
	pb.UnimplementedRelayServiceServer
	Store   *store.Store
	Hub     *watch.Hub
	Line    func() ingest.Status
	Log     *slog.Logger
	Version string
	Idle    time.Duration // how often an idle stream says it is alive; default 15 s
	Max     int           // streams at once; default 200

	slots chan struct{}
	stop  chan struct{}
}

// New sets up a gRPC server with health checks and reflection. Call stop
// before GracefulStop, or open streams would keep it waiting for ever.
func New(s *Server) (g *grpc.Server, stop func()) {
	if s.Idle == 0 {
		s.Idle = 15 * time.Second
	}
	if s.Max == 0 {
		s.Max = 200
	}
	s.slots, s.stop = make(chan struct{}, s.Max), make(chan struct{})
	g = grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.MaxRecvMsgSize(1<<20),
	)
	pb.RegisterRelayServiceServer(g, s)
	h := health.NewServer()
	h.SetServingStatus(pb.RelayService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(g, h)
	reflection.Register(g)
	return g, func() { h.Shutdown(); close(s.stop) }
}

func stamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// Notice turns a stored alert into its gRPC form.
func Notice(n *store.Stored) *pb.Notice {
	return &pb.Notice{
		Seq: n.Seq, Source: n.Source, Topic: n.Topic, Format: n.Format, Mission: n.Mission, Instrument: n.Instrument,
		Kind: n.Kind, EventKey: n.EventKey, EventName: n.EventName, AlertType: n.AlertType, Test: n.Test, NotABurst: n.NotABurst,
		Title: n.Title, TriggerTime: stamp(n.TriggerTime), AlertTime: stamp(n.AlertTime), ReceivedAt: timestamppb.New(n.ReceivedAt),
		Ra: n.RA, Dec: n.Dec, ErrorDeg: n.ErrorDeg, Containment: n.Containment, FarHz: n.FAR,
		HasSkymap: n.HasSkymap, SkymapUrl: n.SkymapURL, ParseError: n.ParseError,
	}
}

func toFilter(f *pb.Filter) (filter.Filter, error) {
	if f == nil {
		return filter.Filter{}, nil
	}
	out := filter.Filter{Missions: f.Missions, Kinds: f.Kinds, AlertTypes: f.AlertTypes, IncludeTests: f.IncludeTests,
		MaxErrorDeg: f.MaxErrorDeg, MaxFARHz: f.MaxFarHz, MaxAgeSeconds: f.MaxAgeSeconds}
	if c := f.Near; c != nil {
		out.Near = &filter.Circle{RA: c.Ra, Dec: c.Dec, RadiusDeg: c.RadiusDeg}
	}
	if s := f.Visible; s != nil {
		out.Visible = &filter.Site{Lat: s.Lat, Lon: s.Lon, MinAltDeg: s.MinAltDeg, MaxSunDeg: s.MaxSunDeg, WithinHours: s.WithinHours}
	}
	if err := out.Validate(); err != nil {
		return out, status.Error(codes.InvalidArgument, err.Error())
	}
	return out, nil
}

// fail hides database details from callers and writes them in the log.
func (s *Server) fail(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, "no such alert")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	if store.IsBadValue(err) {
		return status.Error(codes.InvalidArgument, "the request has a character that cannot be used")
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	s.Log.Error("gRPC", "error", err)
	return status.Error(codes.Unavailable, "the relay cannot reach its database; try again with the last seq you had")
}

// Watch implements the stream.
func (s *Server) Watch(req *pb.WatchRequest, out grpc.ServerStreamingServer[pb.WatchResponse]) error {
	f, err := toFilter(req.Filter)
	if err != nil {
		return err
	}
	if req.AfterSeq < 0 {
		return status.Error(codes.InvalidArgument, "after_seq must not be negative")
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return status.Error(codes.ResourceExhausted, "too many open streams")
	}
	ctx, cancel := context.WithCancelCause(out.Context())
	defer cancel(nil)
	closing := status.Error(codes.Unavailable, "the relay is shutting down; connect again with the last seq you had")
	go func() {
		select {
		case <-s.stop:
			cancel(closing)
		case <-ctx.Done():
		}
	}()
	after := req.AfterSeq
	if req.OnlyNew {
		if after, err = s.Store.LastSeq(ctx); err != nil {
			return s.fail(err)
		}
	}
	err = watch.Follow(ctx, s.Store, s.Hub, after, f, s.Idle, func(i watch.Item) error {
		m := &pb.WatchResponse{Seq: i.Seq, Followed: i.Followed, Line: string(s.Line().Line)}
		if i.Notice != nil {
			m.Notice = Notice(i.Notice)
		}
		return out.Send(m)
	})
	if context.Cause(ctx) == closing {
		return closing
	}
	return s.fail(err)
}

// ListNotices implements the search.
func (s *Server) ListNotices(ctx context.Context, r *pb.ListNoticesRequest) (*pb.ListNoticesResponse, error) {
	l, err := s.Store.Notices(ctx, store.Query{Before: r.BeforeSeq, EventKey: r.EventKey, Mission: r.Mission, Kind: r.Kind,
		Text: r.Text, HideTests: r.HideTests, Limit: int(r.Limit)})
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.ListNoticesResponse{}
	for i := range l {
		out.Notices = append(out.Notices, Notice(&l[i]))
	}
	return out, nil
}

// GetNotice gets one alert.
func (s *Server) GetNotice(ctx context.Context, r *pb.GetNoticeRequest) (*pb.GetNoticeResponse, error) {
	if r.Seq <= 0 || r.Seq == math.MaxInt64 {
		return nil, status.Error(codes.InvalidArgument, "seq must be above zero")
	}
	n, err := s.Store.Notice(ctx, r.Seq)
	if err != nil {
		return nil, s.fail(err)
	}
	out := &pb.GetNoticeResponse{Notice: Notice(&n)}
	if r.Raw {
		if out.Raw, _, err = s.Store.Raw(ctx, r.Seq); err != nil {
			return nil, s.fail(err)
		}
	}
	return out, nil
}

// GetStatus says how things are.
func (s *Server) GetStatus(ctx context.Context, _ *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	c, err := s.Store.Count(ctx, time.Now().UTC())
	if err != nil {
		return nil, s.fail(err)
	}
	l := s.Line()
	return &pb.GetStatusResponse{Line: string(l.Line), LastHeartbeat: stamp(l.LastHeartbeat), Notices: c.Notices, DeliveriesWaiting: c.Waiting, Version: s.Version}, nil
}
