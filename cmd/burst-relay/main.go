// Burst-relay reads alerts from NASA's General Coordinates Network, stores
// every one of them, and passes them on by webhook, gRPC and web page.
//
//	burst-relay          run the service
//	burst-relay check    try the GCN sign-in and list which topics can be read
//	burst-relay compare  look for alerts that NASA has and our store has not
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/api"
	"github.com/abhinav343/burst-relay/internal/config"
	"github.com/abhinav343/burst-relay/internal/deliver"
	"github.com/abhinav343/burst-relay/internal/ingest"
	"github.com/abhinav343/burst-relay/internal/rpc"
	"github.com/abhinav343/burst-relay/internal/store"
	"github.com/abhinav343/burst-relay/internal/trace"
	"github.com/abhinav343/burst-relay/internal/watch"
	"github.com/abhinav343/burst-relay/internal/web"
	"github.com/abhinav343/burst-relay/notice"
)

var built string // the Dockerfile sets this, because the image is made without the git history

func version() string {
	if built != "" {
		return built
	}
	if i, ok := debug.ReadBuildInfo(); ok {
		for _, s := range i.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 7 {
				return s.Value[:7]
			}
		}
	}
	return "dev"
}

func main() {
	file := flag.String("env", ".env", "file with NAME=value settings")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := config.LoadFile(*file); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	cfg, err := config.FromEnv()
	if err != nil && flag.Arg(0) != "check" {
		fmt.Fprintf(os.Stderr, "These settings need attention:\n%v\n", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch flag.Arg(0) {
	case "":
		err = run(ctx, cfg, log)
	case "check":
		err = check(ctx, cfg)
	case "compare":
		code := compare(ctx, cfg, flag.Args()[1:])
		stop()
		os.Exit(code)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", flag.Arg(0))
		os.Exit(2)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "stopped:", err)
		os.Exit(1)
	}
}

// name tells relays apart. The address is part of it because two relays on one
// computer cannot share it.
func name(cfg config.Config) string {
	host, _ := os.Hostname()
	return host + "/" + cfg.HTTPAddr
}

// source is the name that alerts from this broker are stored under.
func source(cfg config.Config) string {
	if len(cfg.Brokers) > 0 {
		return "sim"
	}
	return cfg.Domain
}

// client leaves the heartbeat out of the topics that relays share, because each
// of them reads it by itself.
func client(cfg config.Config) gcn.Config {
	topics := cfg.Topics
	if len(topics) == 0 {
		topics = gcn.DefaultTopics
	}
	topics = slices.DeleteFunc(slices.Clone(topics), notice.IsHeartbeat)
	return gcn.Config{Instance: name(cfg), ClientID: cfg.ClientID, ClientSecret: cfg.ClientSecret, Group: cfg.Group, Topics: topics, Domain: cfg.Domain,
		OnlyNew: cfg.OnlyNew, Brokers: cfg.Brokers, TokenURL: cfg.TokenURL, Insecure: cfg.Insecure}
}

func check(ctx context.Context, cfg config.Config) error {
	cc := client(cfg)
	cc.Group += "-check" // do not disturb a relay that is running
	c, err := gcn.New(cc)
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if err := c.Ping(ctx); err != nil {
		return err
	}
	where := cfg.Domain
	if len(cfg.Brokers) > 0 {
		where = strings.Join(cfg.Brokers, ", ")
	}
	fmt.Println("Signed in to", where)
	topics := cfg.Topics
	if len(topics) == 0 {
		topics = gcn.DefaultTopics
	}
	res, err := c.Check(ctx, topics)
	if err != nil {
		return err
	}
	for _, t := range topics {
		switch err := res[t]; {
		case err == nil:
			fmt.Println("  yes      ", t)
		case errors.Is(err, kerr.UnknownTopicOrPartition):
			fmt.Println("  not there", t, "(NASA does not have this topic at the moment)")
		default:
			fmt.Println("  problem  ", t, err)
		}
	}
	return nil
}

func run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	if stop, err := trace.Start(ctx, version(), log); err != nil {
		log.Warn("no traces", "error", err) // no reason to keep alerts waiting
	} else {
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			stop(sctx)
		}()
	}
	octx, cancel := context.WithTimeout(ctx, 30*time.Second)
	db, err := store.Open(octx, cfg.DatabaseURL)
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()

	// Take the address first. While we hold it, no other relay of our name is
	// running, so whatever that name was still sending was ours.
	hl, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	defer hl.Close()
	gl, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return err
	}
	defer gl.Close()
	if n, err := db.TakeBack(ctx, name(cfg)); err != nil {
		return err
	} else if n > 0 {
		log.Info("picking up deliveries that were cut off", "count", n)
	}

	hub := &watch.Hub{}
	dl := &deliver.Deliverer{Store: db, Log: log, Name: name(cfg), AllowPrivate: cfg.AllowPrivate}
	line := func() ingest.Status { return ingest.Status{Line: ingest.Off} }

	// Everything below stops when one part fails or the program is told to.
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var wg sync.WaitGroup
	part := func(name string, f func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f(); err != nil && ctx.Err() == nil {
				stop(fmt.Errorf("%s: %w", name, err))
			}
		}()
	}

	part("announcements", func() error { return hub.Run(ctx, db, log) })
	part("webhooks", func() error {
		news, leave := hub.Join()
		defer leave()
		return dl.Run(ctx, news)
	})
	part("clean-up", func() error { db.KeepClean(ctx, time.Hour, log); return nil })
	from := ""
	if cfg.ClientID != "" {
		from = source(cfg)
		in := &ingest.Ingester{Source: from, SilentAfter: cfg.SilentAfter, ReopenAfter: 2 * cfg.SilentAfter, Store: db, Log: log, Open: func() (ingest.Reader, error) { return gcn.New(client(cfg)) }}
		line = in.Status
		part("GCN", func() error { return in.Run(ctx) })
	} else {
		log.Warn("GCN_CLIENT_ID is not set: serving stored alerts only")
	}

	a := &api.Server{Store: db, Hub: hub, Deliver: dl, Line: line, Log: log, Token: cfg.Token, Accounts: cfg.Accounts, AllowPrivate: cfg.AllowPrivate, Proxy: cfg.Proxy, Version: version(), Source: from, Pages: web.Files}
	hs := &http.Server{Handler: a.Handler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute,
		BaseContext: func(net.Listener) context.Context { return ctx }} // ends live streams when we stop
	gs, closeStreams := rpc.New(&rpc.Server{Store: db, Hub: hub, Line: line, Log: log, Version: version(), Proxy: cfg.Proxy})
	part("HTTP", func() error { return hs.Serve(hl) })
	part("gRPC", func() error { return gs.Serve(gl) })
	log.Info("burst-relay is running", "page", "http://"+hl.Addr().String(), "grpc", gl.Addr().String(), "version", version())

	<-ctx.Done()
	log.Info("stopping")
	closeStreams()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() { <-sctx.Done(); gs.Stop() }()
	hs.Shutdown(sctx)
	gs.GracefulStop()
	wg.Wait()
	return context.Cause(ctx)
}
