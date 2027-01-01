// Burstctl talks to a running Burst Relay.
//
//	burstctl watch                      follow new alerts
//	burstctl watch -state seen.txt      follow, and carry on there next time
//	burstctl list -q "GRB 2612"         search
//	burstctl show 42                    one alert, as NASA sent it
//	burstctl status
//	burstctl sub add -name dome -url https://example.com/hook -filter filter.json
//	burstctl sub list | check ID | history ID | test ID | pause ID | resume ID | delete ID
//	burstctl again DELIVERY-ID          send a finished delivery once more
//
// For sub and again, set BURST_KEY to an API key that you made on the relay's
// page. If the relay is your own, set BURST_TOKEN to its token instead.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/abhinav343/burst-relay/internal/filter"
	"github.com/abhinav343/burst-relay/internal/pb"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

var (
	grpcAddr = flag.String("grpc", env("BURST_GRPC", "127.0.0.1:9088"), "gRPC address")
	httpAddr = flag.String("http", env("BURST_URL", "http://127.0.0.1:8088"), "HTTP address")
	useTLS   = flag.Bool("tls", false, "use TLS for gRPC")
)

func main() {
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: burstctl [-grpc host:port] [-http url] watch | list | show | status | sub | again")
		flag.PrintDefaults()
	}
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	var err error
	switch cmd, rest := args[0], args[1:]; cmd {
	case "watch":
		err = watch(ctx, rest)
	case "list":
		err = list(ctx, rest)
	case "show":
		err = show(ctx, rest)
	case "status":
		err = stat(ctx)
	case "sub":
		err = sub(ctx, rest)
	case "again":
		if len(rest) != 1 {
			err = errors.New("usage: burstctl again DELIVERY-ID")
			break
		}
		err = call(ctx, "POST", "/v1/deliveries/"+url.PathEscape(rest[0])+"/again", nil, os.Stdout)
	default:
		err = fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "burstctl:", err)
		os.Exit(1)
	}
}

func dial() (pb.RelayServiceClient, func(), error) {
	creds := insecure.NewCredentials()
	if *useTLS {
		creds = credentials.NewTLS(nil)
	}
	cc, err := grpc.NewClient(*grpcAddr, grpc.WithTransportCredentials(creds), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20)))
	if err != nil {
		return nil, nil, err
	}
	return pb.NewRelayServiceClient(cc), func() { cc.Close() }, nil
}

func line(n *pb.Notice, followed bool) string {
	when := n.ReceivedAt.AsTime()
	if n.TriggerTime != nil {
		when = n.TriggerTime.AsTime()
	}
	where := "no position"
	if n.Ra != nil && n.Dec != nil {
		where = fmt.Sprintf("ra %.3f dec %+.3f", *n.Ra, *n.Dec)
		if n.ErrorDeg != nil {
			where += fmt.Sprintf(" ± %.3g°", *n.ErrorDeg)
		}
	}
	extra := ""
	if n.Test {
		extra += "  [test]"
	}
	if followed {
		extra += "  [follows an earlier alert]"
	}
	if n.ParseError != "" {
		extra += "  [not fully read: " + n.ParseError + "]"
	}
	return fmt.Sprintf("%6d  %s  %-10s  %s  %s%s", n.Seq, when.UTC().Format("2006-01-02 15:04:05"), n.AlertType, n.Title, where, extra)
}

func readFilter(path string) (*pb.Filter, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f := &pb.Filter{}
	if err := protojson.Unmarshal(b, f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

func watch(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	after := fs.Int64("after", -1, "start after this number; without it only new alerts are shown")
	state := fs.String("state", "", "file that remembers the last number")
	asJSON := fs.Bool("json", false, "print one JSON object per line")
	filterFile := fs.String("filter", "", "file with a filter in JSON")
	fs.Parse(args)
	req := &pb.WatchRequest{AfterSeq: max(*after, 0), OnlyNew: *after < 0}
	if *filterFile != "" {
		f, err := readFilter(*filterFile)
		if err != nil {
			return err
		}
		req.Filter = f
	}
	if *state != "" {
		b, err := os.ReadFile(*state)
		if err == nil {
			n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
			if err != nil {
				return fmt.Errorf("%s does not hold a number", *state)
			}
			req.AfterSeq, req.OnlyNew = n, false
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	c, done, err := dial()
	if err != nil {
		return err
	}
	defer done()
	wait := time.Second
	for {
		err := follow(ctx, c, req, func(m *pb.WatchResponse) error {
			wait = time.Second
			if m.Notice != nil {
				if *asJSON {
					fmt.Println(protojson.MarshalOptions{UseProtoNames: true}.Format(m.Notice))
				} else {
					fmt.Println(line(m.Notice, m.Followed))
				}
			}
			// Remember a number only after the alert has been printed.
			req.AfterSeq, req.OnlyNew = m.Seq, false
			if *state != "" {
				return save(*state, m.Seq)
			}
			return nil
		})
		if ctx.Err() != nil {
			return nil
		}
		if code := status.Code(err); code == codes.InvalidArgument || code == codes.Unknown {
			return err
		}
		fmt.Fprintf(os.Stderr, "burstctl: %s; trying again in %s\n", status.Convert(err).Message(), wait)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		wait = min(wait*2, 30*time.Second)
	}
}

func follow(ctx context.Context, c pb.RelayServiceClient, req *pb.WatchRequest, f func(*pb.WatchResponse) error) error {
	s, err := c.Watch(ctx, req)
	if err != nil {
		return err
	}
	for {
		m, err := s.Recv()
		if err != nil {
			return err
		}
		if err := f(m); err != nil {
			return err
		}
	}
}

// save replaces the file in one step, so a crash cannot leave half a number.
func save(path string, seq int64) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".burstctl-*")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, seq)
	if err = errors.Join(err, f.Sync(), f.Close()); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}

func list(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	q := &pb.ListNoticesRequest{}
	fs.StringVar(&q.Text, "q", "", "part of the title or event")
	fs.StringVar(&q.EventKey, "event", "", "every alert about one event")
	fs.StringVar(&q.Mission, "mission", "", "mission")
	fs.StringVar(&q.Kind, "kind", "", "kind")
	fs.BoolVar(&q.HideTests, "no-tests", false, "leave out tests")
	limit := fs.Int("limit", 20, "how many")
	fs.Parse(args)
	q.Limit = int32(min(*limit, 500))
	c, done, err := dial()
	if err != nil {
		return err
	}
	defer done()
	r, err := c.ListNotices(ctx, q)
	if err != nil {
		return errors.New(status.Convert(err).Message())
	}
	for i := len(r.Notices) - 1; i >= 0; i-- {
		fmt.Println(line(r.Notices[i], false))
	}
	return nil
}

func show(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: burstctl show NUMBER")
	}
	seq, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return errors.New("the number must be a whole number")
	}
	c, done, err := dial()
	if err != nil {
		return err
	}
	defer done()
	r, err := c.GetNotice(ctx, &pb.GetNoticeRequest{Seq: seq, Raw: true})
	if err != nil {
		return errors.New(status.Convert(err).Message())
	}
	fmt.Fprintln(os.Stderr, line(r.Notice, false))
	os.Stdout.Write(r.Raw)
	fmt.Println()
	return nil
}

func stat(ctx context.Context) error {
	c, done, err := dial()
	if err != nil {
		return err
	}
	defer done()
	r, err := c.GetStatus(ctx, &pb.GetStatusRequest{})
	if err != nil {
		return errors.New(status.Convert(err).Message())
	}
	beat := "never"
	if r.LastHeartbeat != nil {
		beat = time.Since(r.LastHeartbeat.AsTime()).Round(time.Second).String() + " ago"
	}
	fmt.Printf("line to GCN: %s (last heartbeat %s)\nalerts stored: %d\ndeliveries waiting: %d\n", r.Line, beat, r.Notices, r.DeliveriesWaiting)
	return nil
}

func sub(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: burstctl sub add | list | check | history | test | pause | resume | delete")
	}
	cmd, rest := args[0], args[1:]
	const base = "/v1/subscriptions"
	switch cmd {
	case "list":
		return call(ctx, "GET", base, nil, os.Stdout)
	case "add":
		fs := flag.NewFlagSet("add", flag.ExitOnError)
		name := fs.String("name", "", "a name for you")
		to := fs.String("url", "", "where to send alerts")
		file := fs.String("filter", "", "file with a filter in JSON")
		fs.Parse(rest)
		body := map[string]any{"name": *name, "url": *to}
		if *file != "" {
			b, err := os.ReadFile(*file)
			if err != nil {
				return err
			}
			var f filter.Filter
			d := json.NewDecoder(bytes.NewReader(b))
			d.DisallowUnknownFields()
			if err := d.Decode(&f); err != nil {
				return fmt.Errorf("%s: %w", *file, err)
			}
			body["filter"] = f
		}
		return call(ctx, "POST", base, body, os.Stdout)
	}
	if len(rest) != 1 {
		return fmt.Errorf("usage: burstctl sub %s ID", cmd)
	}
	path := base + "/" + url.PathEscape(rest[0])
	switch cmd {
	case "history":
		return call(ctx, "GET", path+"/deliveries", nil, os.Stdout)
	case "check", "test":
		at := map[string]string{"check": "/confirm", "test": "/test"}[cmd]
		return call(ctx, "POST", path+at, nil, os.Stdout)
	case "pause", "resume":
		return call(ctx, "PATCH", path, map[string]any{"active": cmd == "resume"}, os.Stdout)
	case "delete":
		return call(ctx, "DELETE", path, nil, os.Stdout)
	}
	return fmt.Errorf("unknown command %q", "sub "+cmd)
}

// token is what the relay wants to see. An API key is first changed into a
// pass, which is good for ten minutes.
func token(ctx context.Context) (string, error) {
	key := os.Getenv("BURST_KEY")
	if key == "" {
		if t := os.Getenv("BURST_TOKEN"); t != "" {
			return t, nil
		}
		return "", errors.New("set BURST_KEY or BURST_TOKEN first")
	}
	b, err := ask(ctx, "POST", "/account/keys/token", key, nil)
	if err != nil {
		return "", fmt.Errorf("BURST_KEY: %w", err)
	}
	var pass struct{ Token string }
	if json.Unmarshal(b, &pass); pass.Token == "" {
		return "", errors.New("BURST_KEY: this relay has no accounts")
	}
	return pass.Token, nil
}

func ask(ctx context.Context, method, path, token string, body any) ([]byte, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(*httpAddr, "/")+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode > 299 {
		var e struct{ Error string }
		json.Unmarshal(b, &e)
		return nil, fmt.Errorf("%s: %s", resp.Status, e.Error)
	}
	return b, nil
}

func call(ctx context.Context, method, path string, body any, out io.Writer) error {
	t, err := token(ctx)
	if err != nil {
		return err
	}
	b, err := ask(ctx, method, path, t, body)
	if err != nil {
		return err
	}
	if len(b) == 0 {
		fmt.Fprintln(out, "done")
		return nil
	}
	var pretty bytes.Buffer
	if json.Indent(&pretty, b, "", "  ") != nil {
		pretty.Write(b)
	}
	_, err = pretty.WriteTo(out)
	return err
}
