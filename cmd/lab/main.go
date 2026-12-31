// Lab runs the crash experiment described in docs/test-plan.md.
//
//	lab crash -runs 5 -out site/results.json
//	lab load -flood 5000
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"time"

	"github.com/abhinav343/burst-relay/internal/e2e"
	"github.com/abhinav343/burst-relay/internal/lab"
	"github.com/abhinav343/burst-relay/internal/pgtest"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: lab crash | load")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var err error
	switch os.Args[1] {
	case "reader": // started by "lab crash"; not for use by hand
		fs := flag.NewFlagSet("reader", flag.ExitOnError)
		var r lab.Reader
		fs.StringVar(&r.Way, "way", "", "")
		fs.StringVar(&r.Broker, "broker", "", "")
		fs.StringVar(&r.Topic, "topic", "", "")
		fs.StringVar(&r.Group, "group", "", "")
		fs.StringVar(&r.To, "to", "", "")
		fs.DurationVar(&r.Work, "work", 0, "")
		fs.DurationVar(&r.Timer, "timer", 5*time.Second, "")
		fs.Parse(os.Args[2:])
		err = r.Run(ctx)
	case "crash":
		fs := flag.NewFlagSet("crash", flag.ExitOnError)
		runs := fs.Int("runs", 1, "runs of each setting")
		seed := fs.Uint64("seed", 1, "first seed")
		out := fs.String("out", "", "file for the results")
		atOnce := fs.Int("at-once", 2, "runs at the same time")
		fs.Parse(os.Args[2:])
		err = crash(ctx, *runs, *seed, *atOnce, *out)
	case "load":
		fs := flag.NewFlagSet("load", flag.ExitOnError)
		calm := fs.Int("calm", 200, "alerts sent one at a time")
		flood := fs.Int("flood", 5000, "alerts sent all at once")
		fs.Parse(os.Args[2:])
		err = load(ctx, *calm, *flood)
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "lab:", err)
		os.Exit(1)
	}
}

func load(ctx context.Context, calm, flood int) error {
	dir, err := os.MkdirTemp("", "burst-lab")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	relay, err := e2e.Build(dir, "github.com/abhinav343/burst-relay/cmd/burst-relay")
	if err != nil {
		return err
	}
	db, drop, err := pgtest.New(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		return err
	}
	defer drop()
	l, err := lab.Measure(ctx, lab.Programs{Relay: relay}, db, dir, calm, flood)
	if err != nil {
		return err
	}
	b, _ := json.MarshalIndent(l, "", " ")
	fmt.Println(string(b))
	return nil
}

type results struct {
	Made     string        `json:"made"`
	System   string        `json:"system"`
	Settings []lab.Setting `json:"settings"`
	Runs     []lab.Run     `json:"runs"`
}

func crash(ctx context.Context, runs int, seed uint64, atOnce int, out string) error {
	dir, err := os.MkdirTemp("", "burst-lab")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	var pr lab.Programs
	if pr.Lab, err = e2e.Build(dir, "github.com/abhinav343/burst-relay/cmd/lab"); err != nil {
		return err
	}
	if pr.Relay, err = e2e.Build(dir, "github.com/abhinav343/burst-relay/cmd/burst-relay"); err != nil {
		return err
	}
	res := results{Made: time.Now().UTC().Format(time.RFC3339), System: runtime.GOOS + "/" + runtime.GOARCH, Settings: lab.Settings()}
	type job struct {
		s    lab.Setting
		seed uint64
	}
	var jobs []job
	for i := range runs {
		for _, s := range res.Settings {
			jobs = append(jobs, job{s, seed + uint64(i)})
		}
	}
	res.Runs = make([]lab.Run, len(jobs))
	errs := make([]error, len(jobs))
	room := make(chan struct{}, atOnce)
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			room <- struct{}{}
			defer func() { <-room }()
			d, err := os.MkdirTemp(dir, "run")
			if err != nil {
				errs[i] = err
				return
			}
			db, drop, err := pgtest.New(os.Getenv("TEST_DATABASE_URL"))
			if err != nil {
				errs[i] = err
				return
			}
			defer drop()
			res.Runs[i], errs[i] = lab.Crash(ctx, j.s, j.seed, pr, db, d)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			return fmt.Errorf("%s, seed %d: %w", jobs[i].s.Name, jobs[i].seed, err)
		}
	}
	for _, r := range res.Runs {
		fmt.Printf("%s, seed %d: %d crashes, %d alerts sent while down, %d while starting\n", r.Setting, r.Seed, r.Crashes, r.Down, r.Start)
		for _, c := range r.Counts {
			fmt.Printf("  %-12s sent %3d  lost %3d (%d while down, %d while starting, %d while up)  repeated %3d (%d by id)\n", c.Way, c.Sent, c.Lost, c.LostDown, c.LostStarting, c.LostUp, c.Repeated, c.RepeatedByID)
		}
	}
	if out == "" {
		return nil
	}
	b, err := json.MarshalIndent(res, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(out, append(b, '\n'), 0o644)
}
