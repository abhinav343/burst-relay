package lab

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"time"

	"github.com/abhinav343/burst-relay/internal/e2e"
	"github.com/abhinav343/burst-relay/internal/sim"
	"github.com/abhinav343/burst-relay/notice"
)

// Setting is one version of the experiment.
type Setting struct {
	Name     string        `json:"name"`
	Work     time.Duration `json:"-"`
	Timer    time.Duration `json:"-"`
	Every    time.Duration `json:"-"` // average time between alerts
	Up       time.Duration `json:"-"` // average time between crashes
	Down     time.Duration `json:"-"` // average time a program stays down
	Crashes  int           `json:"crashes"`
	WorkMS   int64         `json:"work_ms"`
	TimerMS  int64         `json:"commit_timer_ms"`
	EveryMS  int64         `json:"alert_every_ms"`
	UpMS     int64         `json:"up_ms"`
	DownMS   int64         `json:"down_ms"`
	ScaledBy int           `json:"times_shortened"`
}

// Settings are the two in the test plan.
func Settings() []Setting {
	l := []Setting{
		{Name: "quick work", Work: 30 * time.Millisecond, Timer: 5 * time.Second, Every: 200 * time.Millisecond, Up: 8 * time.Second, Down: time.Second, Crashes: 6, ScaledBy: 1},
		{Name: "slow work", Work: 800 * time.Millisecond, Timer: 500 * time.Millisecond, Every: 1100 * time.Millisecond, Up: 4 * time.Second, Down: 500 * time.Millisecond, Crashes: 12, ScaledBy: 10},
	}
	for i := range l {
		s := &l[i]
		s.WorkMS, s.TimerMS, s.EveryMS, s.UpMS, s.DownMS = s.Work.Milliseconds(), s.Timer.Milliseconds(), s.Every.Milliseconds(), s.Up.Milliseconds(), s.Down.Milliseconds()
	}
	return l
}

// Count is what one way of reading did in one run.
type Count struct {
	Way  string `json:"way"`
	Sent int    `json:"sent"`
	Lost int    `json:"lost"`
	// Where the lost ones were sent: while the programs were down, in the first
	// moments after they were started again, or while they ran.
	LostDown     int `json:"lost_sent_while_down"`
	LostStarting int `json:"lost_sent_while_starting"`
	LostUp       int `json:"lost_sent_while_up"`
	Repeated     int `json:"repeated"`
	// RepeatedByID is what is left after a receiver drops repeated webhook-ids.
	RepeatedByID int `json:"repeated_after_dropping_ids"`
}

// Run is one run of one setting.
type Run struct {
	Setting string  `json:"setting"`
	Seed    uint64  `json:"seed"`
	Crashes int     `json:"crashes"`
	Down    int     `json:"sent_while_down"`
	Start   int     `json:"sent_while_starting"`
	Counts  []Count `json:"counts"`
}

// Programs says where the compiled programs are.
type Programs struct{ Lab, Relay string }

// Crash runs one setting once.
func Crash(ctx context.Context, s Setting, seed uint64, pr Programs, dbURL, dir string) (Run, error) {
	out := Run{Setting: s.Name, Seed: seed, Crashes: s.Crashes}
	bk, err := sim.Start(sim.Options{Topics: []string{e2e.Topic, notice.HeartbeatTopic}})
	if err != nil {
		return out, err
	}
	defer bk.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go bk.Beat(ctx, time.Second)

	recv := map[string]*e2e.Receiver{}
	procs := map[string]*e2e.Proc{}
	defer func() {
		for _, p := range procs {
			p.Kill()
		}
		for _, r := range recv {
			r.Close()
		}
	}()
	for _, w := range Ways {
		recv[w] = e2e.NewReceiver(0)
		if w == BurstRelay {
			// For the relay the work happens at the receiver, before it answers.
			recv[w].Delay = s.Work
			rel := e2e.NewRelay(pr.Relay, dbURL, bk, e2e.Topic+","+notice.HeartbeatTopic, filepath.Join(dir, w+".log"))
			if err := rel.Start(); err != nil {
				return out, err
			}
			procs[w] = &rel.Proc
			if err := rel.Up(20 * time.Second); err != nil {
				return out, err
			}
			if err := rel.Subscribe(recv[w].URL, `{}`); err != nil {
				return out, err
			}
			continue
		}
		procs[w] = &e2e.Proc{Path: pr.Lab, Log: filepath.Join(dir, w+".log"), Args: []string{"reader", "-way", w, "-broker", bk.Broker,
			"-topic", e2e.Topic, "-group", w, "-to", recv[w].URL, "-work", s.Work.String(), "-timer", s.Timer.String()}}
		if err := procs[w].Start(); err != nil {
			return out, err
		}
	}

	// Wait until every program really reads, so that a slow first start is not
	// counted as a loss. These first alerts are left out of the counts.
	warm := 0
	for ready := false; !ready; {
		if warm++; warm > 200 {
			return out, fmt.Errorf("not every program started reading")
		}
		if err := bk.Publish(ctx, e2e.Topic, e2e.Alert(1e6+warm)); err != nil {
			return out, err
		}
		time.Sleep(max(100*time.Millisecond, s.Work+50*time.Millisecond))
		ready = true
		for _, w := range Ways {
			ready = ready && recv[w].Tally().Events > 0
		}
	}
	time.Sleep(2 * s.Work)

	r := rand.New(rand.NewPCG(seed, 99))
	about := func(d time.Duration) time.Duration { return time.Duration(float64(d) * (0.5 + r.Float64())) }
	type phase int
	const (
		up phase = iota
		isDown
		starting
	)
	var (
		mu   sync.Mutex
		all  []phase
		now  phase
		stop = make(chan struct{})
		done = make(chan error, 1)
	)
	set := func(p phase) { mu.Lock(); now = p; mu.Unlock() }
	gap := rand.New(rand.NewPCG(seed, 7))
	go func() {
		for {
			mu.Lock()
			all = append(all, now)
			i := len(all) - 1
			mu.Unlock()
			if err := bk.Publish(ctx, e2e.Topic, e2e.Alert(i)); err != nil {
				done <- err
				return
			}
			select {
			case <-stop:
				done <- nil
				return
			case <-time.After(time.Duration(float64(s.Every) * (0.5 + gap.Float64()))):
			}
		}
	}()
	for range s.Crashes {
		time.Sleep(about(s.Up))
		set(isDown)
		var wg sync.WaitGroup
		for _, p := range procs {
			wg.Add(1)
			go func() { defer wg.Done(); p.Kill() }()
		}
		wg.Wait()
		time.Sleep(about(s.Down))
		for _, w := range Ways {
			if err := procs[w].Start(); err != nil {
				return out, err
			}
		}
		set(starting)
		time.Sleep(700 * time.Millisecond)
		set(up)
	}
	time.Sleep(about(s.Up))
	close(stop)
	if err := <-done; err != nil {
		return out, err
	}

	// Let everyone finish: stop when nothing new has come for a while.
	last, since := -1, time.Now()
	for time.Since(since) < 4*time.Second+3*s.Work {
		n := 0
		for _, v := range recv {
			n += v.Tally().Calls
		}
		if n != last {
			last, since = n, time.Now()
		}
		time.Sleep(50 * time.Millisecond)
	}

	for _, x := range all {
		switch x {
		case isDown:
			out.Down++
		case starting:
			out.Start++
		}
	}
	for _, w := range Ways {
		c := Count{Way: w, Sent: len(all)}
		calls, ids := map[string]int{}, map[string]map[string]bool{}
		for _, g := range recv[w].Got() {
			calls[g.Event]++
			if ids[g.Event] == nil {
				ids[g.Event] = map[string]bool{}
			}
			ids[g.Event][g.ID] = true
		}
		for i, x := range all {
			ev := fmt.Sprintf("swift:%d", i)
			switch n := calls[ev]; {
			case n == 0:
				c.Lost++
				switch x {
				case isDown:
					c.LostDown++
				case starting:
					c.LostStarting++
				default:
					c.LostUp++
				}
			default:
				c.Repeated += n - 1
				c.RepeatedByID += len(ids[ev]) - 1
			}
		}
		out.Counts = append(out.Counts, c)
	}
	return out, nil
}
