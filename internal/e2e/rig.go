// Package e2e runs the real program against a stand-in for GCN and kills it.
// The crash tests and the crash experiment both use it.
package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/abhinav343/burst-relay/internal/deliver"
	"github.com/abhinav343/burst-relay/internal/sim"
)

// Topic is the one the crash tests use.
const Topic = "gcn.notices.swift.bat.guano"

// Alert makes a small alert that carries a number.
func Alert(i int) []byte {
	return fmt.Appendf(nil, `{"mission":"Swift","instrument":"BAT-GUANO","id":["%d"],"alert_type":"initial"}`, i)
}

// Build compiles a command and returns where the program is.
func Build(dir, pkg string, tags ...string) (string, error) {
	out := filepath.Join(dir, filepath.Base(pkg))
	if runtime.GOOS == "windows" {
		out += ".exe"
	}
	cmd := exec.Command("go", "build", "-tags", strings.Join(tags, ","), "-o", out, pkg)
	b, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("build %s: %w\n%s", pkg, err, b)
	}
	return out, nil
}

var ports struct {
	sync.Mutex
	given map[int]bool
}

// FreePort finds a port nobody uses right now and does not give it out again.
// It stays below the ports that the system hands to whoever asks for any, or
// another test could get this one before the relay takes it.
func FreePort() int {
	ports.Lock()
	defer ports.Unlock()
	for range 1000 {
		p := 20000 + mrand.IntN(12000)
		if ports.given[p] {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if err != nil {
			continue
		}
		l.Close()
		if ports.given == nil {
			ports.given = map[int]bool{}
		}
		ports.given[p] = true
		return p
	}
	panic("no free port")
}

// Got is one call a receiver got.
type Got struct {
	Event string
	Type  string
	ID    string // webhook-id
	At    time.Time
}

// Receiver writes down every call.
type Receiver struct {
	*httptest.Server
	Delay time.Duration // before it answers
	mu    sync.Mutex
	got   []Got
}

// NewReceiver starts one. Callers can post a webhook payload, or a bare
// {"event": "..."}.
func NewReceiver(delay time.Duration) *Receiver {
	r := &Receiver{Delay: delay}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		var p struct {
			deliver.Payload
			Event string `json:"event"`
		}
		if err := json.NewDecoder(q.Body).Decode(&p); err != nil {
			w.WriteHeader(400)
			return
		}
		g := Got{Event: p.Event, ID: q.Header.Get("webhook-id"), At: time.Now()}
		if g.Event == "" {
			g.Event, g.Type = p.Notice.EventKey, p.Notice.AlertType
		}
		r.mu.Lock()
		r.got = append(r.got, g)
		r.mu.Unlock()
		time.Sleep(r.Delay)
	}))
	return r
}

// Got lists the calls so far.
func (r *Receiver) Got() []Got { r.mu.Lock(); defer r.mu.Unlock(); return append([]Got(nil), r.got...) }

// Tally counts what a receiver saw.
type Tally struct {
	Events     int // different alerts
	Calls      int
	Deliveries int // different webhook-ids
}

// Tally counts.
func (r *Receiver) Tally() Tally {
	ev, id := map[string]bool{}, map[string]bool{}
	l := r.Got()
	for _, g := range l {
		ev[g.Event], id[g.ID] = true, true
	}
	return Tally{len(ev), len(l), len(id)}
}

// Proc is a program that can be killed and started again.
type Proc struct {
	Path string
	Args []string
	Env  []string
	Log  string // file

	cmd  *exec.Cmd
	done chan struct{}
}

// Start runs the program.
func (p *Proc) Start(extra ...string) error {
	f, err := os.OpenFile(p.Log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	p.cmd = exec.Command(p.Path, p.Args...)
	p.cmd.Env = append(append(os.Environ(), p.Env...), extra...)
	p.cmd.Stdout, p.cmd.Stderr = f, f
	if err := p.cmd.Start(); err != nil {
		return err
	}
	p.done = make(chan struct{})
	go func(c *exec.Cmd, d chan struct{}) { c.Wait(); close(d) }(p.cmd, p.done)
	return nil
}

// Kill ends the program at once, with no chance to tidy up.
func (p *Proc) Kill() {
	if p.cmd != nil && p.cmd.Process != nil {
		p.cmd.Process.Kill()
		<-p.done
	}
}

// Running reports whether it has not ended.
func (p *Proc) Running() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// ExitCode is only meaningful after the program ended.
func (p *Proc) ExitCode() int { return p.cmd.ProcessState.ExitCode() }

// Relay describes one relay process.
type Relay struct {
	Proc
	URL string
}

const token = "test-token-test-token"

// NewRelay prepares, but does not start, a relay.
func NewRelay(program, dbURL string, s *sim.Sim, topics, logFile string) *Relay {
	b := make([]byte, 4)
	rand.Read(b)
	hp, gp := FreePort(), FreePort()
	return &Relay{Proc: Proc{Path: program, Args: []string{"-env", "none"}, Log: logFile, Env: []string{
		"DATABASE_URL=" + dbURL, "BURST_TOKEN=" + token, "BURST_ALLOW_PRIVATE_WEBHOOKS=yes",
		fmt.Sprintf("BURST_HTTP=127.0.0.1:%d", hp), fmt.Sprintf("BURST_GRPC=127.0.0.1:%d", gp),
		"GCN_CLIENT_ID=sim-client", "GCN_CLIENT_SECRET=sim-secret", "GCN_BROKERS=" + s.Broker, "GCN_TOKEN_URL=" + s.TokenURL, "GCN_INSECURE=yes",
		"GCN_TOPICS=" + topics, "GCN_GROUP=relay-" + hex.EncodeToString(b)}},
		URL: fmt.Sprintf("http://127.0.0.1:%d", hp)}
}

// Up waits until the relay answers.
func (r *Relay) Up(timeout time.Duration) error {
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if resp, err := http.Get(r.URL + "/healthz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK && r.Running() {
				return nil
			}
		}
		if !r.Running() {
			break
		}
	}
	b, _ := os.ReadFile(r.Log)
	return fmt.Errorf("the relay did not come up:\n%s", b)
}

// Subscribe adds a webhook.
func (r *Relay) Subscribe(url, filter string) error {
	body := fmt.Sprintf(`{"name":"test","url":%q,"filter":%s}`, url, filter)
	req, _ := http.NewRequestWithContext(context.Background(), "POST", r.URL+"/v1/subscriptions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s %s", resp.Status, b)
	}
	return nil
}

// Status reads /v1/status.
func (r *Relay) Status() (m map[string]any, err error) {
	resp, err := http.Get(r.URL + "/v1/status")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return m, json.NewDecoder(resp.Body).Decode(&m)
}
