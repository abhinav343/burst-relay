// Package examples holds receivers to start from. This runs them.
package examples

import (
	"bufio"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/deliver"
	"github.com/abhinav343/burst-relay/internal/store"
)

const secret = "whsec_c2VjcmV0IGZvciB0aGUgdGVzdA=="

func TestReceivers(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "receiver")
	if out, err := exec.Command("go", "build", "-o", bin, "./receiver").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for name, run := range map[string][]string{"Go": {bin}, "Python": {"python3", "receiver.py"}} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(run[0], run[1:]...)
			cmd.Env = append(os.Environ(), "SECRET="+secret, "PORT=0")
			cmd.Stderr = io.Discard
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { cmd.Process.Kill(); cmd.Wait() }()
			said := make(chan string, 9)
			go func() {
				for s := bufio.NewScanner(out); s.Scan(); {
					said <- s.Text()
				}
			}()
			line := func() string {
				select {
				case l := <-said:
					return l
				case <-time.After(10 * time.Second):
					t.Fatal("it says nothing")
					return ""
				}
			}
			port, ok := strings.CutPrefix(line(), "listening on port ")
			if !ok {
				t.Fatal("it did not start")
			}
			sub := store.Subscription{ID: "sub_1", URL: "http://127.0.0.1:" + port, Secret: secret}
			d := &deliver.Deliverer{Log: slog.New(slog.DiscardHandler), AllowPrivate: true}
			if err := d.Challenge(t.Context(), sub); err != nil {
				t.Error(err)
			}
			other := sub
			other.Secret = "whsec_b3RoZXI="
			if err := d.Challenge(t.Context(), other); err == nil || !strings.Contains(err.Error(), "401") {
				t.Error("it answered someone who does not know the secret:", err)
			}
			call := func(id, title string, at time.Time) int {
				body := `{"type":"notice","notice":{"title":"` + title + `"}}`
				req, _ := http.NewRequest("POST", sub.URL, strings.NewReader(body))
				req.Header.Set("webhook-id", id)
				req.Header.Set("webhook-timestamp", strconv.FormatInt(at.Unix(), 10))
				req.Header.Set("webhook-signature", deliver.Sign(secret, id, at, []byte(body)))
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				return resp.StatusCode
			}
			now := time.Now()
			if a, b, c, old := call("1", "first", now), call("1", "first", now), call("2", "second", now), call("3", "old", now.Add(-time.Hour)); a != 200 || b != 200 || c != 200 || old != 401 {
				t.Error("it answered", a, b, c, old)
			}
			if a, b := line(), line(); a != "first" || b != "second" {
				t.Errorf("it dealt with %q and %q", a, b)
			}
		})
	}
}
