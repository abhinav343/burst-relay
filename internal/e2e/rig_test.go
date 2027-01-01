package e2e

import (
	"fmt"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/pgtest"
)

// A relay takes its port a moment after FreePort found it. If the system could
// give it to somebody else meanwhile, two tests would talk to each other.
func TestFreePortIsNotOneTheSystemGivesOut(t *testing.T) {
	b, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
	if err != nil {
		t.Skip(err)
	}
	var from, to int
	if _, err := fmt.Sscan(string(b), &from, &to); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for range 200 {
		p := FreePort()
		if p >= from && p <= to {
			t.Fatalf("%d is between %d and %d", p, from, to)
		}
		if seen[p] {
			t.Fatalf("%d twice", p)
		}
		seen[p] = true
	}
}

func TestUpIsNotFooledBySomebodyElse(t *testing.T) {
	t.Parallel()
	x := newSystem(t, pgtest.URL(t))
	u, _ := url.Parse(x.relay.URL)
	l, err := net.Listen("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	other := &httptest.Server{Listener: l, Config: x.recv.Config}
	other.Start()
	defer other.Close()
	x.start()
	if err := x.relay.Up(5 * time.Second); err == nil {
		t.Errorf("somebody else has the relay's address, and it counts as up; adding a receiver there: %v", x.relay.Subscribe(x.recv.URL, `{}`))
	}
}
