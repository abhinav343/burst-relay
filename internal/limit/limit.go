// Package limit keeps one person from using up what is there for everybody.
package limit

import (
	"net/netip"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const forget = 10 * time.Minute

// Limiter counts requests for each name by itself. It is safe for use by many
// goroutines.
type Limiter struct {
	every rate.Limit
	burst int

	mu    sync.Mutex
	all   map[string]*one
	swept time.Time
}

type one struct {
	*rate.Limiter
	last time.Time
}

// New allows so many requests a minute, and up to burst of them at once.
func New(perMinute float64, burst int) *Limiter {
	return &Limiter{every: rate.Limit(perMinute / 60), burst: burst, all: map[string]*one{}}
}

// Allow says whether the request may go ahead, and if not, how long to wait.
// An empty name is never limited.
func (l *Limiter) Allow(name string, now time.Time) (ok bool, wait time.Duration) {
	if name == "" {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.swept) > time.Minute {
		for k, x := range l.all {
			if now.Sub(x.last) > forget {
				delete(l.all, k)
			}
		}
		l.swept = now
	}
	x := l.all[name]
	if x == nil {
		x = &one{Limiter: rate.NewLimiter(l.every, l.burst)}
		l.all[name] = x
	}
	x.last = now
	r := x.ReserveN(now, 1)
	if wait = r.DelayFrom(now); wait > 0 {
		r.CancelAt(now)
		return false, wait
	}
	return true, 0
}

// Slots are for what goes on for a while, such as an open stream.
type Slots struct {
	each int

	mu    sync.Mutex
	free  int
	taken map[string]int
}

// NewSlots makes so many slots, of which one name can have each at a time.
func NewSlots(all, each int) *Slots {
	return &Slots{each: each, free: all, taken: map[string]int{}}
}

// Take takes a slot if there is one. Call back when it is free again.
func (s *Slots) Take(name string) (back func(), ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.free == 0 || name != "" && s.taken[name] >= s.each {
		return func() {}, false
	}
	s.free--
	s.taken[name]++
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.free++
		if s.taken[name]--; s.taken[name] == 0 {
			delete(s.taken, name)
		}
	}), true
}

// Address is the name to count an internet address under. It is empty for the
// relay's own computer and network. Only a proxy is believed about who is
// behind it, and only the last address in the list, which is the one the proxy
// wrote itself: everything before that may be made up.
func Address(remote, forwarded string, proxy bool) string {
	ap, _ := netip.ParseAddrPort(remote)
	a := ap.Addr()
	if proxy && forwarded != "" {
		last := forwarded[strings.LastIndexByte(forwarded, ',')+1:]
		if b, err := netip.ParseAddr(strings.TrimSpace(last)); err == nil {
			a = b
		}
	}
	a = a.Unmap().WithZone("")
	switch {
	case !a.IsValid() || a.IsLoopback() || a.IsPrivate() || a.IsLinkLocalUnicast() || a.IsUnspecified():
		return ""
	case a.Is6():
		p, _ := a.Prefix(64) // one home or office has at least this many
		return p.String()
	}
	return a.String()
}
