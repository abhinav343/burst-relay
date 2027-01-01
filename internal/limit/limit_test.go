package limit

import (
	"testing"
	"time"
)

var t0 = time.Date(2027, 1, 10, 16, 0, 0, 0, time.UTC)

func TestLimit(t *testing.T) {
	l := New(60, 3)
	for i := range 3 {
		if ok, _ := l.Allow("ann", t0); !ok {
			t.Fatal("refused request", i+1)
		}
	}
	if ok, wait := l.Allow("ann", t0); ok || wait != time.Second {
		t.Error("the fourth at once:", ok, wait)
	}
	if ok, _ := l.Allow("ben", t0); !ok {
		t.Error("ben pays for what ann did")
	}
	if ok, _ := l.Allow("ann", t0.Add(time.Second)); !ok {
		t.Error("still refused a second later: being refused must not cost anything")
	}
	if ok, _ := l.Allow("ann", t0.Add(time.Second)); ok {
		t.Error("two for one second")
	}
	for range 100 {
		if ok, _ := l.Allow("", t0); !ok {
			t.Fatal("someone without a name is not limited")
		}
	}
}

func TestForgetsQuietOnes(t *testing.T) {
	l := New(60, 3)
	for _, k := range []string{"a", "b", "c"} {
		l.Allow(k, t0)
	}
	l.Allow("a", t0.Add(9*time.Minute))
	l.Allow("d", t0.Add(11*time.Minute))
	if len(l.all) != 2 {
		t.Errorf("remembers %d, want a and d", len(l.all))
	}
}

func TestSlots(t *testing.T) {
	s := NewSlots(3, 2)
	one, ok1 := s.Take("ann")
	_, ok2 := s.Take("ann")
	if _, ok3 := s.Take("ann"); !ok1 || !ok2 || ok3 {
		t.Fatal(ok1, ok2, ok3)
	}
	if _, ok := s.Take("ben"); !ok {
		t.Error("ben finds no room")
	}
	if _, ok := s.Take("cem"); ok {
		t.Error("more than there are")
	}
	one()
	one() // giving back twice must not make room for two
	if _, ok := s.Take("cem"); !ok {
		t.Error("the room was not given back")
	}
	if _, ok := s.Take("dan"); ok {
		t.Error("given back twice")
	}
}

func TestAddress(t *testing.T) {
	for _, c := range []struct {
		remote, forwarded string
		proxy             bool
		want              string
	}{
		{"203.0.113.7:5000", "", false, "203.0.113.7"},
		{"203.0.113.7:5000", "198.51.100.1", false, "203.0.113.7"}, // nobody we know wrote that
		{"172.18.0.3:5000", "198.51.100.1", true, "198.51.100.1"},
		{"172.18.0.3:5000", "1.2.3.4, 198.51.100.1", true, "198.51.100.1"}, // the proxy writes the last one
		{"172.18.0.3:5000", "", true, ""},                                  // from inside the server
		{"172.18.0.3:5000", "nonsense", true, ""},
		{"127.0.0.1:5000", "", false, ""},
		{"[::1]:5000", "", false, ""},
		{"10.1.2.3:5000", "", false, ""},
		{"[2001:db8:1:2:3:4:5:6]:5000", "", false, "2001:db8:1:2::/64"}, // one home has all of these
		{"[::ffff:203.0.113.7]:5000", "", false, "203.0.113.7"},
		{"", "", false, ""},
	} {
		if got := Address(c.remote, c.forwarded, c.proxy); got != c.want {
			t.Errorf("%+v: got %q", c, got)
		}
	}
}
