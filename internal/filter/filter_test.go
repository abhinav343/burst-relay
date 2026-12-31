package filter

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/notice"
)

func p(v float64) *float64 { return &v }

var now = time.Date(2027, 1, 10, 16, 0, 0, 0, time.UTC) // evening in India

func burst() notice.Notice {
	tr := now.Add(-time.Minute)
	return notice.Notice{Mission: "Fermi", Kind: notice.KindBurst, AlertType: notice.Initial, TriggerTime: &tr,
		RA: p(83.6), Dec: p(22), ErrorDeg: p(2), FAR: p(1e-8)}
}

func TestMatch(t *testing.T) {
	hanle := Site{Lat: 32.78, Lon: 78.96, MinAltDeg: 30, MaxSunDeg: -12}
	old := now.Add(-time.Hour)
	cases := []struct {
		name   string
		f      Filter
		change func(*notice.Notice)
		why    string // empty means wanted
	}{
		{"empty filter", Filter{}, nil, ""},
		{"test alert", Filter{}, func(n *notice.Notice) { n.Test = true }, "it is a test"},
		{"test alert asked for", Filter{IncludeTests: true}, func(n *notice.Notice) { n.Test = true }, ""},
		{"mission, any case", Filter{Missions: []string{"swift", "FERMI"}}, nil, ""},
		{"other mission", Filter{Missions: []string{"Swift"}}, nil, "mission"},
		{"other kind", Filter{Kinds: []string{notice.KindGW}}, nil, "kind"},
		{"other type", Filter{AlertTypes: []string{notice.Update}}, nil, "alert type"},
		{"error exactly at the limit", Filter{MaxErrorDeg: p(2)}, nil, ""},
		{"error above the limit", Filter{MaxErrorDeg: p(1.99)}, nil, "position not sharp enough"},
		{"no error given", Filter{MaxErrorDeg: p(5)}, func(n *notice.Notice) { n.ErrorDeg = nil }, "position not sharp enough"},
		{"rare enough", Filter{MaxFARHz: p(1e-7)}, nil, ""},
		{"too many false alarms", Filter{MaxFARHz: p(1e-9)}, nil, "false alarm rate"},
		{"no rate given", Filter{MaxFARHz: p(1)}, func(n *notice.Notice) { n.FAR = nil }, "false alarm rate"},
		{"fresh", Filter{MaxAgeSeconds: p(60)}, nil, ""},
		{"stale", Filter{MaxAgeSeconds: p(60)}, func(n *notice.Notice) { n.TriggerTime = &old }, "too old"},
		{"age from alert time", Filter{MaxAgeSeconds: p(60)}, func(n *notice.Notice) { n.TriggerTime = nil; n.AlertTime = &old }, "too old"},
		{"no time at all", Filter{MaxAgeSeconds: p(60)}, func(n *notice.Notice) { n.TriggerTime = nil }, "too old"},
		{"inside the circle", Filter{Near: &Circle{83, 22, 1}}, nil, ""},
		{"outside the circle", Filter{Near: &Circle{80, 22, 1}}, nil, "outside the circle"},
		{"circle, no position", Filter{Near: &Circle{80, 22, 180}}, func(n *notice.Notice) { n.RA = nil }, "no position"},
		{"visible tonight", Filter{Visible: &hanle}, nil, ""},
		{"never rises there", Filter{Visible: &hanle}, func(n *notice.Notice) { n.Dec = p(-80) }, "not visible from the site"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			n := burst()
			if c.change != nil {
				c.change(&n)
			}
			ok, why := c.f.Match(&n, now)
			if ok != (c.why == "") || why != c.why {
				t.Errorf("got %v %q, want %q", ok, why, c.why)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	good := []Filter{{}, {Kinds: []string{"burst"}, MaxErrorDeg: p(1)}, {Visible: &Site{Lat: -30, Lon: -70, MinAltDeg: 20, MaxSunDeg: -18, WithinHours: 12}}}
	for i, f := range good {
		if err := f.Validate(); err != nil {
			t.Errorf("good %d: %v", i, err)
		}
	}
	bad := map[string]Filter{
		"unknown kind":    {Kinds: []string{"bursts"}},
		"alert type":      {AlertTypes: []string{"final"}},
		"max_error_deg":   {MaxErrorDeg: p(0)},
		"max_far_hz":      {MaxFARHz: p(-1)},
		"max_age_seconds": {MaxAgeSeconds: p(math.NaN())},
		"near: ra":        {Near: &Circle{400, 0, 1}},
		"radius_deg":      {Near: &Circle{0, 0, 0}},
		"visible: lat":    {Visible: &Site{Lat: 91}},
		"min_alt_deg":     {Visible: &Site{MinAltDeg: 90}},
		"within_hours":    {Visible: &Site{WithinHours: 49}},
		"max_sun_deg":     {Visible: &Site{MaxSunDeg: math.NaN()}},
	}
	for want, f := range bad {
		if err := f.Validate(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
	}
}
