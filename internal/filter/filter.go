// Package filter decides whether a subscription wants an alert.
package filter

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/abhinav343/burst-relay/internal/sky"
	"github.com/abhinav343/burst-relay/notice"
)

// Filter says what a subscription wants. An empty filter wants every alert
// that is not a test.
type Filter struct {
	Missions   []string `json:"missions,omitempty"`
	Kinds      []string `json:"kinds,omitempty"`
	AlertTypes []string `json:"alert_types,omitempty"`
	// IncludeTests also lets test, simulated and commanded alerts through.
	IncludeTests bool `json:"include_tests,omitempty"`
	// MaxErrorDeg is the largest error radius still worth pointing at.
	MaxErrorDeg *float64 `json:"max_error_deg,omitempty"`
	// MaxFARHz drops alerts with more false alarms per second than this.
	MaxFARHz *float64 `json:"max_far_hz,omitempty"`
	// MaxAgeSeconds drops alerts whose trigger is older than this when the relay gets them.
	MaxAgeSeconds *float64 `json:"max_age_seconds,omitempty"`
	Near          *Circle  `json:"near,omitempty"`
	Visible       *Site    `json:"visible,omitempty"`
}

// Circle is a patch of sky.
type Circle struct {
	RA        float64 `json:"ra"`
	Dec       float64 `json:"dec"`
	RadiusDeg float64 `json:"radius_deg"`
}

// Site is a place on Earth and what counts as being able to see from it.
type Site struct {
	Lat         float64 `json:"lat"`
	Lon         float64 `json:"lon"` // east is positive
	MinAltDeg   float64 `json:"min_alt_deg"`
	MaxSunDeg   float64 `json:"max_sun_deg"`  // -12 is dark enough for most telescopes
	WithinHours float64 `json:"within_hours"` // 0 means right now
}

// Validate explains what is wrong with a filter, or returns nil.
func (f *Filter) Validate() error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	number := func(name string, v *float64, zeroOK bool) {
		if v != nil && (math.IsNaN(*v) || math.IsInf(*v, 0) || *v < 0 || (*v == 0 && !zeroOK)) {
			bad("%s must be above zero", name)
		}
	}
	for _, k := range f.Kinds {
		if !slices.Contains(notice.Kinds, k) {
			bad("unknown kind %q; use one of %s", k, strings.Join(notice.Kinds, ", "))
		}
	}
	for _, a := range f.AlertTypes {
		if !slices.Contains(notice.AlertTypes, a) {
			bad("unknown alert type %q; use one of %s", a, strings.Join(notice.AlertTypes, ", "))
		}
	}
	if len(f.Missions) > 50 {
		bad("at most 50 missions")
	}
	number("max_error_deg", f.MaxErrorDeg, false)
	number("max_far_hz", f.MaxFARHz, false)
	number("max_age_seconds", f.MaxAgeSeconds, false)
	if c := f.Near; c != nil {
		if !(c.RA >= 0 && c.RA <= 360) || !(c.Dec >= -90 && c.Dec <= 90) {
			bad("near: ra must be 0 to 360 and dec -90 to 90")
		}
		if !(c.RadiusDeg > 0 && c.RadiusDeg <= 180) {
			bad("near: radius_deg must be above 0 and at most 180")
		}
	}
	if s := f.Visible; s != nil {
		if !(s.Lat >= -90 && s.Lat <= 90) || !(s.Lon >= -180 && s.Lon <= 180) {
			bad("visible: lat must be -90 to 90 and lon -180 to 180")
		}
		if !(s.MinAltDeg >= -5 && s.MinAltDeg < 90) {
			bad("visible: min_alt_deg must be -5 to 90")
		}
		if !(s.MaxSunDeg >= -90 && s.MaxSunDeg <= 90) {
			bad("visible: max_sun_deg must be -90 to 90")
		}
		if !(s.WithinHours >= 0 && s.WithinHours <= 48) {
			bad("visible: within_hours must be 0 to 48")
		}
	}
	return errors.Join(errs...)
}

// Match says whether the filter wants the alert. If not, why says which rule
// turned it away. A rule about something the alert does not say turns it away.
func (f *Filter) Match(n *notice.Notice, now time.Time) (ok bool, why string) {
	if n.Test && !f.IncludeTests {
		return false, "it is a test"
	}
	if len(f.Missions) > 0 && !slices.ContainsFunc(f.Missions, func(m string) bool { return strings.EqualFold(m, n.Mission) }) {
		return false, "mission"
	}
	if len(f.Kinds) > 0 && !slices.Contains(f.Kinds, n.Kind) {
		return false, "kind"
	}
	if len(f.AlertTypes) > 0 && !slices.Contains(f.AlertTypes, n.AlertType) {
		return false, "alert type"
	}
	if f.MaxFARHz != nil && (n.FAR == nil || *n.FAR > *f.MaxFARHz) {
		return false, "false alarm rate"
	}
	if f.MaxAgeSeconds != nil {
		t := n.TriggerTime
		if t == nil {
			t = n.AlertTime
		}
		if t == nil || now.Sub(*t).Seconds() > *f.MaxAgeSeconds {
			return false, "too old"
		}
	}
	if f.MaxErrorDeg != nil && n.ErrorDeg == nil {
		return false, "no error radius"
	}
	if f.MaxErrorDeg != nil && *n.ErrorDeg > *f.MaxErrorDeg {
		return false, "position not sharp enough"
	}
	if f.Near == nil && f.Visible == nil {
		return true, ""
	}
	if n.RA == nil || n.Dec == nil {
		return false, "no position"
	}
	if c := f.Near; c != nil && sky.Separation(*n.RA, *n.Dec, c.RA, c.Dec) > c.RadiusDeg {
		return false, "outside the circle"
	}
	if s := f.Visible; s != nil {
		within := time.Duration(s.WithinHours * float64(time.Hour))
		if _, ok := sky.FirstVisible(now, within, s.Lat, s.Lon, *n.RA, *n.Dec, s.MinAltDeg, s.MaxSunDeg); !ok {
			return false, "not visible from the site"
		}
	}
	return true, ""
}
