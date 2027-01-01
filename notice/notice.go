// Package notice reads the alert formats sent over NASA's General Coordinates
// Network and turns them into one shape.
//
// Parse never fails. An alert it cannot understand comes back with ParseError
// set and as much filled in as could be worked out, so the caller can store it
// and carry on.
package notice

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

// Kinds of alert.
const (
	KindBurst    = "burst"
	KindGW       = "gravitational-wave"
	KindNeutrino = "neutrino"
	KindXray     = "x-ray"
	KindRadio    = "radio"
	KindOptical  = "optical"
	KindGamma    = "gamma-ray"
	KindCircular = "circular"
	KindOther    = "other"
)

// Kinds lists every kind, in the order pages show them.
var Kinds = []string{KindBurst, KindGW, KindNeutrino, KindXray, KindRadio, KindOptical, KindGamma, KindCircular, KindOther}

// Alert types, as in NASA's schema.
const (
	Initial    = "initial"
	Subsequent = "subsequent"
	Update     = "update"
	Retraction = "retraction"
)

// AlertTypes lists every alert type.
var AlertTypes = []string{Initial, Subsequent, Update, Retraction}

// Notice is one alert. A nil pointer means the alert did not say.
type Notice struct {
	Topic      string `json:"topic"`
	Format     string `json:"format"` // json, voevent or unknown
	Mission    string `json:"mission"`
	Instrument string `json:"instrument,omitempty"`
	Kind       string `json:"kind"`
	// EventKey is the same for every alert about one event from one mission.
	EventKey    string     `json:"event_key,omitempty"`
	EventName   string     `json:"event_name,omitempty"`
	AlertType   string     `json:"alert_type"`
	Test        bool       `json:"test"`
	NotABurst   bool       `json:"not_a_burst,omitempty"`
	Title       string     `json:"title"`
	TriggerTime *time.Time `json:"trigger_time,omitempty"`
	AlertTime   *time.Time `json:"alert_time,omitempty"`
	RA          *float64   `json:"ra,omitempty"`        // degrees, J2000
	Dec         *float64   `json:"dec,omitempty"`       // degrees, J2000
	ErrorDeg    *float64   `json:"error_deg,omitempty"` // radius that holds the whole error region
	Containment *float64   `json:"containment,omitempty"`
	FAR         *float64   `json:"far_hz,omitempty"` // false alarms per second
	HasSkymap   bool       `json:"has_skymap"`
	SkymapURL   string     `json:"skymap_url,omitempty"`
	ParseError  string     `json:"parse_error,omitempty"`
}

// HeartbeatTopic carries one small message about every second.
const HeartbeatTopic = "gcn.heartbeat"

// IsHeartbeat reports whether a topic only says that the line is open.
func IsHeartbeat(topic string) bool { return topic == HeartbeatTopic }

// Parse reads one alert from the topic it came on.
func Parse(topic string, raw []byte) Notice {
	n := Notice{Topic: topic, Format: "unknown", AlertType: Initial}
	n.Mission, n.Instrument = fromTopic(topic)

	var err error
	switch first := firstByte(raw); {
	case first == '<':
		n.Format = "voevent"
		err = parseVOEvent(raw, &n)
	case topic == "igwn.gwalert":
		n.Format = "json"
		err = parseLVK(raw, &n)
	case topic == "gcn.circulars":
		n.Format = "json"
		err = parseCircular(raw, &n)
	default:
		n.Format = "json"
		err = parseJSON(raw, &n)
	}
	if err != nil {
		n.ParseError = err.Error()
	}
	finish(&n)
	return n
}

func firstByte(b []byte) byte {
	for _, c := range b {
		switch c {
		case ' ', '\t', '\r', '\n', 0xEF, 0xBB, 0xBF: // space or byte order mark
		default:
			return c
		}
	}
	return 0
}

// finish fills in what follows from the rest and makes every field safe to store.
func finish(n *Notice) {
	if n.Kind == "" {
		n.Kind = kindOf(n)
	}
	if n.Title == "" {
		what := n.EventName
		if what == "" {
			if _, id, ok := strings.Cut(n.EventKey, ":"); ok {
				what = id
			}
		}
		n.Title = strings.Join(strings.Fields(n.Mission+" "+n.Instrument+" "+what), " ")
		if n.Title == "" {
			n.Title = n.Topic
		}
	}
	n.Topic = clean(n.Topic, 249)
	n.Mission = clean(n.Mission, 80)
	n.Instrument = clean(n.Instrument, 80)
	n.EventKey = clean(n.EventKey, 200)
	n.EventName = clean(n.EventName, 200)
	n.Title = clean(n.Title, 300)
	n.SkymapURL = clean(n.SkymapURL, 1000)
	n.ParseError = clean(n.ParseError, 400)
	n.FAR = finite(n.FAR)
	n.ErrorDeg = finite(n.ErrorDeg)
	n.Containment = finite(n.Containment)
}

// clean removes what PostgreSQL text cannot hold and limits the length in bytes.
func clean(s string, max int) string {
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "\uFFFD")
	if len(s) <= max {
		return strings.TrimSpace(s)
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return strings.TrimSpace(s[:max])
}

func finite(f *float64) *float64 {
	if f == nil || math.IsNaN(*f) || math.IsInf(*f, 0) {
		return nil
	}
	return f
}

// setPosition keeps a position only if both halves are possible. Some missions
// count right ascension from -180 to 180.
func (n *Notice) setPosition(ra, dec float64) error {
	if ra >= -180 && ra < 0 {
		ra += 360
	}
	if !(ra >= 0 && ra <= 360) || !(dec >= -90 && dec <= 90) {
		return fmt.Errorf("position out of range: ra %v, dec %v", ra, dec)
	}
	n.RA, n.Dec = &ra, &dec
	return nil
}

// setEvent builds the key that ties alerts about one event together.
func (n *Notice) setEvent(id string) {
	id = strings.TrimSpace(strings.ReplaceAll(id, "\x00", ""))
	if id == "" {
		return
	}
	m := strings.ReplaceAll(strings.ToLower(n.Mission), " ", "-")
	if m == "" {
		m = "unknown"
	}
	n.EventKey = m + ":" + id
}

// setType accepts only the four types NASA defines.
func (n *Notice) setType(s string) {
	s = strings.ToLower(s)
	for _, t := range AlertTypes {
		if s == t {
			n.AlertType = t
		}
	}
}

var timeLayouts = []string{
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04Z07:00",
	"2006-01-02",
}

// ParseTime reads the time formats seen in GCN alerts. A time without a zone is UTC.
func ParseTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	leap := false
	// Go has no 23:59:60, so read the second before it and add one.
	if len(s) >= 19 && s[16:19] == ":60" {
		s, leap = s[:16]+":59"+s[19:], true
	}
	for _, layout := range timeLayouts {
		t, err := time.Parse(layout, s)
		if err != nil {
			continue
		}
		if leap {
			t = t.Add(time.Second)
		}
		t = t.UTC().Truncate(time.Microsecond) // what PostgreSQL keeps
		if t.Year() < 1900 || t.Year() > 2200 {
			return time.Time{}, fmt.Errorf("time out of range: %q", cut(s))
		}
		return t, nil
	}
	return time.Time{}, fmt.Errorf("time not understood: %q", cut(s))
}

func cut(s string) string {
	if len(s) > 40 {
		return s[:40]
	}
	return s
}

func (n *Notice) setTime(dst **time.Time, s string) error {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	t, err := ParseTime(s)
	if err != nil {
		return err
	}
	*dst = &t
	return nil
}

var errEmpty = errors.New("empty message")
