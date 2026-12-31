package notice

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// object decodes a JSON object without fixing the type of any field, so one
// odd field cannot spoil the rest.
func object(raw []byte) (map[string]json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, errEmpty
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("not a JSON object: %w", err)
	}
	if m == nil {
		return nil, errors.New("not a JSON object: null")
	}
	return m, nil
}

type fields struct {
	m    map[string]json.RawMessage
	errs []error
}

func (f *fields) has(k string) bool {
	v, ok := f.m[k]
	return ok && !bytes.Equal(bytes.TrimSpace(v), []byte("null"))
}

func (f *fields) fail(k string, err error) { f.errs = append(f.errs, fmt.Errorf("%s: %w", k, err)) }

func (f *fields) str(k string) string {
	var s string
	if f.has(k) {
		if err := json.Unmarshal(f.m[k], &s); err != nil {
			f.fail(k, errors.New("not text"))
		}
	}
	return s
}

func (f *fields) num(k string) *float64 {
	if !f.has(k) {
		return nil
	}
	var v float64
	if err := json.Unmarshal(f.m[k], &v); err != nil {
		f.fail(k, errors.New("not a number"))
		return nil
	}
	return &v
}

func (f *fields) boolean(k string) bool {
	var b bool
	if f.has(k) {
		if err := json.Unmarshal(f.m[k], &b); err != nil {
			f.fail(k, errors.New("not true or false"))
		}
	}
	return b
}

func (f *fields) time(k string) *time.Time {
	s := f.str(k)
	if s == "" {
		return nil
	}
	t, err := ParseTime(s)
	if err != nil {
		f.fail(k, err)
		return nil
	}
	return &t
}

// first reads a field that may be text, a number, or a list of them.
func (f *fields) first(k string) string {
	if !f.has(k) {
		return ""
	}
	var list []json.RawMessage
	if json.Unmarshal(f.m[k], &list) != nil {
		list = []json.RawMessage{f.m[k]}
	}
	for _, v := range list {
		var s string
		if json.Unmarshal(v, &s) == nil && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
		var num json.Number
		if json.Unmarshal(v, &num) == nil && num != "" {
			return num.String()
		}
	}
	return ""
}

func (f *fields) err() error { return errors.Join(f.errs...) }

// parseJSON reads NASA's unified JSON notices (gcn.notices.*).
func parseJSON(raw []byte, n *Notice) error {
	m, err := object(raw)
	if err != nil {
		return err
	}
	f := &fields{m: m}

	if mission, inst := fromSchema(f.str("$schema")); mission != "" {
		n.Mission = mission
		if inst != "" {
			n.Instrument = inst
		}
	}
	if s := f.str("mission"); s != "" {
		n.Mission = fixMission(s)
	}
	if s := f.str("instrument"); s != "" {
		n.Instrument = s
	}
	n.setType(f.str("alert_type"))
	switch f.str("alert_tense") {
	case "test", "injection", "commanded":
		n.Test = true
	}
	n.EventName = f.first("event_name")
	// IceCube's follow-ups of a gravitational wave name it in ref_ID.
	for _, id := range []string{f.first("id"), n.EventName, f.first("ref_ID")} {
		if n.EventKey == "" {
			n.setEvent(id)
		}
	}
	n.TriggerTime = f.time("trigger_time")
	if n.TriggerTime == nil {
		n.TriggerTime = f.time("observation_start")
	}
	n.AlertTime = f.time("alert_datetime")
	n.FAR = f.num("far")
	n.Containment = f.num("containment_probability")
	n.SkymapURL = f.str("healpix_url")
	n.HasSkymap = n.SkymapURL != "" || f.has("healpix_file")

	ra, dec := f.num("ra"), f.num("dec")
	switch {
	case ra != nil && dec != nil:
		if err := n.setPosition(*ra, *dec); err != nil {
			f.errs = append(f.errs, err)
		} else {
			n.ErrorDeg = f.radius(*ra, *dec)
		}
	case f.has("ra") != f.has("dec"):
		f.errs = append(f.errs, errors.New("only half a position"))
	}
	return f.err()
}

// radius gives one circle that holds the whole error region, whichever of the
// three shapes the schema allows was used.
func (f *fields) radius(ra, dec float64) *float64 {
	const k = "ra_dec_error"
	if f.has(k) {
		var r float64
		if json.Unmarshal(f.m[k], &r) == nil {
			return &r
		}
		var e []float64 // semi-major axis, semi-minor axis, angle
		if json.Unmarshal(f.m[k], &e) != nil || len(e) == 0 {
			f.fail(k, errors.New("not understood"))
			return nil
		}
		r = e[0]
		if len(e) > 1 {
			r = math.Max(r, e[1])
		}
		return &r
	}
	if f.has("rectangular_error_corners") {
		var c [][2]float64
		if json.Unmarshal(f.m["rectangular_error_corners"], &c) != nil || len(c) == 0 {
			f.fail("rectangular_error_corners", errors.New("not understood"))
			return nil
		}
		far := 0.0
		for _, p := range c {
			far = math.Max(far, separation(ra, dec, p[0], p[1]))
		}
		return &far
	}
	return nil
}

// separation is the angle in degrees between two positions in degrees.
func separation(ra1, dec1, ra2, dec2 float64) float64 {
	const rad = math.Pi / 180
	sd := math.Sin((dec2 - dec1) * rad / 2)
	sr := math.Sin((ra2 - ra1) * rad / 2)
	h := sd*sd + math.Cos(dec1*rad)*math.Cos(dec2*rad)*sr*sr
	return 2 * math.Asin(math.Min(1, math.Sqrt(h))) / rad
}

// parseLVK reads alerts from LIGO, Virgo and KAGRA (igwn.gwalert).
func parseLVK(raw []byte, n *Notice) error {
	n.Mission, n.Kind = "LVK", KindGW
	m, err := object(raw)
	if err != nil {
		return err
	}
	f := &fields{m: m}
	id := f.str("superevent_id")
	if id == "" {
		f.errs = append(f.errs, errors.New("superevent_id is missing"))
	}
	n.setEvent(id)
	n.EventName = id
	n.Test = id != "" && !strings.HasPrefix(id, "S") // MS is a mock event, TS a test
	n.AlertTime = f.time("time_created")

	switch f.str("alert_type") {
	case "RETRACTION":
		n.AlertType = Retraction
	case "INITIAL", "UPDATE":
		// The first alert people get is a preliminary one, so these refine it.
		n.AlertType = Update
	default:
		n.AlertType = Initial
	}
	if f.has("urls") {
		if u, err := object(m["urls"]); err != nil {
			f.fail("urls", err)
		} else {
			uf := &fields{m: u}
			n.SkymapURL = uf.str("skymap")
		}
	}
	if f.has("event") {
		e, err := object(m["event"])
		if err != nil {
			f.fail("event", err)
			return f.err()
		}
		ef := &fields{m: e}
		n.TriggerTime = ef.time("time")
		n.FAR = ef.num("far")
		n.HasSkymap = ef.has("skymap")
		if ef.str("search") == "MDC" {
			n.Test = true
		}
		var inst []string
		if json.Unmarshal(e["instruments"], &inst) == nil {
			n.Instrument = strings.Join(inst, " ")
		}
		f.errs = append(f.errs, ef.errs...)
	}
	n.HasSkymap = n.HasSkymap || n.SkymapURL != ""
	n.Title = strings.TrimSpace("LIGO/Virgo/KAGRA " + id)
	return f.err()
}

// parseCircular reads a GCN Circular: a short report written by people.
func parseCircular(raw []byte, n *Notice) error {
	n.Kind = KindCircular
	n.Mission = "Circular"
	m, err := object(raw)
	if err != nil {
		return err
	}
	f := &fields{m: m}
	n.Title = f.str("subject")
	n.EventName = f.str("eventId")
	n.setEvent(n.EventName)
	if ms := f.num("createdOn"); ms != nil && *ms > 0 && *ms < 7e12 {
		t := time.UnixMilli(int64(*ms)).UTC()
		n.AlertTime = &t
	}
	return f.err()
}
