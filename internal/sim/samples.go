package sim

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// Topics are the ones the made-up alerts go to.
var Topics = []string{
	"gcn.heartbeat", "gcn.circulars", "igwn.gwalert",
	"gcn.classic.voevent.FERMI_GBM_ALERT", "gcn.classic.voevent.FERMI_GBM_FLT_POS",
	"gcn.classic.voevent.FERMI_GBM_GND_POS", "gcn.classic.voevent.FERMI_GBM_FIN_POS",
	"gcn.notices.einstein_probe.wxt.alert", "gcn.notices.icecube.gold_bronze_track_alerts", "gcn.notices.swift.bat.guano",
}

// Made is one made-up alert and how long after the event it is sent.
type Made struct {
	After time.Duration
	Topic string
	Value []byte
}

func iso(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.00") }

func round(v float64, places int) float64 {
	p := math.Pow(10, float64(places))
	return math.Round(v*p) / p
}

func fermi(step, cite string, trig int, at, sent time.Time, ra, dec, rad float64, notGRB bool) []byte {
	c := ""
	if cite != "" {
		c = fmt.Sprintf(`<Citations><EventIVORN cite="%s">ivo://example.sim/Fermi#GBM_Alert_%d</EventIVORN></Citations>`, cite, trig)
	}
	return fmt.Appendf(nil, `<?xml version="1.0" encoding="UTF-8"?>
<voe:VOEvent ivorn="ivo://example.sim/Fermi#GBM_%s_%s_%d" role="observation" version="1.1" xmlns:voe="http://www.ivoa.net/xml/VOEvent/v1.1">
  <Who><AuthorIVORN>ivo://example.sim/burst-relay</AuthorIVORN><Date>%s</Date><Description>Made-up alert from gcn-sim. Not real.</Description></Who>
  <What><Param name="TrigID" value="%d"/><Group name="Trigger_ID"><Param name="Def_NOT_a_GRB" value="%t"/></Group></What>
  <WhereWhen><ObsDataLocation><ObservationLocation><AstroCoords coord_system_id="UTC-FK5-GEO"><Time unit="s"><TimeInstant><ISOTime>%s</ISOTime></TimeInstant></Time><Position2D unit="deg"><Name1>RA</Name1><Name2>Dec</Name2><Value2><C1>%.4f</C1><C2>%.4f</C2></Value2><Error2Radius>%.4f</Error2Radius></Position2D></AstroCoords></ObservationLocation></ObsDataLocation></WhereWhen>
  %s
</voe:VOEvent>`, step, iso(at), trig, iso(sent), trig, notGRB, iso(at), ra, dec, rad, c)
}

func js(v map[string]any) []byte { b, _ := json.Marshal(v); return b }

// Event makes up one event and all the alerts that follow it. The numbers are
// invented. The formats and the usual order of alerts are the real ones.
func Event(r *rand.Rand, id int, at time.Time) []Made {
	ra := r.Float64() * 360
	dec := math.Asin(2*r.Float64()-1) * 180 / math.Pi
	off := func(deg float64) (float64, float64) { // somewhere near the true place
		d := math.Max(-90, math.Min(90, dec+deg*(r.Float64()-.5)))
		return math.Mod(ra+deg*(r.Float64()-.5)/math.Max(.1, math.Cos(d*math.Pi/180))+360, 360), d
	}
	sec := func(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
	const v = "https://gcn.nasa.gov/schema/v7.4.0/gcn/notices/"

	switch k := r.IntN(10); {
	case k < 5: // Fermi: a trigger, then better and better positions
		trig := 900000000 + id
		var out []Made
		add := func(after float64, topic, step, cite string, rad float64, not bool) {
			a, d := off(rad)
			if rad == 0 {
				a, d = 0, 0
			}
			out = append(out, Made{sec(after), "gcn.classic.voevent.FERMI_GBM_" + topic, fermi(step, cite, trig, at, at.Add(sec(after)), a, d, rad, not)})
		}
		add(5, "ALERT", "Alert", "", 0, false)
		add(15, "FLT_POS", "Flt_Pos", "followup", 8+r.Float64()*12, false)
		if r.IntN(5) == 0 {
			add(60, "GND_POS", "Gnd_Pos", "retraction", 0, true)
			return out
		}
		add(40, "GND_POS", "Gnd_Pos", "followup", 3+r.Float64()*6, false)
		add(600, "FIN_POS", "Fin_Pos", "followup", 1+r.Float64()*3, false)
		name := "GRB " + at.UTC().Format("060102") + string(rune('A'+id%26))
		out = append(out, Made{sec(1500), "gcn.circulars", js(map[string]any{
			"$schema": "https://gcn.nasa.gov/schema/v7.4.0/gcn/circulars.schema.json", "eventId": name, "circularId": 900000 + id,
			"subject": name + ": made-up circular from gcn-sim", "submitter": "gcn-sim", "body": "This report is made up.", "createdOn": at.Add(sec(1500)).UnixMilli()})})
		return out
	case k < 7:
		a, d := off(.02)
		return []Made{{sec(90), "gcn.notices.einstein_probe.wxt.alert", js(map[string]any{"$schema": v + "einstein_probe/wxt/alert.schema.json",
			"instrument": "WXT", "trigger_time": iso(at) + "Z", "id": []string{fmt.Sprintf("0%d", 9900000000+id)}, "ra": round(a, 3), "dec": round(d, 3),
			"ra_dec_error": 0.05, "image_snr": round(7+r.Float64()*10, 1), "additional_info": "Made-up alert from gcn-sim. Not real."})}}
	case k < 8:
		a, d := off(.3)
		return []Made{{sec(40), "gcn.notices.icecube.gold_bronze_track_alerts", js(map[string]any{"$schema": v + "icecube/single_neutrino_alerts.schema.json",
			"mission": "IceCube", "messenger": "Neutrino", "record_number": 1, "id": []string{fmt.Sprintf("999%03d_%d", id%1000, id)},
			"alert_datetime": iso(at.Add(sec(40))) + "Z", "alert_type": "initial", "alert_tense": "current", "trigger_time": iso(at) + "Z",
			"ra": round(a, 2), "dec": round(d, 2), "ra_dec_error": round(.3+r.Float64()*.7, 2), "containment_probability": .9, "far": 3e-8,
			"additional_info": "Made-up alert from gcn-sim. Not real."})}}
	case k < 9: // a gravitational wave: a first alert, then an update or a retraction
		n := id % 676
		sid := "S" + at.UTC().Format("060102") + string(rune('a'+n/26)) + string(rune('a'+n%26))
		mk := func(typ string, after float64) Made {
			m := map[string]any{"alert_type": typ, "time_created": iso(at.Add(sec(after))) + "Z", "superevent_id": sid,
				"urls": map[string]any{"gracedb": "https://example.org/made-up/" + sid}, "event": nil, "external_coinc": nil}
			if typ != "RETRACTION" {
				m["event"] = map[string]any{"time": iso(at) + "Z", "far": 1e-9 * r.Float64(), "significant": true, "instruments": []string{"H1", "L1"},
					"group": "CBC", "pipeline": "made-up", "search": "AllSky", "classification": map[string]any{"BNS": .1, "NSBH": .05, "BBH": .8, "Terrestrial": .05}}
			}
			return Made{sec(after), "igwn.gwalert", js(m)}
		}
		second := "INITIAL"
		if r.IntN(4) == 0 {
			second = "RETRACTION"
		}
		return []Made{mk("PRELIMINARY", 30), mk(second, 400)}
	default:
		base := map[string]any{"$schema": v + "swift/bat/Guano.schema.json", "mission": "Swift", "instrument": "BAT-GUANO", "messenger": "EM",
			"alert_datetime": iso(at) + "Z", "alert_tense": "current", "alert_type": "initial", "trigger_time": iso(at) + "Z", "far": 1e-5,
			"id": []string{fmt.Sprint(980000000 + id)}, "additional_info": "Made-up alert from gcn-sim. Not real."}
		first := js(base)
		base["alert_type"] = "retraction"
		return []Made{{sec(120), "gcn.notices.swift.bat.guano", first}, {sec(900), "gcn.notices.swift.bat.guano", js(base)}}
	}
}

// Play sends made-up events until the context ends: a new one every gap on
// average, with the waits inside an event made speed times shorter.
func (s *Sim) Play(ctx context.Context, r *rand.Rand, gap time.Duration, speed float64) {
	for id := int(time.Now().Unix() % 1e7); ctx.Err() == nil; id++ {
		for _, m := range Event(r, id, time.Now()) {
			go func() {
				select {
				case <-ctx.Done():
				case <-time.After(time.Duration(float64(m.After) / speed)):
					s.Publish(ctx, m.Topic, m.Value)
				}
			}()
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(float64(gap) * (0.3 + 1.4*r.Float64()))):
		}
	}
}
