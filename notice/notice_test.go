package notice

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func load(t testing.TB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func wantPos(t *testing.T, n Notice, ra, dec, e float64) {
	t.Helper()
	if n.RA == nil || n.Dec == nil || n.ErrorDeg == nil {
		t.Fatalf("position missing: %+v", n)
	}
	if *n.RA != ra || *n.Dec != dec || math.Abs(*n.ErrorDeg-e) > 1e-9 {
		t.Fatalf("position %v %v %v, want %v %v %v", *n.RA, *n.Dec, *n.ErrorDeg, ra, dec, e)
	}
}

func TestFermiXML(t *testing.T) {
	n := Parse("gcn.classic.voevent.FERMI_GBM_FIN_POS", load(t, "fermi.xml"))
	if n.ParseError != "" || n.Mission != "Fermi" || n.Instrument != "GBM" || n.Kind != KindBurst {
		t.Fatalf("%+v", n)
	}
	if n.EventKey != "fermi:900000001" || n.AlertType != Update || n.Test || n.Format != "voevent" {
		t.Fatalf("%+v", n)
	}
	if n.TriggerTime == nil || !n.TriggerTime.Equal(time.Date(2026, 12, 30, 14, 2, 11, 400e6, time.UTC)) {
		t.Fatalf("trigger time %v", n.TriggerTime)
	}
	wantPos(t, n, 83.63, 22.01, 1.25)
}

func TestFermiXMLAndJSONShareAnEvent(t *testing.T) {
	x := Parse("gcn.classic.voevent.FERMI_GBM_FIN_POS", load(t, "fermi.xml"))
	j := Parse("gcn.notices.fermi.gbm.trigger", []byte(`{"mission":"Fermi","instrument":"GBM","id":["900000001","bn261230585"],"alert_type":"initial"}`))
	if x.EventKey != j.EventKey {
		t.Fatalf("%q and %q should be the same burst", x.EventKey, j.EventKey)
	}
}

func TestSVOMWithoutPositionDoesNotUseTheSatelliteAttitude(t *testing.T) {
	n := Parse("gcn.notices.svom.voevent.grm", load(t, "svom_nopos.xml"))
	if n.Mission != "SVOM" || n.EventKey != "svom:sb26123001" || n.RA != nil || n.AlertType != Initial {
		t.Fatalf("%+v", n)
	}
}

func TestZeroPositionMeansNone(t *testing.T) {
	x := strings.NewReplacer("83.6300", "0.0000", "22.0100", "0.0000", "1.2500", "0.0000").Replace(string(load(t, "fermi.xml")))
	if n := Parse("gcn.classic.voevent.FERMI_GBM_ALERT", []byte(x)); n.RA != nil {
		t.Fatalf("0,0 with error 0 is how the old notices say no position: %+v", n)
	}
}

func TestXMLRoleAndCitation(t *testing.T) {
	src := string(load(t, "fermi.xml"))
	n := Parse("t", []byte(strings.Replace(src, `role="observation"`, `role="test"`, 1)))
	if !n.Test {
		t.Fatal("role=test should mark a test")
	}
	n = Parse("t", []byte(strings.Replace(src, `cite="followup"`, `cite="retraction"`, 1)))
	if n.AlertType != Retraction {
		t.Fatalf("got %q", n.AlertType)
	}
	n = Parse("t", []byte(strings.Replace(src, `name="Def_NOT_a_GRB" value="false"`, `name="Def_NOT_a_GRB" value="true"`, 1)))
	if !n.NotABurst {
		t.Fatal("Def_NOT_a_GRB should be kept")
	}
}

func TestLVK(t *testing.T) {
	n := Parse("igwn.gwalert", load(t, "lvk.json"))
	if n.Kind != KindGW || n.Mission != "LVK" || n.EventKey != "lvk:MS261230ab" || !n.Test || n.AlertType != Initial {
		t.Fatalf("%+v", n)
	}
	if n.FAR == nil || *n.FAR != 9.1e-14 || n.RA != nil || !n.HasSkymap {
		t.Fatalf("%+v", n)
	}
	r := Parse("igwn.gwalert", load(t, "lvk_retraction.json"))
	if r.AlertType != Retraction || r.Test || r.ParseError != "" {
		t.Fatalf("%+v", r)
	}
}

func TestEinsteinProbeTakesMissionFromSchema(t *testing.T) {
	n := Parse("gcn.notices.einstein_probe.wxt.alert", load(t, "ep.json"))
	if n.Mission != "Einstein Probe" || n.Kind != KindXray || n.EventKey != "einstein-probe:01709990001" || n.AlertType != Initial {
		t.Fatalf("%+v", n)
	}
	wantPos(t, n, 120.5, -40.25, 0.05)
}

func TestCircular(t *testing.T) {
	n := Parse("gcn.circulars", load(t, "circular.json"))
	if n.Kind != KindCircular || n.Title != "GRB 261230A: optical observations" || n.EventKey != "circular:GRB 261230A" {
		t.Fatalf("%+v", n)
	}
	if n.AlertTime == nil || n.AlertTime.UnixMilli() != 1798639200000 {
		t.Fatalf("%v", n.AlertTime)
	}
}

func TestIDAndNameShapes(t *testing.T) {
	for _, c := range []struct{ id, want string }{
		{`"42"`, "maxi:42"}, {`["42","43"]`, "maxi:42"}, {`42`, "maxi:42"}, {`[]`, ""}, {`null`, ""}, {`{"a":1}`, ""}, {`" "`, ""},
	} {
		n := Parse("gcn.notices.maxi.gsc.unknown", []byte(`{"mission":"MAXI","id":`+c.id+`}`))
		if n.EventKey != c.want || n.ParseError != "" {
			t.Errorf("id %s: key %q (%s), want %q", c.id, n.EventKey, n.ParseError, c.want)
		}
	}
	n := Parse("gcn.notices.fermi.lat.flare", []byte(`{"mission":"Fermi","event_name":"OQ 334"}`))
	if n.EventKey != "fermi:OQ 334" {
		t.Errorf("should fall back to the event name, got %q", n.EventKey)
	}
}

func TestErrorShapes(t *testing.T) {
	for _, c := range []struct {
		src  string
		want float64
	}{{`0.5`, 0.5}, {`[0.5]`, 0.5}, {`[0.5,0.8,0]`, 0.8}, {`[3,1,170]`, 3}} {
		n := Parse("gcn.notices.x.y", []byte(`{"ra":1,"dec":2,"ra_dec_error":`+c.src+`}`))
		wantPos(t, n, 1, 2, c.want)
	}
	n := Parse("gcn.notices.maxi.gsc.unknown", []byte(`{"ra":10,"dec":0,"rectangular_error_corners":[[9,1],[9,-1],[11,-1],[11,1]]}`))
	if n.ErrorDeg == nil || math.Abs(*n.ErrorDeg-math.Sqrt2) > 0.001 {
		t.Fatalf("corners should give the farthest corner: %+v", n)
	}
}

// Super-Kamiokande counts right ascension from -180 to 180.
func TestNegativeRightAscension(t *testing.T) {
	n := Parse("gcn.notices.superk.sn_alert", []byte(`{"mission":"Super-Kamiokande","id":"SN.1","ra":-113.75,"dec":39.75,"ra_dec_error":0.5}`))
	if n.ParseError != "" {
		t.Fatal(n.ParseError)
	}
	wantPos(t, n, 246.25, 39.75, 0.5)
}

func TestBadPositionIsDroppedAndSaid(t *testing.T) {
	for _, s := range []string{`"ra":361,"dec":0`, `"ra":-181,"dec":0`, `"ra":10,"dec":-91`, `"ra":"x","dec":1`, `"ra":1`} {
		n := Parse("gcn.notices.x.y", []byte(`{`+s+`,"id":"1"}`))
		if n.RA != nil || n.Dec != nil {
			t.Errorf("%s: kept a bad position", s)
		}
		if n.ParseError == "" {
			t.Errorf("%s: said nothing", s)
		}
		if n.EventKey == "" {
			t.Errorf("%s: a bad position should not lose the rest", s)
		}
	}
}

func TestTimes(t *testing.T) {
	want := time.Date(2024, 8, 24, 2, 14, 40, 430e6, time.UTC)
	for _, s := range []string{"2024-08-24T02:14:40.43", "2024-08-24T02:14:40.43Z", "2024-08-24 02:14:40.430000+00:00", "2024-08-24T07:44:40.43+05:30"} {
		got, err := ParseTime(s)
		if err != nil || !got.Equal(want) {
			t.Errorf("%s: %v %v", s, got, err)
		}
	}
	for _, s := range []string{"", "yesterday", "0001-01-01T00:00:00Z", "99999-01-01T00:00:00Z"} {
		if _, err := ParseTime(s); err == nil {
			t.Errorf("%q should fail", s)
		}
	}
}

func TestLeapSecond(t *testing.T) {
	got, err := ParseTime("2016-12-31T23:59:60.5Z")
	if err != nil || !got.Equal(time.Date(2017, 1, 1, 0, 0, 0, 500e6, time.UTC)) {
		t.Fatalf("%v %v", got, err)
	}
}

func TestHeartbeat(t *testing.T) {
	if !IsHeartbeat("gcn.heartbeat") || IsHeartbeat("gcn.circulars") {
		t.Fatal()
	}
}

func TestRubbishIsKeptWithAReason(t *testing.T) {
	for _, s := range []string{"", "{", "[]", "null", "<a>", "<a/>", "hello", "\x00\x00", `{"id":"a\u0000b"}`, `{"ra":1e400,"dec":1}`} {
		n := Parse("gcn.notices.fermi.gbm.trigger", []byte(s))
		if n.Mission != "Fermi" {
			t.Errorf("%q: the topic still tells the mission, got %q", s, n.Mission)
		}
		if n.ParseError == "" && !strings.Contains(s, "u0000") {
			t.Errorf("%q: no reason given", s)
		}
		checkStorable(t, n)
	}
}

func checkStorable(t testing.TB, n Notice) {
	t.Helper()
	for _, s := range []string{n.Mission, n.Instrument, n.Kind, n.EventKey, n.EventName, n.AlertType, n.Title, n.ParseError, n.Format} {
		if !utf8.ValidString(s) || strings.ContainsRune(s, 0) || len(s) > 500 {
			t.Fatalf("PostgreSQL would refuse %q", s)
		}
	}
	for _, f := range []*float64{n.RA, n.Dec, n.ErrorDeg, n.FAR} {
		if f != nil && (math.IsNaN(*f) || math.IsInf(*f, 0)) {
			t.Fatal("not a number")
		}
	}
	for _, d := range []*time.Time{n.TriggerTime, n.AlertTime} {
		if d != nil && (d.Year() < 1900 || d.Year() > 2200) {
			t.Fatalf("time %v", d)
		}
	}
}

func FuzzParse(f *testing.F) {
	files, _ := filepath.Glob("testdata/*.*")
	for _, p := range files {
		b, _ := os.ReadFile(p)
		f.Add("gcn.notices.fermi.gbm.trigger", b)
		f.Add("igwn.gwalert", b)
		f.Add("gcn.circulars", b)
	}
	f.Fuzz(func(t *testing.T, topic string, b []byte) { checkStorable(t, Parse(topic, b)) })
}

// NASA's own examples. They are not copied into this repository;
// scripts/nasa-examples.sh downloads them and sets NASA_EXAMPLES.
func TestNASAExamples(t *testing.T) {
	dir := os.Getenv("NASA_EXAMPLES")
	if dir == "" {
		t.Skip("NASA_EXAMPLES is not set")
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.example.json"))
	if len(files) < 40 {
		t.Fatalf("only %d examples in %s", len(files), dir)
	}
	seen := 0
	for _, p := range files {
		name := filepath.Base(p)
		if strings.HasPrefix(name, "core__") || strings.HasPrefix(name, "heasarc__") {
			continue // building blocks, not alerts
		}
		seen++
		b, _ := os.ReadFile(p)
		topic := "gcn.notices." + strings.ReplaceAll(strings.Split(name, ".")[0], "__", ".")
		n := Parse(topic, b)
		if name == "adapt__alert.test.example.json" {
			// NASA's example has the date 2000-00-00, which no calendar has.
			if !strings.Contains(n.ParseError, "2000-00-00") || n.RA == nil {
				t.Errorf("%s: %+v", name, n)
			}
			continue
		}
		if n.ParseError != "" || n.Mission == "" || n.Kind == KindOther {
			t.Errorf("%s: mission %q kind %q error %q", name, n.Mission, n.Kind, n.ParseError)
		}
		if n.EventKey == "" && name != "boom__alert.example.json" { // that one has no id
			t.Errorf("%s: no event key", name)
		}
		if strings.Contains(string(b), "\n  \"ra\":") && n.RA == nil {
			t.Errorf("%s: position lost", name)
		}
		if strings.Contains(strings.ToLower(name), "retraction") && n.AlertType != Retraction {
			t.Errorf("%s: read as %q", name, n.AlertType)
		}
		checkStorable(t, n)
	}
	t.Logf("%d examples read", seen)
}
