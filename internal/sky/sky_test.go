package sky

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"
)

// testdata/astropy.json holds values worked out with Astropy.
func reference(t *testing.T) map[string][][]float64 {
	t.Helper()
	b, err := os.ReadFile("testdata/astropy.json")
	if err != nil {
		t.Fatal(err)
	}
	var m map[string][][]float64
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func at(unix float64) time.Time { return time.UnixMicro(int64(unix * 1e6)) }

func check(t *testing.T, name string, rows [][]float64, limit float64, f func(r []float64) (got, want float64)) {
	worst := 0.0
	for _, r := range rows {
		got, want := f(r)
		worst = math.Max(worst, math.Abs(got-want))
	}
	t.Logf("%s: %d values, worst difference %.4f degrees", name, len(rows), worst)
	if len(rows) < 100 || worst > limit || math.IsNaN(worst) {
		t.Errorf("%s: worst difference %v, limit %v", name, worst, limit)
	}
}

func TestAgainstAstropy(t *testing.T) {
	m := reference(t)
	check(t, "separation", m["separation"], 1e-5, func(r []float64) (float64, float64) { return Separation(r[0], r[1], r[2], r[3]), r[4] })
	check(t, "altitude", m["altitude"], 0.05, func(r []float64) (float64, float64) {
		return Altitude(at(r[0]), r[1], r[2], r[3], r[4]), r[5]
	})
	check(t, "sun", m["sun"], 0.05, func(r []float64) (float64, float64) { return SunAltitude(at(r[0]), r[1], r[2]), r[3] })
}

func TestSeparationEdges(t *testing.T) {
	if d := Separation(359.9, 0, 0.1, 0); math.Abs(d-0.2) > 1e-9 {
		t.Errorf("across zero: %v", d)
	}
	if d := Separation(0, 90, 180, 90); d > 1e-9 {
		t.Errorf("the pole is one point: %v", d)
	}
	if d := Separation(10, 20, 190, -20); math.Abs(d-180) > 1e-6 {
		t.Errorf("opposite points: %v", d)
	}
}

func TestFirstVisible(t *testing.T) {
	// The Pole Star from the North Pole region in January: always up, always dark.
	jan := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	if got, ok := FirstVisible(jan, time.Hour, 85, 0, 37.95, 89.26, 30, -12); !ok || !got.Equal(jan) {
		t.Errorf("polar night: %v %v", got, ok)
	}
	// The same star never rises in the far south.
	if _, ok := FirstVisible(jan, 24*time.Hour, -60, 0, 37.95, 89.26, 0, 90); ok {
		t.Error("seen from the far south")
	}
	// At noon it is not dark, but it will be within a day.
	noon := time.Date(2027, 3, 20, 7, 0, 0, 0, time.UTC) // about noon in India
	if _, ok := FirstVisible(noon, time.Hour, 32.78, 78.96, 83.6, 22, 30, -12); ok {
		t.Error("seen in daylight")
	}
	got, ok := FirstVisible(noon, 24*time.Hour, 32.78, 78.96, 83.6, 22, 30, -12)
	if !ok || SunAltitude(got, 32.78, 78.96) > -12 || Altitude(got, 32.78, 78.96, 83.6, 22) < 30 {
		t.Errorf("%v %v", got, ok)
	}
}
