package sim

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/notice"
)

func TestMadeUpAlertsAreReadable(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	types := map[string]int{}
	for id := range 500 {
		first := ""
		for i, m := range Event(r, id, time.Now()) {
			n := notice.Parse(m.Topic, m.Value)
			if n.ParseError != "" || n.EventKey == "" {
				t.Fatalf("%s: %+v\n%s", m.Topic, n, m.Value)
			}
			if i == 0 {
				first = n.EventKey
			} else if n.Kind != notice.KindCircular && n.EventKey != first {
				t.Fatalf("%q and %q should be one event", first, n.EventKey)
			}
			types[n.AlertType]++
		}
	}
	if types["initial"] == 0 || types["update"] == 0 || types["retraction"] == 0 {
		t.Fatal(types)
	}
}
