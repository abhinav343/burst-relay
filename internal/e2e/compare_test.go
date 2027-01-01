package e2e

import (
	"context"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abhinav343/burst-relay/internal/pgtest"
)

// compare runs the command with the relay's own settings.
func (x *system) compare(extra ...string) (string, int) {
	x.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, program, append([]string{"-env", "none", "compare", "-since", "1h"}, extra...)...)
	cmd.Env = append(os.Environ(), x.relay.Env...)
	b, _ := cmd.CombinedOutput()
	return string(b), cmd.ProcessState.ExitCode()
}

func (x *system) stored(n int) {
	x.Helper()
	x.until("every alert in the store", 20*time.Second, func() bool {
		m, err := x.relay.Status()
		return err == nil && m["notices"] == float64(n)
	})
}

// A member that joins the group would take topics away from the relay, and one
// with the relay's own name would throw it out.
func TestCompareLeavesTheGroupAlone(t *testing.T) {
	t.Parallel()
	x := newSystem(t, pgtest.URL(t))
	x.start()
	x.up()
	x.send(10)
	x.stored(10)

	kc, err := kgo.NewClient(kgo.SeedBrokers(x.sim.Broker))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	look := func() (kadm.DescribedGroup, kadm.OffsetResponses) {
		ctx, adm := context.Background(), kadm.NewClient(kc)
		l, err := adm.ListGroups(ctx)
		if err != nil {
			t.Fatal(err)
		}
		groups := l.Groups()
		if len(groups) != 1 {
			t.Fatalf("groups %v, want the relay's only", groups)
		}
		d, err := adm.DescribeGroups(ctx, groups...)
		if err != nil {
			t.Fatal(err)
		}
		offsets, err := adm.FetchOffsets(ctx, groups[0])
		if err != nil {
			t.Fatal(err)
		}
		return d[groups[0]], offsets
	}
	var group kadm.DescribedGroup
	var offsets kadm.OffsetResponses
	x.until("the relay to commit what it stored", 20*time.Second, func() bool {
		group, offsets = look()
		o, ok := offsets.Lookup(Topic, 0)
		return ok && o.At == 10 && len(group.Members) == 1
	})
	out, code := x.compare()
	if code != 0 || !strings.Contains(out, "NASA 10, stored 10, missing 0\n") {
		t.Errorf("ended with %d:\n%s", code, out)
	}
	group2, offsets2 := look()
	if !reflect.DeepEqual(offsets, offsets2) {
		t.Errorf("committed before %+v, after %+v", offsets, offsets2)
	}
	if !reflect.DeepEqual(group.Members, group2.Members) {
		t.Errorf("members before %+v, after %+v", group.Members, group2.Members)
	}
	x.send(1)
	x.stored(11)
}

func TestCompareListsWhatIsMissing(t *testing.T) {
	t.Parallel()
	db := pgtest.URL(t)
	x := newSystem(t, db)
	x.start()
	x.up()
	x.send(5)
	x.stored(5)
	x.relay.Kill()
	ctx := context.Background()
	c, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, `DELETE FROM notices WHERE kafka_offset = 3`); err != nil {
		t.Fatal(err)
	}
	out, code := x.compare("-wait", "0s")
	if code != 1 || !strings.Contains(out, "NASA 5, stored 4, missing 1\n") || !strings.Contains(out, Topic+" partition 0 offset 3 ") || strings.Count(out, "offset") != 1 {
		t.Errorf("ended with %d:\n%s", code, out)
	}

	// An alert that the relay stores a moment later is late and not missing.
	late := make(chan error, 1)
	go func() {
		time.Sleep(time.Second)
		late <- x.relay.Start("GCN_GROUP=again")
	}()
	out, code = x.compare("-wait", "20s")
	if err := <-late; err != nil {
		t.Fatal(err)
	}
	if code != 0 || !strings.Contains(out, "NASA 5, stored 5, missing 0\n") {
		t.Errorf("ended with %d:\n%s", code, out)
	}

	// Not being able to compare is neither "all there" nor "missing".
	x.sim.RefuseTokens.Store(true)
	if out, code = x.compare(); code != 2 || strings.Contains(out, "missing 0") {
		t.Errorf("without a token it ended with %d:\n%s", code, out)
	}
}
