package store

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/abhinav343/burst-relay/internal/pgtest"
)

func key(x Incoming) Key {
	return Key{Topic: x.Topic, Partition: x.Partition, Offset: x.Offset, SHA256: sha256.Sum256(x.Raw)}
}

func TestMissingFindsExactlyTheGap(t *testing.T) {
	s := open(t)
	var keys []Key
	var in []Incoming
	for i := range int64(10) {
		x := msg(i, "fermi:1", "initial", nil)
		keys = append(keys, key(x))
		if i != 4 {
			in = append(in, x)
		}
	}
	must[int](t)(s.Save(ctx, in, t0))
	if got := must[[]Key](t)(s.Missing(ctx, "test", keys)); !slices.Equal(got, keys[4:5]) {
		t.Errorf("missing %v, want only offset 4", got)
	}

	// The topic was rebuilt and has something else at this offset now.
	other := key(msg(7, "fermi:2", "initial", nil))
	if got := must[[]Key](t)(s.Missing(ctx, "test", []Key{keys[6], other})); !slices.Equal(got, []Key{other}) {
		t.Errorf("missing %v, want the one with another hash", got)
	}
	// What another broker sent does not count.
	if got := must[[]Key](t)(s.Missing(ctx, "elsewhere", keys)); !slices.Equal(got, keys) {
		t.Errorf("%d missing from another source, want all 10", len(got))
	}
	if got := must[[]Key](t)(s.Missing(ctx, "test", nil)); len(got) != 0 {
		t.Errorf("missing %v of nothing", got)
	}
}

// An original that the clean-up emptied is still an alert we have.
func TestAnEmptiedOriginalIsNotMissing(t *testing.T) {
	s := open(t)
	x := withMap(1, true)
	must[int](t)(s.Save(ctx, []Incoming{x}, t0))
	if n := must[int64](t)(s.DropTestMaps(ctx, t0.Add(time.Hour))); n != 1 {
		t.Fatalf("emptied %d", n)
	}
	if got := must[[]Key](t)(s.Missing(ctx, x.Source, []Key{key(x)})); len(got) != 0 {
		t.Errorf("missing %v", got)
	}
}

func TestOpenToReadChangesNothing(t *testing.T) {
	u := pgtest.URL(t)
	s, err := OpenToRead(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var there bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('notices') IS NOT NULL`).Scan(&there); err != nil || there {
		t.Errorf("it made the tables: %v, %v", there, err)
	}
	full, err := Open(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	if _, err := s.Save(ctx, []Incoming{msg(1, "fermi:1", "initial", nil)}, t0); err == nil {
		t.Error("it could store an alert")
	}
}
