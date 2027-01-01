package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"
)

// asBefore puts the sky maps of test alerts where older versions kept them.
func asBefore(t *testing.T, s *Store) {
	t.Helper()
	if _, err := s.pool.Exec(ctx, `WITH m AS (DELETE FROM test_maps RETURNING seq, raw)
		UPDATE notices n SET raw = m.raw FROM m WHERE m.seq = n.seq`); err != nil {
		t.Fatal(err)
	}
}

// apart lists the alerts whose original is in the table for test maps.
func apart(t *testing.T, s *Store) (seqs []int64) {
	t.Helper()
	if err := s.pool.QueryRow(ctx, `SELECT coalesce(array_agg(seq ORDER BY seq), '{}') FROM test_maps`).Scan(&seqs); err != nil {
		t.Fatal(err)
	}
	return seqs
}

// whole checks that the original of an alert is what came from NASA.
func whole(t *testing.T, s *Store, seq int64) {
	t.Helper()
	b, _, err := s.Raw(ctx, seq)
	if err != nil {
		t.Errorf("alert %d: %v", seq, err)
		return
	}
	var want []byte
	if err := s.pool.QueryRow(ctx, `SELECT sha256 FROM notices WHERE seq = $1`, seq).Scan(&want); err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(b) != [32]byte(want) {
		t.Errorf("alert %d: the original has changed", seq)
	}
	if x := must[Stored](t)(s.Notice(ctx, seq)); x.Size != len(b) {
		t.Errorf("alert %d: size %d, but it has %d bytes", seq, x.Size, len(b))
	}
}

func saveMaps(t *testing.T, s *Store, n int64) {
	t.Helper()
	for i := range n {
		must[int](t)(s.Save(ctx, []Incoming{withMap(i+1, true)}, t0))
	}
}

func TestRawFindsAMapInEitherTable(t *testing.T) {
	s := open(t)
	saveMaps(t, s, 1)
	asBefore(t, s)
	small := msg(4, "lvk:1", "initial", nil) // only a link to its map
	small.Notice.Test, small.Notice.HasSkymap = true, true
	must[int](t)(s.Save(ctx, []Incoming{withMap(2, true), withMap(3, false), small}, t0))
	if got := apart(t, s); len(got) != 1 || got[0] != 2 {
		t.Errorf("apart are %v, want only the large map of a test alert", got)
	}
	var left int
	if err := s.pool.QueryRow(ctx, `SELECT octet_length(raw) FROM notices WHERE seq = 2`).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d bytes are also in the first table, %v", left, err)
	}
	for seq := range int64(4) {
		whole(t, s, seq+1)
	}
	if n := must[int](t)(s.Save(ctx, []Incoming{withMap(1, true), withMap(2, true)}, t0)); n != 0 {
		t.Errorf("stored %d alerts twice", n)
	}
}

func TestMoveCanStopHalfway(t *testing.T) {
	s := open(t)
	saveMaps(t, s, 50)
	asBefore(t, s)
	cctx, stop := context.WithCancel(ctx)
	defer stop()
	type result struct {
		n   int64
		err error
	}
	over := make(chan result, 1)
	go func() {
		n, err := s.MoveTestMaps(cctx, 20, time.Hour)
		over <- result{n, err}
	}()
	for end := time.Now().Add(10 * time.Second); len(apart(t, s)) == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("nothing was moved")
		}
	}
	stop()
	select {
	case r := <-over:
		if r.n != 20 || !errors.Is(r.err, context.Canceled) {
			t.Errorf("moved %d, %v; want 20 and that it was stopped", r.n, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it did not stop")
	}
	if got := apart(t, s); len(got) != 20 || got[0] != 31 {
		t.Errorf("apart are %v, want the newest 20", got)
	}
	for seq := range int64(50) {
		whole(t, s, seq+1)
	}
	if n := must[int64](t)(s.MoveTestMaps(ctx, 20, 0)); n != 30 {
		t.Errorf("moved %d the second time, want the other 30", n)
	}
	if n := must[int64](t)(s.MoveTestMaps(ctx, 20, 0)); n != 0 || len(apart(t, s)) != 50 {
		t.Errorf("moved %d again, %d are apart", n, len(apart(t, s)))
	}
	for seq := range int64(50) {
		whole(t, s, seq+1)
	}
}

func TestMoveLeavesTheOthers(t *testing.T) {
	s := open(t)
	small := msg(3, "lvk:1", "initial", nil)
	small.Notice.Test, small.Notice.HasSkymap = true, true
	plain := withMap(4, true) // large, but not because of a map
	plain.Notice.HasSkymap = false
	must[int](t)(s.Save(ctx, []Incoming{withMap(1, false), withMap(2, true), small, plain}, t0))
	asBefore(t, s)
	if n := must[int64](t)(s.MoveTestMaps(ctx, 20, 0)); n != 1 {
		t.Errorf("moved %d, want 1", n)
	}
	if got := apart(t, s); len(got) != 1 || got[0] != 2 {
		t.Errorf("apart are %v, want only 2", got)
	}
	for seq := range int64(4) {
		whole(t, s, seq+1)
	}
}

// A row that somebody else holds must not stop the move, and comes later.
func TestMoveDoesNotWaitForARow(t *testing.T) {
	s := open(t)
	saveMaps(t, s, 5)
	asBefore(t, s)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT 1 FROM notices WHERE seq = 3 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if n := must[int64](t)(s.MoveTestMaps(cctx, 2, 0)); n != 4 {
		t.Errorf("moved %d, want the 4 that were free", n)
	}
	tx.Rollback(ctx)
	if n := must[int64](t)(s.MoveTestMaps(cctx, 2, 0)); n != 1 {
		t.Errorf("moved %d, want the last one", n)
	}
}

func TestSaveDuringTheMove(t *testing.T) {
	s := open(t)
	saveMaps(t, s, 200)
	asBefore(t, s)
	over := make(chan error, 1)
	go func() {
		n, err := s.MoveTestMaps(ctx, 20, 50*time.Millisecond)
		if err == nil && n != 200 {
			err = errors.New("it did not move all 200")
		}
		over <- err
	}()
	for end := time.Now().Add(10 * time.Second); len(apart(t, s)) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("nothing was moved")
		}
	}
	var slowest time.Duration
	during := 0
	for i := range int64(100) {
		began := time.Now()
		must[int](t)(s.Save(ctx, []Incoming{msg(1000+i, "", "initial", nil)}, t0))
		slowest = max(slowest, time.Since(began))
		if len(apart(t, s)) < 200 {
			during++
		}
	}
	if err := <-over; err != nil {
		t.Fatal(err)
	}
	t.Logf("%d of 100 alerts were saved during the move, the slowest in %v", during, slowest)
	if during == 0 {
		t.Error("the move was over too soon to tell anything")
	}
	if slowest > time.Second {
		t.Errorf("an alert waited %v", slowest)
	}
	if c := must[Counts](t)(s.Count(ctx, t0)); c.Notices != 300 {
		t.Errorf("%d alerts, want 300", c.Notices)
	}
}
