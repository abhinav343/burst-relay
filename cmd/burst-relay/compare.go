package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/internal/config"
	"github.com/abhinav343/burst-relay/internal/store"
)

// compare reads what NASA has from the last hours and looks for each alert in
// our store. It changes nothing on either side. The answer is the code to end
// with: 0 if everything is there, 1 if something is missing, and 2 if it could
// not find out.
func compare(ctx context.Context, cfg config.Config, args []string) int {
	fs := flag.NewFlagSet("compare", flag.ExitOnError) // ends with 2 as well
	since := fs.Duration("since", 24*time.Hour, "how far to look back")
	wait := fs.Duration("wait", 30*time.Second, "how long to give the relay for alerts that have only just come")
	fs.Parse(args)
	err := errors.New("GCN_CLIENT_ID is not set")
	n := 0
	switch {
	case fs.NArg() > 0 || *since <= 0:
		err = errors.New("usage: burst-relay compare [-since 24h] [-wait 30s]")
	case cfg.ClientID != "":
		n, err = missing(ctx, cfg, time.Now().Add(-*since), *wait)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "could not compare:", err)
		return 2
	}
	return min(n, 1)
}

// missing prints the comparison and returns how many alerts we do not have.
func missing(ctx context.Context, cfg config.Config, from time.Time, wait time.Duration) (int, error) {
	octx, cancel := context.WithTimeout(ctx, 30*time.Second)
	db, err := store.OpenToRead(octx, cfg.DatabaseURL)
	cancel()
	if err != nil {
		return 0, err
	}
	defer db.Close()

	var keys []store.Key
	sent := map[store.Key]time.Time{}
	err = gcn.Since(ctx, client(cfg), from, func(m gcn.Message) {
		k := store.Key{Topic: m.Topic, Partition: m.Partition, Offset: m.Offset, SHA256: sha256.Sum256(m.Value)}
		keys = append(keys, k)
		sent[k] = m.Time
	})
	if err != nil {
		return 0, err
	}
	gone, err := db.Missing(ctx, source(cfg), keys)
	for end := time.Now().Add(wait); err == nil && len(gone) > 0 && time.Now().Before(end); {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Second):
		}
		gone, err = db.Missing(ctx, source(cfg), gone)
	}
	if err != nil {
		return 0, err
	}
	fmt.Printf("NASA %d, stored %d, missing %d\n", len(keys), len(keys)-len(gone), len(gone))
	for _, k := range gone {
		fmt.Printf("  %s partition %d offset %d from %s, sha256 %x\n", k.Topic, k.Partition, k.Offset, sent[k].UTC().Format(time.RFC3339), k.SHA256)
	}
	return len(gone), nil
}
