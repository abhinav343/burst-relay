// Gcn-sim pretends to be NASA's side of GCN on this computer, with made-up
// alerts, so that Burst Relay can be tried without an account.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/abhinav343/burst-relay/internal/sim"
)

func main() {
	broker := flag.Int("broker", 19092, "port for the Kafka broker")
	token := flag.Int("token", 19093, "port for the token page")
	gap := flag.Duration("gap", 8*time.Second, "average time between events")
	speed := flag.Float64("speed", 60, "how much faster than real life the alerts of one event follow each other")
	flag.Parse()
	if *speed <= 0 || *gap <= 0 {
		fmt.Fprintln(os.Stderr, "-gap and -speed must be above zero")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := sim.Start(sim.Options{Topics: sim.Topics, BrokerPort: *broker, TokenPort: *token})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer s.Close()
	fmt.Printf(`Stand-in for GCN is running. The alerts are made up. Settings for burst-relay:

GCN_CLIENT_ID=sim-client
GCN_CLIENT_SECRET=sim-secret
GCN_BROKERS=%s
GCN_TOKEN_URL=%s
GCN_INSECURE=yes
`, s.Broker, s.TokenURL)
	go s.Beat(ctx, time.Second)
	s.Play(ctx, rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1)), *gap, *speed)
}
