package gcn_test

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/abhinav343/burst-relay/gcn"
	"github.com/abhinav343/burst-relay/notice"
)

// Read alerts, and tell NASA about each one only after dealing with it.
func Example() {
	ctx := context.Background()
	c, err := gcn.New(gcn.Config{
		ClientID:     os.Getenv("GCN_CLIENT_ID"),
		ClientSecret: os.Getenv("GCN_CLIENT_SECRET"),
		Group:        "my-telescope", // keep it the same between runs
		Instance:     "roof",         // and this too
	})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	for {
		msgs, err := c.Poll(ctx, 100)
		if err != nil {
			log.Print(err)
		}
		for _, m := range msgs {
			n := notice.Parse(m.Topic, m.Value)
			fmt.Println(n.Title, n.AlertType)
		}
		if err := c.Commit(ctx, msgs); err != nil {
			log.Print(err)
		}
		c.Release()
	}
}
