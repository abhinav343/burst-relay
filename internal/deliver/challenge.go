package deliver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/abhinav343/burst-relay/internal/store"
)

// question is the body of a check. The answer has to hold the same challenge.
type question struct {
	Type      string `json:"type,omitempty"`
	Challenge string `json:"challenge"`
}

// Challenge asks a receiver whether it wants alerts. Only a program that was
// written for it knows the answer, so nobody can aim the relay at a server of
// somebody else. The error never repeats what the other side said, or the
// relay could be used to read servers.
func (d *Deliverer) Challenge(ctx context.Context, sub store.Subscription) error {
	d.init()
	b := make([]byte, 16)
	rand.Read(b)
	want, now := hex.EncodeToString(b), time.Now().UTC()
	rep := post(ctx, d.hc, sub, fmt.Sprintf("%s_check_%d", sub.ID, now.UnixNano()), question{"challenge", want}, now)
	switch {
	case rep.status == 0:
		return rep.err
	case rep.status < 200 || rep.status > 299:
		return fmt.Errorf("the receiver answered %d", rep.status)
	}
	var a question
	said := strings.TrimSpace(rep.said)
	if said == want || json.Unmarshal([]byte(said), &a) == nil && a == (question{Challenge: want}) { // with a type, it only repeats what it hears
		return nil
	}
	return errors.New("the receiver did not send back the challenge")
}
