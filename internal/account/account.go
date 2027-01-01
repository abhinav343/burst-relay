// Package account checks the passes that the accounts service signs. The relay
// has the public key in its settings and never asks that service anything, so
// alerts keep going out when it is down.
package account

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// What a pass is good for.
const (
	Receivers = "receivers" // manage the account's own receivers
	Remove    = "remove"    // delete everything the account has here
)

const (
	longest = 10 * time.Minute
	leeway  = 30 * time.Second // two clocks are never quite the same
)

// Pass says who somebody is and what they may do.
type Pass struct{ Owner, Scope string }

// Keys are the public keys of the accounts service. Nil means accounts are off.
type Keys struct{ byName map[string]*ecdsa.PublicKey }

// ParseKeys reads public keys in base64, with commas between them. More than
// one is for the time when a key is being replaced.
func ParseKeys(s string) (*Keys, error) {
	k := &Keys{map[string]*ecdsa.PublicKey{}}
	for i, one := range strings.Split(s, ",") {
		if one = strings.TrimSpace(one); one == "" {
			continue // a comma that was left over must not stop the relay
		}
		der, err := base64.StdEncoding.DecodeString(one)
		if err != nil {
			return nil, fmt.Errorf("key %d is not base64", i+1)
		}
		p, err := x509.ParsePKIXPublicKey(der)
		if err != nil {
			return nil, fmt.Errorf("key %d is not a public key", i+1)
		}
		ec, ok := p.(*ecdsa.PublicKey)
		if !ok || ec.Curve != elliptic.P256() {
			return nil, fmt.Errorf("key %d is not of the kind P-256", i+1)
		}
		sum := sha256.Sum256(der)
		k.byName[hex.EncodeToString(sum[:8])] = ec
	}
	if len(k.byName) == 0 {
		return nil, nil
	}
	return k, nil
}

type claims struct {
	Scope string `json:"scope"`
	jwt.RegisteredClaims
}

var accountID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// Check reads a pass. The error says what is wrong with it, for the log of
// whoever is looking for a fault. The person who sent it need not know.
func (k *Keys) Check(pass string, now time.Time) (Pass, error) {
	if k == nil {
		return Pass{}, errors.New("accounts are off")
	}
	var c claims
	_, err := jwt.NewParser(
		jwt.WithValidMethods([]string{"ES256"}), // the pass does not get to choose
		jwt.WithIssuer("burst-accounts"), jwt.WithAudience("burst-relay"),
		jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithLeeway(leeway),
		jwt.WithTimeFunc(func() time.Time { return now }),
	).ParseWithClaims(pass, &c, func(t *jwt.Token) (any, error) {
		name, _ := t.Header["kid"].(string)
		if p := k.byName[name]; p != nil {
			return p, nil
		}
		return nil, errors.New("signed with an unknown key")
	})
	switch {
	case err != nil:
		return Pass{}, err
	case c.IssuedAt == nil || c.ExpiresAt.Sub(c.IssuedAt.Time) > longest:
		return Pass{}, errors.New("lasts too long")
	case !accountID.MatchString(c.Subject):
		return Pass{}, errors.New("is not for an account")
	case c.Scope != Receivers && c.Scope != Remove:
		return Pass{}, errors.New("is for something unknown")
	}
	return Pass{c.Subject, c.Scope}, nil
}
