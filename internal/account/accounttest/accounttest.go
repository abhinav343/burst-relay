// Package accounttest makes passes for tests, the way the accounts service
// does. The relay itself can only check them.
package accounttest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Signer stands in for the accounts service.
type Signer struct {
	t   testing.TB
	Key *ecdsa.PrivateKey
	der []byte
}

// New makes a signer with a key of its own.
func New(t testing.TB) *Signer {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&k.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return &Signer{t, k, der}
}

// Public is the key as it goes into BURST_ACCOUNT_KEYS.
func (s *Signer) Public() string { return base64.StdEncoding.EncodeToString(s.der) }

// Claims are those of a good pass.
func Claims(owner, scope string, at time.Time) jwt.MapClaims {
	return jwt.MapClaims{"iss": "burst-accounts", "aud": "burst-relay", "sub": owner, "scope": scope, "iat": at.Unix(), "exp": at.Add(10 * time.Minute).Unix()}
}

// Sign signs any claims with any method.
func (s *Signer) Sign(m jwt.SigningMethod, key any, c jwt.MapClaims) string {
	s.t.Helper()
	tok := jwt.NewWithClaims(m, c)
	sum := sha256.Sum256(s.der)
	tok.Header["kid"] = hex.EncodeToString(sum[:8])
	out, err := tok.SignedString(key)
	if err != nil {
		s.t.Fatal(err)
	}
	return out
}

// Pass makes a good pass.
func (s *Signer) Pass(owner, scope string, at time.Time) string {
	s.t.Helper()
	return s.Sign(jwt.SigningMethodES256, s.Key, Claims(owner, scope, at))
}
