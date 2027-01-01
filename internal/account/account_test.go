package account

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/abhinav343/burst-relay/internal/account/accounttest"
)

const ann = "0b9c1f0e-6a52-4c5e-9a39-0e6a1f4f7c11"

var now = time.Date(2027, 1, 10, 16, 0, 0, 0, time.UTC)

func TestCheck(t *testing.T) {
	s, other := accounttest.New(t), accounttest.New(t)
	k, err := ParseKeys(s.Public())
	if err != nil {
		t.Fatal(err)
	}
	es := jwt.SigningMethodES256
	with := func(name string, v any) string {
		c := accounttest.Claims(ann, Receivers, now)
		if c[name] = v; v == nil {
			delete(c, name)
		}
		return s.Sign(es, s.Key, c)
	}
	good := s.Pass(ann, Receivers, now)
	part := strings.Split(good, ".")
	body, _ := base64.RawURLEncoding.DecodeString(part[1])
	ben := base64.RawURLEncoding.EncodeToString([]byte(strings.Replace(string(body), ann, "0b9c1f0e-6a52-4c5e-9a39-0e6a1f4f7c12", 1)))
	der, _ := base64.StdEncoding.DecodeString(s.Public())
	claims := accounttest.Claims(ann, Receivers, now)
	for _, c := range []struct {
		what, pass string
		ok         bool
	}{
		{"good", good, true},
		{"about to end, clocks 29 s apart", s.Pass(ann, Receivers, now.Add(-10*time.Minute-29*time.Second)), true},
		{"ended 31 s ago", s.Pass(ann, Receivers, now.Add(-10*time.Minute-31*time.Second)), false},
		{"made in the future", s.Pass(ann, Receivers, now.Add(time.Minute)), false},
		{"not signed", s.Sign(jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, claims), false},
		{"signed with the public key as a password", s.Sign(jwt.SigningMethodHS256, der, claims), false},
		{"signed by someone else who uses our key's name", s.Sign(es, other.Key, claims), false},
		{"signed by someone else", other.Pass(ann, Receivers, now), false},
		{"another person written in", part[0] + "." + ben + "." + part[2], false},
		{"signature cut off", part[0] + "." + part[1] + ".", false},
		{"wrong issuer", with("iss", "someone"), false},
		{"for another service", with("aud", "someone"), false},
		{"no end", with("exp", nil), false},
		{"no start", with("iat", nil), false},
		{"lasts an hour", with("exp", now.Add(time.Hour).Unix()), false},
		{"no person", with("sub", nil), false},
		{"person is not an account id", with("sub", "' OR 1=1"), false},
		{"no scope", with("scope", nil), false},
		{"unknown scope", with("scope", "everything"), false},
		{"empty", "", false},
		{"nonsense", "a.b.c", false},
	} {
		p, err := k.Check(c.pass, now)
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", c.what, err)
		}
		if want := (Pass{ann, Receivers}); c.ok && p != want || !c.ok && p != (Pass{}) {
			t.Errorf("%s: %+v", c.what, p)
		}
	}
}

// This is how a key is replaced without signing anybody out.
func TestOldAndNewKey(t *testing.T) {
	before, after := accounttest.New(t), accounttest.New(t)
	k, err := ParseKeys(before.Public() + ", " + after.Public())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []*accounttest.Signer{before, after} {
		if p, err := k.Check(s.Pass(ann, Remove, now), now); err != nil || p != (Pass{ann, Remove}) {
			t.Error(p, err)
		}
	}
}

func TestParseKeys(t *testing.T) {
	if k, err := ParseKeys(" "); k != nil || err != nil {
		t.Error("no keys means accounts are off:", k, err)
	}
	if _, err := (*Keys)(nil).Check(accounttest.New(t).Pass(ann, Receivers, now), now); err == nil {
		t.Error("a pass was good although accounts are off")
	}
	good := accounttest.New(t)
	for _, s := range []string{"," + good.Public(), good.Public() + " ,", ",," + good.Public() + ",,"} { // somebody took a key out by hand
		k, err := ParseKeys(s)
		if err != nil {
			t.Fatal("a comma too many stops the relay:", err)
		}
		if _, err := k.Check(good.Pass(ann, Receivers, now), now); err != nil {
			t.Error(err)
		}
	}
	if k, err := ParseKeys(" , "); k != nil || err != nil {
		t.Error("only commas are no keys:", k, err)
	}
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	der, _ := x509.MarshalPKIXPublicKey(&p384.PublicKey)
	private, _ := x509.MarshalPKCS8PrivateKey(accounttest.New(t).Key)
	for what, s := range map[string]string{"nonsense": "hello", "wrong curve": base64.StdEncoding.EncodeToString(der), "one of two": accounttest.New(t).Public() + ",x"} {
		if _, err := ParseKeys(s); err == nil {
			t.Error(what, "was taken")
		}
	}
	secret := base64.StdEncoding.EncodeToString(private)
	if _, err := ParseKeys(secret); err == nil || strings.Contains(err.Error(), secret[:20]) {
		t.Error("the private key was taken, or shown:", err)
	}
}
