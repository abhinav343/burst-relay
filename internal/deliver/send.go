package deliver

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/abhinav343/burst-relay/internal/store"
)

// Payload is the body of a webhook.
type Payload struct {
	Type string `json:"type"` // "notice" or "test"
	// Followed is true when the alert does not fit the filter by itself but is
	// about an event that was sent before.
	Followed bool         `json:"followed"`
	Notice   store.Stored `json:"notice"`
	// RawPath is where the relay serves the alert exactly as NASA sent it.
	RawPath string `json:"raw_path,omitempty"`
}

// Sign makes the signature described at standardwebhooks.com.
func Sign(secret, id string, at time.Time, body []byte) string {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		key = []byte(secret)
	}
	m := hmac.New(sha256.New, key)
	fmt.Fprintf(m, "%s.%d.", id, at.Unix())
	m.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(m.Sum(nil))
}

var errPrivate = errors.New("the address is on a private network")

// CheckURL refuses addresses the relay will never call.
func CheckURL(raw string, allowPrivate bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Hostname() == "" {
		return errors.New("not a web address")
	}
	if u.User != nil {
		return errors.New("put no user name or password in the address")
	}
	if u.Scheme != "https" && !(allowPrivate && u.Scheme == "http") {
		return errors.New("the address must start with https://")
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && !allowPrivate && !public(ip) {
		return errPrivate
	}
	return nil
}

var notPublic = func() (l []netip.Prefix) {
	for _, s := range []string{
		"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4",
		"64:ff9b::/96", "64:ff9b:1::/48", "100::/64", "2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20",
	} {
		l = append(l, netip.MustParsePrefix(s))
	}
	return l
}()

func public(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	for _, p := range notPublic {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// newClient makes an HTTP client that checks the address it is about to
// connect to, after the name was looked up. Checking the name alone is not
// enough, because the owner of a name can point it anywhere at any time.
func newClient(allowPrivate bool, timeout time.Duration) *http.Client {
	d := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	if !allowPrivate {
		d.Control = func(_, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil || !public(ap.Addr()) {
				return errPrivate
			}
			return nil
		}
	}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext:         d.DialContext, // no proxy: it would look the name up itself
			ForceAttemptHTTP2:   true,
			TLSHandshakeTimeout: timeout,
			MaxIdleConnsPerHost: 8,
			IdleConnTimeout:     time.Minute,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// reply is what a receiver said.
type reply struct {
	status     int
	retryAfter time.Duration
	err        error
	took       time.Duration
	said       string // the beginning of the answer
}

func post(ctx context.Context, hc *http.Client, sub store.Subscription, id string, what any, now time.Time) reply {
	body, err := json.Marshal(what)
	if err != nil {
		return reply{err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.URL, bytes.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "burst-relay")
	req.Header.Set("webhook-id", id)
	req.Header.Set("webhook-timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("webhook-signature", Sign(sub.Secret, id, now, body))
	start := time.Now()
	resp, err := hc.Do(req)
	r := reply{took: time.Since(start)}
	if err != nil {
		r.err = plain(err)
		return r
	}
	defer resp.Body.Close()
	said, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
	r.status, r.said = resp.StatusCode, string(said)
	if r.status < 200 || r.status > 299 {
		r.err = fmt.Errorf("the receiver answered %d %s", r.status, oneLine(r.said))
		if r.status >= 300 && r.status < 400 {
			r.err = fmt.Errorf("the receiver answered %d; redirects are not followed", r.status)
		}
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			r.retryAfter = min(time.Duration(s)*time.Second, time.Hour)
		}
	}
	return r
}

func oneLine(s string) string {
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "")
	return strings.Join(strings.Fields(s), " ")
}

// plain says in words why a call failed, without the long wrapping.
func plain(err error) error {
	var ne net.Error
	var dns *net.DNSError
	switch {
	case errors.Is(err, errPrivate):
		return errPrivate
	case errors.Is(err, context.Canceled):
		return err
	case errors.As(err, &dns):
		return errors.New("the receiver's name could not be found")
	case errors.As(err, &ne) && ne.Timeout():
		return errors.New("the receiver took too long")
	}
	// The rest gets fixed words, because Go's own can hold a piece of what the
	// other side said.
	var cert *tls.CertificateVerificationError
	var op *net.OpError
	switch {
	case errors.As(err, &cert):
		return errors.New("the receiver's HTTPS certificate is not valid")
	case errors.As(err, &op) && op.Op == "dial":
		return errors.New("could not connect to the receiver")
	case errors.As(err, &op), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("the receiver hung up without an answer")
	}
	return errors.New("the receiver did not answer as a web server does")
}
