package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestKeyIsChangedIntoAPass(t *testing.T) {
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.Method+" "+r.URL.Path)
		switch who := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "); {
		case r.URL.Path == "/account/keys/token" && who == "brk_right":
			io.WriteString(w, `{"token":"a-pass","expires_in":600}`)
		case r.URL.Path == "/v1/subscriptions" && (who == "a-pass" || who == "the-token"):
			io.WriteString(w, `{"subscriptions":[]}`)
		default:
			w.WriteHeader(401)
			io.WriteString(w, `{"error":"wrong or missing key"}`)
		}
	}))
	defer srv.Close()
	old := *httpAddr
	*httpAddr = srv.URL + "/"
	defer func() { *httpAddr = old }()

	for _, c := range []struct{ key, token, want, asked string }{
		{"brk_right", "", "", "POST /account/keys/token, GET /v1/subscriptions"},
		{"brk_right", "the-token", "", "POST /account/keys/token, GET /v1/subscriptions"},
		{"brk_wrong", "the-token", "BURST_KEY: 401 Unauthorized: wrong or missing key", "POST /account/keys/token"},
		{"", "the-token", "", "GET /v1/subscriptions"},
		{"", "", "set BURST_KEY", ""},
	} {
		t.Setenv("BURST_KEY", c.key)
		t.Setenv("BURST_TOKEN", c.token)
		asked = nil
		var out bytes.Buffer
		err := call(context.Background(), "GET", "/v1/subscriptions", nil, &out)
		if got := strings.Join(asked, ", "); got != c.asked {
			t.Errorf("%+v: it asked %q", c, got)
		}
		switch {
		case c.want == "" && (err != nil || !strings.Contains(out.String(), "subscriptions")):
			t.Errorf("%+v: got %v, %s", c, err, &out)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%+v: got %v", c, err)
		}
	}
}
