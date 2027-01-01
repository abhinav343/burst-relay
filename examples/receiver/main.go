// Receives alerts from Burst Relay. Needs nothing but Go.
//
//	SECRET=whsec_... go run ./examples/receiver
package main

import (
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func main() {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(os.Getenv("SECRET"), "whsec_"))
	if err != nil || len(key) == 0 {
		log.Fatal("SECRET is not the secret the relay showed you")
	}
	var seen sync.Map // the relay sends an alert again if it is not sure that it arrived
	receive := func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		id, at := r.Header.Get("webhook-id"), r.Header.Get("webhook-timestamp")
		mac := hmac.New(sha256.New, key)
		fmt.Fprintf(mac, "%s.%s.%s", id, at, body)
		right := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
		sec, _ := strconv.ParseInt(at, 10, 64)
		if err != nil || !hmac.Equal([]byte(right), []byte(r.Header.Get("webhook-signature"))) || time.Since(time.Unix(sec, 0)).Abs() > 5*time.Minute {
			http.Error(w, "not from the relay, or an old call played again", 401)
			return
		}
		var m struct {
			Type, Challenge string
			Notice          struct{ Title string }
		}
		if err := json.Unmarshal(body, &m); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if m.Type == "challenge" { // the relay asks once whether you want alerts
			io.WriteString(w, m.Challenge)
		} else if _, again := seen.LoadOrStore(id, true); !again {
			fmt.Println(m.Notice.Title) // your telescope goes here
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:"+cmp.Or(os.Getenv("PORT"), "9000"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("listening on port", l.Addr().(*net.TCPAddr).Port)
	log.Fatal(http.Serve(l, http.HandlerFunc(receive)))
}
