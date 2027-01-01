// Package config reads the settings.
package config

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/abhinav343/burst-relay/internal/account"
	"github.com/abhinav343/burst-relay/notice"
)

// Config is everything the service can be told.
type Config struct {
	DatabaseURL  string
	HTTPAddr     string
	GRPCAddr     string
	Token        string
	AllowPrivate bool
	Proxy        bool          // behind a proxy that says who everybody is
	Accounts     *account.Keys // nil means that people cannot have accounts

	ClientID, ClientSecret string
	Domain, Group          string
	Topics                 []string
	Brokers                []string
	TokenURL               string
	Insecure               bool
	OnlyNew                bool
	SilentAfter            time.Duration // no heartbeat for this long means the line is silent
}

// LoadFile reads NAME=value lines into the environment. Names that are set
// already win. A missing file is fine.
func LoadFile(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(strings.TrimPrefix(sc.Text(), "\uFEFF"))
		if line == "" || line[0] == '#' {
			continue
		}
		name, v, ok := strings.Cut(line, "=")
		name = strings.TrimSpace(name)
		if !ok || name == "" {
			return fmt.Errorf("%s line %d: want NAME=value", path, n) // do not print the line: it may hold a secret
		}
		v = strings.TrimSpace(v)
		if len(v) > 1 && (v[0] == '"' || v[0] == '\'') && v[len(v)-1] == v[0] {
			v = v[1 : len(v)-1]
		}
		if _, set := os.LookupEnv(name); !set {
			os.Setenv(name, v)
		}
	}
	return sc.Err()
}

func env(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

func list(name string) (out []string) {
	for _, s := range strings.Split(os.Getenv(name), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// FromEnv reads the settings and says what is wrong with them.
func FromEnv() (Config, error) {
	var errs []error
	yes := func(name string) bool {
		switch strings.ToLower(env(name, "no")) {
		case "1", "yes", "true":
			return true
		case "0", "no", "false":
			return false
		}
		errs = append(errs, fmt.Errorf("%s must be yes or no", name))
		return false
	}
	keys, err := account.ParseKeys(env("BURST_ACCOUNT_KEYS", ""))
	if err != nil {
		errs = append(errs, fmt.Errorf("BURST_ACCOUNT_KEYS: %w", err))
	}
	c := Config{
		Accounts:    keys,
		DatabaseURL: env("DATABASE_URL", ""), HTTPAddr: env("BURST_HTTP", "127.0.0.1:8088"), GRPCAddr: env("BURST_GRPC", "127.0.0.1:9088"),
		Token: env("BURST_TOKEN", ""), AllowPrivate: yes("BURST_ALLOW_PRIVATE_WEBHOOKS"), Proxy: yes("BURST_PROXY"),
		ClientID: env("GCN_CLIENT_ID", ""), ClientSecret: env("GCN_CLIENT_SECRET", ""), Domain: env("GCN_DOMAIN", "gcn.nasa.gov"),
		Group: env("GCN_GROUP", "burst-relay"), Topics: list("GCN_TOPICS"), Brokers: list("GCN_BROKERS"), TokenURL: env("GCN_TOKEN_URL", ""),
		Insecure: yes("GCN_INSECURE"), OnlyNew: yes("GCN_ONLY_NEW"),
	}
	if len(c.Topics) > 0 && !slices.ContainsFunc(c.Topics, func(t string) bool { return !notice.IsHeartbeat(t) }) {
		errs = append(errs, errors.New("GCN_TOPICS needs a topic with alerts; the heartbeat is always read"))
	}
	if c.SilentAfter, err = time.ParseDuration(env("BURST_SILENT_AFTER", "30s")); err != nil || c.SilentAfter < 3*time.Second {
		errs = append(errs, errors.New("BURST_SILENT_AFTER must be a time of at least 3s, such as 30s"))
	}
	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is not set"))
	}
	if (c.ClientID == "") != (c.ClientSecret == "") {
		errs = append(errs, errors.New("set both GCN_CLIENT_ID and GCN_CLIENT_SECRET, or neither"))
	}
	if c.Token != "" && len(c.Token) < 16 {
		errs = append(errs, errors.New("BURST_TOKEN must be at least 16 characters long"))
	}
	if c.Insecure && len(c.Brokers) == 0 {
		errs = append(errs, errors.New("GCN_INSECURE is only for a test broker named in GCN_BROKERS"))
	}
	return c, errors.Join(errs...)
}
