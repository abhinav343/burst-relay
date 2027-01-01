package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "e")
	os.WriteFile(p, []byte("\uFEFF# note\r\nBT_A = one\r\nBT_B=\"two = 2\"\nBT_C=file\n\n"), 0o600)
	t.Setenv("BT_C", "already")
	for _, k := range []string{"BT_A", "BT_B"} {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
	if err := LoadFile(p); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("BT_A") != "one" || os.Getenv("BT_B") != "two = 2" || os.Getenv("BT_C") != "already" {
		t.Fatal(os.Getenv("BT_A"), os.Getenv("BT_B"), os.Getenv("BT_C"))
	}
	os.WriteFile(p, []byte("my-secret-value"), 0o600)
	if err := LoadFile(p); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("should complain without printing the line: %v", err)
	}
	if err := LoadFile(p + "missing"); err != nil {
		t.Fatal(err)
	}
}

func TestFromEnvSaysEverythingThatIsWrong(t *testing.T) {
	for k, v := range map[string]string{"DATABASE_URL": "", "GCN_CLIENT_ID": "x", "GCN_CLIENT_SECRET": "", "BURST_TOKEN": "short", "GCN_INSECURE": "maybe", "BURST_ACCOUNT_KEYS": "x"} {
		t.Setenv(k, v)
	}
	_, err := FromEnv()
	for _, want := range []string{"DATABASE_URL", "GCN_CLIENT_SECRET", "16 characters", "GCN_INSECURE", "BURST_ACCOUNT_KEYS: key 1"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s not mentioned: %v", want, err)
		}
	}
	t.Setenv("DATABASE_URL", "postgres://x")
	t.Setenv("GCN_CLIENT_ID", "")
	t.Setenv("BURST_TOKEN", "")
	t.Setenv("GCN_INSECURE", "")
	t.Setenv("BURST_ACCOUNT_KEYS", "")
	t.Setenv("GCN_TOPICS", " a, b,,")
	if c, err := FromEnv(); err != nil || len(c.Topics) != 2 || c.Topics[1] != "b" || c.Accounts != nil {
		t.Fatal(c, err)
	}
	t.Setenv("GCN_TOPICS", "gcn.heartbeat")
	if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), "GCN_TOPICS") {
		t.Error("only the heartbeat:", err)
	}
}
