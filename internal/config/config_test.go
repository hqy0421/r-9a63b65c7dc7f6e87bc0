package config

import (
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse([]byte("auth:\n  userlist: users.txt\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PoolMode != ModeTransaction || cfg.Pool.DefaultSize != 20 || cfg.Pool.QueryWaitTimeout.Duration != 30*time.Second {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
	if cfg.Pool.MaxClientPipeline != DefaultMaxClientPipeline || cfg.Pool.MaxClientBufferBytes != DefaultMaxClientBufferBytes {
		t.Fatalf("backpressure defaults not applied: pipeline=%d buffer=%d", cfg.Pool.MaxClientPipeline, cfg.Pool.MaxClientBufferBytes)
	}
}

func TestClientBackpressureSettings(t *testing.T) {
	cfg, err := Parse([]byte(`
auth: {method: trust}
pool: {max_client_pipeline: 16, max_client_buffer_bytes: 64KB}
`))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.PoolFor("db")
	if s.MaxClientPipeline != 16 || s.MaxClientBufferBytes != 64*1024 {
		t.Fatalf("PoolFor did not carry backpressure settings: %+v", s)
	}
}

func TestByteSizeParsing(t *testing.T) {
	cases := map[string]int64{
		"4096": 4096,
		"1B":   1,
		"1KB":  1 << 10,
		"1KiB": 1 << 10,
		"1MB":  1 << 20,
		"2MB":  2 << 20,
		"1GB":  1 << 30,
		"1TB":  1 << 40,
	}
	for in, want := range cases {
		var s ByteSize
		if err := yamlUnmarshal(&s, in); err != nil {
			t.Errorf("parse %q: %v", in, err)
			continue
		}
		if int64(s) != want {
			t.Errorf("parse %q = %d, want %d", in, s, want)
		}
	}
	for _, bad := range []string{"abc", "1XB", "\"\""} {
		var s ByteSize
		if err := yamlUnmarshal(&s, bad); err == nil {
			t.Errorf("parse %q: want error, got %d", bad, s)
		}
	}
}

func yamlUnmarshal(out *ByteSize, value string) error {
	return yaml.Unmarshal([]byte(value), out)
}

func TestClientBackpressureValidation(t *testing.T) {
	cases := map[string]string{
		"auth: {method: trust}\npool: {max_client_pipeline: -1}":     "max_client_pipeline",
		"auth: {method: trust}\npool: {max_client_buffer_bytes: -1}": "max_client_buffer_bytes",
	}
	for data, want := range cases {
		if _, err := Parse([]byte(data)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) err = %v, want it to mention %q", data, err, want)
		}
	}
}

func TestPoolFor(t *testing.T) {
	cfg, err := Parse([]byte(`
pool_mode: transaction
auth: {method: trust}
pool: {default_size: 10, min_size: 2, query_wait_timeout: 5s}
databases:
  big: {pool_size: 50, pool_mode: session}
  alias: {dbname: real}
`))
	if err != nil {
		t.Fatal(err)
	}
	if s := cfg.PoolFor("other"); s.MaxSize != 10 || s.Mode != ModeTransaction || s.ServerDB != "other" || s.QueryWaitTimeout != 5*time.Second {
		t.Fatalf("defaults: %+v", s)
	}
	if s := cfg.PoolFor("big"); s.MaxSize != 50 || s.Mode != ModeSession || s.MinSize != 2 {
		t.Fatalf("override: %+v", s)
	}
	if s := cfg.PoolFor("alias"); s.ServerDB != "real" {
		t.Fatalf("alias: %+v", s)
	}
}

func TestValidate(t *testing.T) {
	cases := map[string]string{
		"pool_mode: statement\nauth: {method: trust}":                 "pool_mode",
		"server: {sslmode: maybe}\nauth: {method: trust}":             "sslmode",
		"auth: {method: password}":                                    "auth.method",
		"auth: {method: md5}":                                         "userlist",
		"auth: {method: trust}\nclient_tls: {cert_file: a}":           "set together",
		"auth: {method: trust}\npool: {default_size: 0}":              "default_size",
		"auth: {method: trust}\ndatabases: {x: {pool_mode: y}}":       "databases.x",
		"auth: {method: trust}\npool: {query_wait_timeout: soon}":     "time",
		"auth: {method: trust}\nclient_tls: {required: true}":         "required",
		"auth: {method: trust}\npool: {default_size: 5, min_size: 6}": "min_size",
		"auth: {method: trust}\ndatabases: {x: {pool_size: -1}}":      "negative",
	}
	for data, want := range cases {
		_, err := Parse([]byte(data))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) err = %v, want it to mention %q", data, err, want)
		}
	}
}

func TestResolve(t *testing.T) {
	cfg := &Config{path: "/etc/pgmux/pgmux.yaml"}
	if got := cfg.Resolve("users.txt"); got != "/etc/pgmux/users.txt" {
		t.Fatalf("Resolve = %q", got)
	}
	if got := cfg.Resolve("/abs/users.txt"); got != "/abs/users.txt" {
		t.Fatalf("Resolve = %q", got)
	}
}
