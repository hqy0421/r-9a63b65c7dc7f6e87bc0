// Package config loads and watches the pgmux YAML configuration.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Pool modes.
const (
	ModeSession     = "session"
	ModeTransaction = "transaction"
)

// Per-client backpressure defaults. They bound the work and the buffered responses of one client,
// so a single pipelining client cannot exhaust the pooler's memory while other clients keep running.
const (
	// DefaultMaxClientPipeline is the default number of in-flight requests per client.
	DefaultMaxClientPipeline = 128
	// DefaultMaxClientBufferBytes is the default size, in bytes, of the response buffer per client.
	DefaultMaxClientBufferBytes = 1 << 20 // 1 MiB
)

// Duration is a time.Duration that YAML reads from strings such as "30s".
type Duration struct{ time.Duration }

// UnmarshalYAML parses a Go duration string.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	d.Duration = v
	return nil
}

// MarshalYAML writes the duration as a string.
func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

// ByteSize is a size in bytes that YAML reads from a plain integer ("4096") or a human-readable
// string such as "64KB", "1MB" or "2GB". Suffixed values use binary units (1KB = 1024 bytes); an
// optional trailing "B" is accepted ("1MiB" and "1MB" are both 1048576 bytes).
type ByteSize int64

// UnmarshalYAML parses an integer or a size with a unit suffix.
func (s *ByteSize) UnmarshalYAML(n *yaml.Node) error {
	var raw string
	switch n.Kind {
	case yaml.ScalarNode:
		raw = n.Value
	default:
		return fmt.Errorf("line %d: size must be a scalar", n.Line)
	}
	v, err := parseByteSize(raw)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*s = ByteSize(v)
	return nil
}

// MarshalYAML writes the size as a plain byte count.
func (s ByteSize) MarshalYAML() (any, error) { return int64(s), nil }

// parseByteSize parses a byte count, with optional binary unit suffixes.
func parseByteSize(raw string) (int64, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return 0, errors.New("empty size")
	}
	// Split the numeric prefix (an optional sign followed by digits) from the optional unit suffix.
	i := 0
	if i < len(text) && (text[i] == '+' || text[i] == '-') {
		i++
	}
	start := i
	for i < len(text) && text[i] >= '0' && text[i] <= '9' {
		i++
	}
	if i == start {
		return 0, fmt.Errorf("invalid size %q", raw)
	}
	num, err := strconv.ParseInt(text[:i], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q", raw)
	}
	unit := strings.ToUpper(strings.TrimSpace(text[i:]))
	mult := int64(1)
	switch unit {
	case "", "B":
	case "K", "KB", "KIB":
		mult = 1 << 10
	case "M", "MB", "MIB":
		mult = 1 << 20
	case "G", "GB", "GIB":
		mult = 1 << 30
	case "T", "TB", "TIB":
		mult = 1 << 40
	default:
		return 0, fmt.Errorf("unknown size unit %q", unit)
	}
	return num * mult, nil
}

// Config is the complete pgmux configuration.
type Config struct {
	Listen          string              `yaml:"listen"`
	AdminListen     string              `yaml:"admin_listen"`
	AdminReadOnly   bool                `yaml:"admin_read_only"`
	DashboardDir    string              `yaml:"dashboard_dir"`
	PoolMode        string              `yaml:"pool_mode"`
	ShutdownTimeout Duration            `yaml:"shutdown_timeout"`
	MaxClientConn   int                 `yaml:"max_client_conn"`
	Server          Server              `yaml:"server"`
	ClientTLS       ClientTLS           `yaml:"client_tls"`
	Auth            Auth                `yaml:"auth"`
	Pool            Pool                `yaml:"pool"`
	Databases       map[string]Database `yaml:"databases"`
	Users           map[string]User     `yaml:"users"`

	// path is the file the config came from. Relative paths in the config resolve against its folder.
	path string
}

// Server describes the Postgres server behind the pooler.
type Server struct {
	Host           string   `yaml:"host"`
	Port           int      `yaml:"port"`
	SSLMode        string   `yaml:"sslmode"`
	SSLRootCert    string   `yaml:"sslrootcert"`
	ConnectTimeout Duration `yaml:"connect_timeout"`
}

// ClientTLS configures TLS for client connections.
type ClientTLS struct {
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
	Required bool   `yaml:"required"`
}

// Enabled reports if the pooler accepts TLS from clients.
func (t ClientTLS) Enabled() bool { return t.CertFile != "" && t.KeyFile != "" }

// Auth configures client authentication.
type Auth struct {
	Method     string `yaml:"method"`
	Userlist   string `yaml:"userlist"`
	AuthUser   string `yaml:"auth_user"`
	AuthQuery  string `yaml:"auth_query"`
	AuthDBName string `yaml:"auth_dbname"`
}

// Pool holds the default pool settings.
type Pool struct {
	DefaultSize       int      `yaml:"default_size"`
	MinSize           int      `yaml:"min_size"`
	IdleTimeout       Duration `yaml:"idle_timeout"`
	MaxLifetime       Duration `yaml:"max_lifetime"`
	QueryWaitTimeout  Duration `yaml:"query_wait_timeout"`
	HealthCheckPeriod Duration `yaml:"health_check_period"`
	ResetQuery        string   `yaml:"reset_query"`
	// MaxClientPipeline bounds the requests of one client that wait for a server response.
	// 0 uses the built-in default. A pipelining client blocks on backpressure past this many.
	MaxClientPipeline int `yaml:"max_client_pipeline"`
	// MaxClientBufferBytes bounds the server responses staged for one slow client, in bytes. 0 uses the default.
	MaxClientBufferBytes ByteSize `yaml:"max_client_buffer_bytes"`
}

// Database overrides pool settings for one database name.
type Database struct {
	DBName   string `yaml:"dbname"`
	PoolSize int    `yaml:"pool_size"`
	MinSize  int    `yaml:"min_size"`
	PoolMode string `yaml:"pool_mode"`
}

// User holds per-user limits.
type User struct {
	MaxConnections int `yaml:"max_connections"`
}

// Default returns a config with all defaults set.
func Default() *Config {
	return &Config{
		Listen:          "0.0.0.0:6432",
		AdminListen:     "127.0.0.1:9930",
		PoolMode:        ModeTransaction,
		ShutdownTimeout: Duration{30 * time.Second},
		MaxClientConn:   10000,
		Server: Server{
			Host:           "127.0.0.1",
			Port:           5432,
			SSLMode:        "disable",
			ConnectTimeout: Duration{5 * time.Second},
		},
		Auth: Auth{
			Method:     "scram-sha-256",
			AuthQuery:  "SELECT usename, passwd FROM pg_shadow WHERE usename = $1",
			AuthDBName: "postgres",
		},
		Pool: Pool{
			DefaultSize:          20,
			IdleTimeout:          Duration{10 * time.Minute},
			MaxLifetime:          Duration{time.Hour},
			QueryWaitTimeout:     Duration{30 * time.Second},
			HealthCheckPeriod:    Duration{30 * time.Second},
			ResetQuery:           "DISCARD ALL",
			MaxClientPipeline:    DefaultMaxClientPipeline,
			MaxClientBufferBytes: DefaultMaxClientBufferBytes,
		},
	}
}

// Load reads and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	cfg.path = path
	return cfg, nil
}

// Parse reads and validates config data.
func Parse(data []byte) (*Config, error) {
	cfg := Default()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate checks the config for invalid values.
func (c *Config) Validate() error {
	var errs []error
	if !validMode(c.PoolMode) {
		errs = append(errs, fmt.Errorf("pool_mode must be %q or %q", ModeSession, ModeTransaction))
	}
	switch c.Server.SSLMode {
	case "disable", "prefer", "require", "verify-ca", "verify-full":
	default:
		errs = append(errs, fmt.Errorf("server.sslmode %q is not valid", c.Server.SSLMode))
	}
	switch c.Auth.Method {
	case "trust", "md5", "scram-sha-256":
	default:
		errs = append(errs, fmt.Errorf("auth.method %q is not valid", c.Auth.Method))
	}
	if c.Auth.Method != "trust" && c.Auth.Userlist == "" && c.Auth.AuthUser == "" {
		errs = append(errs, errors.New("auth.userlist or auth.auth_user is required unless auth.method is trust"))
	}
	if (c.ClientTLS.CertFile == "") != (c.ClientTLS.KeyFile == "") {
		errs = append(errs, errors.New("client_tls.cert_file and client_tls.key_file must be set together"))
	}
	if c.ClientTLS.Required && !c.ClientTLS.Enabled() {
		errs = append(errs, errors.New("client_tls.required needs cert_file and key_file"))
	}
	if c.Pool.DefaultSize <= 0 {
		errs = append(errs, errors.New("pool.default_size must be greater than 0"))
	}
	if c.Pool.MinSize < 0 || c.Pool.MinSize > c.Pool.DefaultSize {
		errs = append(errs, errors.New("pool.min_size must be between 0 and pool.default_size"))
	}
	if c.Pool.MaxClientPipeline < 0 {
		errs = append(errs, errors.New("pool.max_client_pipeline must not be negative"))
	}
	if c.Pool.MaxClientBufferBytes < 0 {
		errs = append(errs, errors.New("pool.max_client_buffer_bytes must not be negative"))
	}
	for name, db := range c.Databases {
		if db.PoolMode != "" && !validMode(db.PoolMode) {
			errs = append(errs, fmt.Errorf("databases.%s.pool_mode %q is not valid", name, db.PoolMode))
		}
		if db.PoolSize < 0 || db.MinSize < 0 {
			errs = append(errs, fmt.Errorf("databases.%s: sizes must not be negative", name))
		}
	}
	return errors.Join(errs...)
}

func validMode(m string) bool { return m == ModeSession || m == ModeTransaction }

// Resolve returns p relative to the config file folder, unless p is absolute.
func (c *Config) Resolve(p string) string {
	if p == "" || filepath.IsAbs(p) || c.path == "" {
		return p
	}
	return filepath.Join(filepath.Dir(c.path), p)
}

// Path returns the file the config came from.
func (c *Config) Path() string { return c.path }

// PoolSettings is the effective pool configuration for one database.
type PoolSettings struct {
	ServerDB         string
	Mode             string
	MaxSize          int
	MinSize          int
	IdleTimeout      time.Duration
	MaxLifetime      time.Duration
	QueryWaitTimeout time.Duration
	HealthCheck      time.Duration
	ResetQuery       string
	// MaxClientPipeline bounds one client's in-flight requests. 0 means the default.
	MaxClientPipeline int
	// MaxClientBufferBytes bounds the responses staged for one slow client. 0 means the default.
	MaxClientBufferBytes ByteSize
}

// PoolFor merges the defaults with the overrides for database db.
func (c *Config) PoolFor(db string) PoolSettings {
	s := PoolSettings{
		ServerDB:             db,
		Mode:                 c.PoolMode,
		MaxSize:              c.Pool.DefaultSize,
		MinSize:              c.Pool.MinSize,
		IdleTimeout:          c.Pool.IdleTimeout.Duration,
		MaxLifetime:          c.Pool.MaxLifetime.Duration,
		QueryWaitTimeout:     c.Pool.QueryWaitTimeout.Duration,
		HealthCheck:          c.Pool.HealthCheckPeriod.Duration,
		ResetQuery:           c.Pool.ResetQuery,
		MaxClientPipeline:    c.Pool.MaxClientPipeline,
		MaxClientBufferBytes: c.Pool.MaxClientBufferBytes,
	}
	if o, ok := c.Databases[db]; ok {
		if o.DBName != "" {
			s.ServerDB = o.DBName
		}
		if o.PoolSize > 0 {
			s.MaxSize = o.PoolSize
		}
		if o.MinSize > 0 {
			s.MinSize = min(o.MinSize, s.MaxSize)
		}
		if o.PoolMode != "" {
			s.Mode = o.PoolMode
		}
	}
	return s
}
