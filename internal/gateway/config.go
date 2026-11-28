package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the gateway's YAML file. See deploy/gateway.yaml.
type Config struct {
	Listen          string            `yaml:"listen"`
	Upstreams       map[string]string `yaml:"upstreams"`
	Routes          []Route           `yaml:"routes"`
	BlockedPrefixes []string          `yaml:"blocked_prefixes"`
	Auth            Auth              `yaml:"auth"`
	RateLimit       RateLimit         `yaml:"rate_limit"`
	UpstreamTimeout time.Duration     `yaml:"upstream_timeout"`
	Retry           Retry             `yaml:"retry"`
}

// Route sends requests whose path starts with Prefix to an upstream.
type Route struct {
	Prefix   string   `yaml:"prefix"`
	Upstream string   `yaml:"upstream"`
	Methods  []string `yaml:"methods"`
	// Public routes need no user login. Webhooks use this: the service
	// checks their signature instead.
	Public bool `yaml:"public"`
}

// Auth says how to check users' tokens.
type Auth struct {
	// SecretEnv names the environment variable that holds the JWT secret.
	SecretEnv string `yaml:"secret_env"`
	// UserHeader is where the gateway puts the user ID for the services.
	UserHeader string `yaml:"user_header"`
	// Secret is read from SecretEnv, never from the file.
	Secret string `yaml:"-"`
}

// RateLimit caps requests per user (or per IP address on public routes).
type RateLimit struct {
	RequestsPerMinute int `yaml:"requests_per_minute"`
}

// Retry lists the methods that are safe to send again when an upstream
// fails, and how many attempts to make in total.
type Retry struct {
	Methods  []string `yaml:"methods"`
	Attempts int      `yaml:"attempts"`
}

// LoadConfig reads the YAML file and the JWT secret. Unknown keys are an
// error, so a typo in the file fails at startup (and in the tests) instead of
// being silently ignored.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	cfg.Auth.Secret = os.Getenv(cfg.Auth.SecretEnv)
	if err := cfg.check(); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

func (c Config) check() error {
	if c.Auth.SecretEnv == "" || c.Auth.Secret == "" {
		return fmt.Errorf("auth: environment variable %q is empty", c.Auth.SecretEnv)
	}
	if c.Auth.UserHeader == "" {
		return errors.New("auth: user_header is required")
	}
	if len(c.Routes) == 0 {
		return errors.New("no routes")
	}
	for _, r := range c.Routes {
		if _, ok := c.Upstreams[r.Upstream]; !ok {
			return fmt.Errorf("route %s: unknown upstream %q", r.Prefix, r.Upstream)
		}
		if len(r.Methods) == 0 {
			return fmt.Errorf("route %s: no methods", r.Prefix)
		}
	}
	if c.RateLimit.RequestsPerMinute < 1 {
		return errors.New("rate_limit: requests_per_minute must be at least 1")
	}
	if c.UpstreamTimeout <= 0 {
		return errors.New("upstream_timeout must be more than 0")
	}
	if c.Retry.Attempts < 1 {
		return errors.New("retry: attempts must be at least 1")
	}
	return nil
}
