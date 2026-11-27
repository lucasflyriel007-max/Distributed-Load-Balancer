package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration time.Duration

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	value, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", node.Value, err)
	}
	*d = Duration(value)
	return nil
}

func (d Duration) Value() time.Duration {
	return time.Duration(d)
}

type ServerConfig struct {
	Port            int      `yaml:"port"`
	ShutdownTimeout Duration `yaml:"shutdown_timeout"`
}

type TimeoutConfig struct {
	ReadHeader Duration `yaml:"read_header"`
	Read       Duration `yaml:"read"`
	Write      Duration `yaml:"write"`
	Idle       Duration `yaml:"idle"`
}

type BalancerConfig struct {
	MaxAttempts         int      `yaml:"max_attempts"`
	HealthCheckInterval Duration `yaml:"health_check_interval"`
	HealthCheckTimeout  Duration `yaml:"health_check_timeout"`
}

type Config struct {
	Server   ServerConfig   `yaml:"server"`
	Timeouts TimeoutConfig  `yaml:"timeouts"`
	Balancer BalancerConfig `yaml:"balancer"`
	Backends []string       `yaml:"backends"`
}

func Load() (Config, error) {
	dir := os.Getenv("LB_CONFIG_DIR")
	if dir == "" {
		dir = "config"
	}

	env := os.Getenv("LB_ENV")
	if env == "" {
		env = "development"
	}

	if strings.ContainsAny(env, `/\`) || env == "." || env == ".." {
		return Config{}, fmt.Errorf("invalid LB_ENV: %q", env)
	}

	var cfg Config

	if err := loadYAML(dir+"/base.yaml", &cfg); err != nil {
		return cfg, err
	}

	if err := loadYAML(dir+"/"+env+".yaml", &cfg); err != nil {
		return cfg, err
	}

	if err := cfg.applyEnvironment(); err != nil {
		return cfg, err
	}

	if err := cfg.Validate(); err != nil {
		return cfg, err
	}

	return cfg, nil
}

func loadYAML(path string, cfg *Config) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("cannot read %s: %w", path, err)
	}

	if err := yaml.Unmarshal(data, cfg); err != nil {
		return fmt.Errorf("cannot parse %s: %w", path, err)
	}

	return nil
}

func (c *Config) applyEnvironment() error {
	var err error

	if v := os.Getenv("LB_SERVER_PORT"); v != "" {
		c.Server.Port, err = strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("LB_SERVER_PORT: %w", err)
		}
	}

	if v := os.Getenv("LB_SHUTDOWN_TIMEOUT"); v != "" {
		c.Server.ShutdownTimeout, err = parseDuration(v)
		if err != nil {
			return fmt.Errorf("LB_SHUTDOWN_TIMEOUT: %w", err)
		}
	}

	if v := os.Getenv("LB_MAX_ATTEMPTS"); v != "" {
		c.Balancer.MaxAttempts, err = strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("LB_MAX_ATTEMPTS: %w", err)
		}
	}

	durationOverrides := map[string]*Duration{
		"LB_READ_HEADER_TIMEOUT":   &c.Timeouts.ReadHeader,
		"LB_READ_TIMEOUT":          &c.Timeouts.Read,
		"LB_WRITE_TIMEOUT":         &c.Timeouts.Write,
		"LB_IDLE_TIMEOUT":          &c.Timeouts.Idle,
		"LB_HEALTH_CHECK_INTERVAL": &c.Balancer.HealthCheckInterval,
		"LB_HEALTH_CHECK_TIMEOUT":  &c.Balancer.HealthCheckTimeout,
	}

	for name, target := range durationOverrides {
		if v := os.Getenv(name); v != "" {
			*target, err = parseDuration(v)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
	}

	if v := os.Getenv("LB_BACKENDS"); v != "" {
		c.Backends = strings.Split(v, ",")
		for i := range c.Backends {
			c.Backends[i] = strings.TrimSpace(c.Backends[i])
		}
	}

	return nil
}

func parseDuration(value string) (Duration, error) {
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, err
	}
	return Duration(d), nil
}

func (c Config) Validate() error {
	if c.Server.Port < 1 || c.Server.Port > 65535 {
		return fmt.Errorf("server port must be between 1 and 65535")
	}

	if c.Server.ShutdownTimeout.Value() <= 0 {
		return fmt.Errorf("shutdown timeout must be positive")
	}

	if c.Balancer.MaxAttempts < 1 {
		return fmt.Errorf("max_attempts must be at least 1")
	}

	durations := map[string]Duration{
		"read_header":           c.Timeouts.ReadHeader,
		"read":                  c.Timeouts.Read,
		"write":                 c.Timeouts.Write,
		"idle":                  c.Timeouts.Idle,
		"health_check_interval": c.Balancer.HealthCheckInterval,
		"health_check_timeout":  c.Balancer.HealthCheckTimeout,
	}

	for name, d := range durations {
		if d.Value() <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}

	if len(c.Backends) == 0 {
		return fmt.Errorf("at least one backend is required")
	}

	for _, address := range c.Backends {
		u, err := url.ParseRequestURI(address)
		if err != nil || u.Hostname() == "" ||
			u.Port() == "" ||
			(u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("invalid backend URL: %s", address)
		}

		if _, err := strconv.Atoi(u.Port()); err != nil {
			return fmt.Errorf("invalid backend port: %s", address)
		}

		port, _ := strconv.Atoi(u.Port())
		if port < 1 || port > 65535 {
			return fmt.Errorf("invalid backend port: %s", address)
		}
	}

	return nil
}
