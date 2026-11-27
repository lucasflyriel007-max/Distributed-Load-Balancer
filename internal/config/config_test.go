package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func setupConfig(t *testing.T, base, environment string) {
	t.Helper()

	dir := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(dir, "base.yaml"),
		[]byte(base),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(
		filepath.Join(dir, "testing.yaml"),
		[]byte(environment),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	t.Setenv("LB_CONFIG_DIR", dir)
	t.Setenv("LB_ENV", "testing")
}

const validBase = `
server:
  port: 8080
  shutdown_timeout: 15s
timeouts:
  read_header: 5s
  read: 15s
  write: 30s
  idle: 60s
balancer:
  max_attempts: 3
  health_check_interval: 3s
  health_check_timeout: 2s
backends:
  - http://localhost:8081
  - http://localhost:8082
`

func TestLoadConfiguration(t *testing.T) {
	setupConfig(t, validBase, `
server:
  port: 9000
balancer:
  max_attempts: 5
`)

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Server.Port != 9000 {
		t.Errorf("expected port 9000, got %d", cfg.Server.Port)
	}

	if cfg.Balancer.MaxAttempts != 5 {
		t.Errorf("expected 5 attempts, got %d",
			cfg.Balancer.MaxAttempts)
	}

	if cfg.Timeouts.Read.Value() != 15*time.Second {
		t.Error("base timeout was not preserved")
	}

	if len(cfg.Backends) != 2 {
		t.Errorf("expected 2 backends, got %d", len(cfg.Backends))
	}
}

func TestEnvironmentOverrides(t *testing.T) {
	setupConfig(t, validBase, `
server:
  port: 9000
`)

	t.Setenv("LB_SERVER_PORT", "9999")
	t.Setenv("LB_MAX_ATTEMPTS", "7")
	t.Setenv("LB_HEALTH_CHECK_INTERVAL", "1s")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Server.Port != 9999 {
		t.Errorf("expected 9999, got %d", cfg.Server.Port)
	}

	if cfg.Balancer.MaxAttempts != 7 {
		t.Errorf("expected 7 attempts, got %d",
			cfg.Balancer.MaxAttempts)
	}

	if cfg.Balancer.HealthCheckInterval.Value() != time.Second {
		t.Error("environment duration override failed")
	}
}

func TestBackendEnvironmentOverride(t *testing.T) {
	setupConfig(t, validBase, "")

	t.Setenv("LB_BACKENDS",
		"http://localhost:8083,http://localhost:8084")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if len(cfg.Backends) != 2 {
		t.Fatalf("expected 2 backends, got %d", len(cfg.Backends))
	}

	if cfg.Backends[0] != "http://localhost:8083" {
		t.Errorf("unexpected backend: %s", cfg.Backends[0])
	}
}

func TestInvalidPort(t *testing.T) {
	setupConfig(t, validBase, `
server:
  port: 70000
`)

	_, err := Load()
	if err == nil {
		t.Fatal("expected invalid port error")
	}
}

func TestInvalidBackend(t *testing.T) {
	setupConfig(t, validBase, `
backends:
  - invalid-url
`)

	_, err := Load()
	if err == nil {
		t.Fatal("expected invalid backend error")
	}
}

func TestEmptyBackends(t *testing.T) {
	setupConfig(t, validBase, `
backends: []
`)

	_, err := Load()
	if err == nil {
		t.Fatal("expected empty backends error")
	}
}

func TestInvalidDuration(t *testing.T) {
	setupConfig(t, validBase, `
server:
  shutdown_timeout: invalid
`)

	_, err := Load()
	if err == nil {
		t.Fatal("expected duration parsing error")
	}
}

func TestMissingBaseConfiguration(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("LB_CONFIG_DIR", dir)
	t.Setenv("LB_ENV", "testing")

	_, err := Load()
	if err == nil {
		t.Fatal("expected missing base configuration error")
	}
}

func TestInvalidEnvironmentVariable(t *testing.T) {
	setupConfig(t, validBase, "")

	t.Setenv("LB_SERVER_PORT", "invalid")

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "LB_SERVER_PORT") {
		t.Fatalf("expected LB_SERVER_PORT error, got %v", err)
	}
}

func TestDefaultsPreservedByOverlay(t *testing.T) {
	setupConfig(t, validBase, `
server:
  port: 9000
`)

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}

	if cfg.Balancer.MaxAttempts != 3 {
		t.Error("base balancer configuration was not preserved")
	}

	if cfg.Timeouts.Write.Value() != 30*time.Second {
		t.Error("base write timeout was not preserved")
	}
}
