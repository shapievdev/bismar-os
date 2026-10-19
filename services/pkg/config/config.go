// Package config loads service configuration from environment variables.
//
// Rule: no secrets in code. In compose mode values come from .env, in Kubernetes
// mode they are injected by the Vault Secrets Operator as env vars from a Secret.
// The loader is therefore identical in both modes.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Common holds settings every service needs.
type Common struct {
	ServiceName string
	Env         string
	LogLevel    string
	LogFormat   string

	// HTTPAddr serves ConnectRPC (gRPC + gRPC-Web + HTTP/JSON) and health probes.
	HTTPAddr string

	OTLPEndpoint string
	SentryDSN    string

	ShutdownTimeout time.Duration
}

// Postgres describes a connection to the Citus coordinator.
type Postgres struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
	// MaxConns bounds the pgx pool. Citus holds one connection per shard group,
	// so a large pool on the coordinator is counter-productive.
	MaxConns int32
}

// DSN returns a pgx-compatible connection string.
func (p Postgres) DSN() string {
	return fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable&application_name=%s",
		p.User, p.Password, p.Host, p.Port, p.Database, os.Getenv("SERVICE_NAME"),
	)
}

// Valkey describes the cache connection.
type Valkey struct {
	Addr     string
	Password string
	DB       int
	TTL      time.Duration
}

// Keycloak holds everything needed to validate a JWT offline via JWKS.
type Keycloak struct {
	// Issuer as seen from inside the docker network.
	InternalURL string
	// Issuer as it appears in the `iss` claim (the browser-facing URL).
	ExternalURL string
	Realm       string
	Audience    []string
}

// JWKSURL returns the endpoint used to fetch signing keys.
func (k Keycloak) JWKSURL() string {
	return fmt.Sprintf("%s/realms/%s/protocol/openid-connect/certs",
		strings.TrimRight(k.InternalURL, "/"), k.Realm)
}

// Issuer returns the expected value of the `iss` claim.
func (k Keycloak) Issuer() string {
	return fmt.Sprintf("%s/realms/%s", strings.TrimRight(k.ExternalURL, "/"), k.Realm)
}

// LoadCommon reads the settings shared by all services.
func LoadCommon(serviceName, defaultAddr string) Common {
	return Common{
		ServiceName:     serviceName,
		Env:             String("BISMAR_ENV", "local"),
		LogLevel:        String("LOG_LEVEL", "info"),
		LogFormat:       String("LOG_FORMAT", "json"),
		HTTPAddr:        String("HTTP_ADDR", defaultAddr),
		OTLPEndpoint:    String("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317"),
		SentryDSN:       String("SENTRY_DSN", ""),
		ShutdownTimeout: Duration("SHUTDOWN_TIMEOUT", 15*time.Second),
	}
}

// LoadPostgres reads the Citus coordinator connection settings.
func LoadPostgres() Postgres {
	return Postgres{
		Host:     String("PG_COORDINATOR_HOST", "citus-coordinator"),
		Port:     Int("PG_PORT", 5432),
		User:     MustString("POSTGRES_USER"),
		Password: MustString("POSTGRES_PASSWORD"),
		Database: String("POSTGRES_DB", "bismar"),
		MaxConns: int32(Int("PG_MAX_CONNS", 10)),
	}
}

// LoadValkey reads the cache settings.
func LoadValkey() Valkey {
	return Valkey{
		Addr:     fmt.Sprintf("%s:%d", String("VALKEY_HOST", "valkey"), Int("VALKEY_PORT", 6379)),
		Password: String("VALKEY_PASSWORD", ""),
		DB:       Int("VALKEY_DB", 0),
		TTL:      Duration("CACHE_TTL", 60*time.Second),
	}
}

// LoadKeycloak reads the OIDC settings.
func LoadKeycloak() Keycloak {
	return Keycloak{
		InternalURL: String("KEYCLOAK_URL", "http://keycloak:8080"),
		ExternalURL: String("KEYCLOAK_URL_HOST", "http://localhost:8088"),
		Realm:       String("KEYCLOAK_REALM", "bismar"),
		Audience:    StringSlice("KEYCLOAK_AUDIENCE", []string{"api-gateway", "account"}),
	}
}

// String returns the env var or a fallback.
func String(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// MustString returns the env var or panics. Used for credentials: a service
// that starts without a password and fails later is harder to diagnose than
// one that refuses to start.
func MustString(key string) string {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		panic(fmt.Sprintf("config: required environment variable %s is not set", key))
	}
	return v
}

// Int returns the env var parsed as int, or a fallback.
func Int(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		panic(fmt.Sprintf("config: %s=%q is not an integer: %v", key, v, err))
	}
	return n
}

// Int64 returns the env var parsed as int64, or a fallback.
func Int64(key string, fallback int64) int64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		panic(fmt.Sprintf("config: %s=%q is not an integer: %v", key, v, err))
	}
	return n
}

// Bool returns the env var parsed as bool, or a fallback.
func Bool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		panic(fmt.Sprintf("config: %s=%q is not a boolean: %v", key, v, err))
	}
	return b
}

// Duration returns the env var parsed as a Go duration, or a fallback.
func Duration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		panic(fmt.Sprintf("config: %s=%q is not a duration: %v", key, v, err))
	}
	return d
}

// StringSlice splits a comma-separated env var, or returns a fallback.
func StringSlice(key string, fallback []string) []string {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
