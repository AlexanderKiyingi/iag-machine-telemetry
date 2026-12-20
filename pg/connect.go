// Package pg opens Postgres pools for machine-telemetry ingest.
package pg

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// SearchPath is the schema this process reads and writes.
//
// PG_SEARCH_PATH overrides it; default matches MES (owner of mes_machine_telemetry).
func SearchPath() string {
	if v := strings.TrimSpace(os.Getenv("PG_SEARCH_PATH")); v != "" {
		return v
	}
	return "mes, public"
}

// ReadingsTableName is the hypertable every ingest writes into.
// Duplicated from iot.ReadingsTable so this package stays free of the domain
// package; iot/schema_pin_test.go fails if the two drift.
const ReadingsTableName = "mes_machine_telemetry"

// Connect parses DATABASE_URL and pings Postgres.
func Connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	if url == "" {
		url = os.Getenv("DATABASE_URL")
	}
	if url == "" {
		return nil, errors.New("DATABASE_URL is empty")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	// Pin search_path when the DSN is silent — otherwise unqualified writes
	// land in public while MES reads mes.*, and ingest looks healthy with no history.
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	if strings.TrimSpace(cfg.ConnConfig.RuntimeParams["search_path"]) == "" {
		cfg.ConnConfig.RuntimeParams["search_path"] = SearchPath()
	}

	cfg.MaxConns = intEnv("DB_MAX_CONNS", 30)
	cfg.MinConns = intEnv("DB_MIN_CONNS", 2)
	cfg.MaxConnLifetime = time.Hour
	cfg.MaxConnIdleTime = 15 * time.Minute
	cfg.ConnConfig.ConnectTimeout = 10 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	return pool, nil
}

// ConnectSplit opens registry (REGISTRY_DATABASE_URL) and telemetry (DATABASE_URL) pools.
// When REGISTRY_DATABASE_URL is unset, both pointers reference the same pool (single-DB).
func ConnectSplit(ctx context.Context) (registry, telemetry *pgxpool.Pool, err error) {
	telemetry, err = Connect(ctx, "")
	if err != nil {
		return nil, nil, err
	}
	registryURL := strings.TrimSpace(os.Getenv("REGISTRY_DATABASE_URL"))
	if registryURL == "" {
		if err := assertTelemetrySchema(ctx, telemetry); err != nil {
			telemetry.Close()
			return nil, nil, err
		}
		return telemetry, telemetry, nil
	}
	registry, err = Connect(ctx, registryURL)
	if err != nil {
		telemetry.Close()
		return nil, nil, err
	}
	if err := assertTelemetrySchema(ctx, telemetry); err != nil {
		telemetry.Close()
		registry.Close()
		return nil, nil, err
	}
	return registry, telemetry, nil
}

func assertTelemetrySchema(ctx context.Context, telemetry *pgxpool.Pool) error {
	var effective string
	if err := telemetry.QueryRow(ctx, `SELECT current_setting('search_path')`).Scan(&effective); err != nil {
		return fmt.Errorf("read search_path: %w", err)
	}
	want := strings.Trim(strings.TrimSpace(strings.Split(effective, ",")[0]), `"`)
	if want == "" {
		return nil
	}
	return AssertTableSchema(ctx, telemetry, ReadingsTableName, want, nil)
}

func intEnv(key string, fallback int32) int32 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return int32(n)
}
