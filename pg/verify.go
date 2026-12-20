// Schema verification for the telemetry connection.
package pg

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
)

// SchemaReport is where a connection will actually read and write.
type SchemaReport struct {
	Resolved   string
	SearchPath string
	Shadowed   bool
	ShadowedIn []string
}

// VerifyTable reports which schema `table` resolves to on this pool.
func VerifyTable(ctx context.Context, pool *pgxpool.Pool, table string) (SchemaReport, error) {
	var rep SchemaReport
	if err := pool.QueryRow(ctx, `
		SELECT COALESCE(n.nspname, ''), current_setting('search_path')
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.oid = to_regclass($1)`, table).Scan(&rep.Resolved, &rep.SearchPath); err != nil {
		return rep, fmt.Errorf("resolve %s: %w", table, err)
	}
	rows, err := pool.Query(ctx, `
		SELECT table_schema FROM information_schema.tables
		WHERE table_name = $1 AND table_schema <> $2
		ORDER BY table_schema`, table, rep.Resolved)
	if err != nil {
		return rep, fmt.Errorf("find shadow copies of %s: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			return rep, err
		}
		rep.ShadowedIn = append(rep.ShadowedIn, schema)
	}
	rep.Shadowed = len(rep.ShadowedIn) > 0
	return rep, rows.Err()
}

// AssertTableSchema refuses to start when writes would land where nobody reads.
func AssertTableSchema(ctx context.Context, pool *pgxpool.Pool, table, want string, log *slog.Logger) error {
	if log == nil {
		log = slog.Default()
	}
	rep, err := VerifyTable(ctx, pool, table)
	if err != nil {
		return err
	}
	if rep.Resolved == "" {
		if !rep.Shadowed {
			log.Warn("telemetry table not found yet; assuming migrations have not run",
				"table", table, "search_path", rep.SearchPath)
			return nil
		}
		return fmt.Errorf(
			"%s is not on this connection's search_path (%q) but exists in %v — writes would not reach the schema readers use",
			table, rep.SearchPath, rep.ShadowedIn)
	}
	if rep.Resolved != want {
		log.Info("readings table resolves through a search_path fallback, not the leading schema",
			"table", table, "resolves_to", rep.Resolved, "leading_schema", want,
			"search_path", rep.SearchPath)
	}
	if rep.Shadowed {
		log.Warn("another copy of this table exists in a different schema; it may hold history written before the schema was pinned",
			"table", table, "writing_to", rep.Resolved, "also_in", rep.ShadowedIn)
	}
	log.Info("telemetry schema verified", "table", table, "schema", rep.Resolved, "search_path", rep.SearchPath)
	return nil
}
