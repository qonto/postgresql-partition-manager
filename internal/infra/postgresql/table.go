package postgresql

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// CreateTableLikeTable creates a table with the same definition as the parent table.
// "LIKE" does not copy storage parameters, and a partitioned table cannot have any,
// so they are copied from reloptionsSource, a table in the same schema (ignored if empty).
func (p Postgres) CreateTableLikeTable(schema, table, parent, reloptionsSource string) error {
	query := fmt.Sprintf("CREATE TABLE %s (LIKE %s INCLUDING ALL)",
		pgx.Identifier{schema, table}.Sanitize(),
		pgx.Identifier{schema, parent}.Sanitize())

	if reloptionsSource != "" {
		reloptions, err := p.getReloptions(schema, reloptionsSource)
		if err != nil {
			return err
		}

		if len(reloptions) > 0 {
			query += fmt.Sprintf(" WITH (%s)", strings.Join(reloptions, ", "))
		}
	}

	p.logger.Debug("Create table", "schema", schema, "table", table, "query", query)

	_, err := p.conn.Exec(p.ctx, query)
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	return nil
}

// getReloptions returns the storage parameters of a table and of its TOAST table,
// formatted and quoted to be used in a "WITH" clause.
func (p Postgres) getReloptions(schema, table string) (reloptions []string, err error) {
	query := `
	WITH source AS (
		SELECT c.reloptions, c.reltoastrelid
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2
	)
	SELECT pg_catalog.format('%I=%L', o.option_name, o.option_value)
	FROM source, pg_catalog.pg_options_to_table(source.reloptions) o
	UNION ALL
	SELECT pg_catalog.format('toast.%I=%L', o.option_name, o.option_value)
	FROM source
	JOIN pg_catalog.pg_class t ON t.oid = source.reltoastrelid,
	pg_catalog.pg_options_to_table(t.reloptions) o`

	rows, err := p.conn.Query(p.ctx, query, schema, table)
	if err != nil {
		return nil, fmt.Errorf("failed to get storage parameters: %w", err)
	}

	reloptions, err = pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to read storage parameters: %w", err)
	}

	return reloptions, nil
}

func (p Postgres) DropTable(schema, table string) error {
	query := fmt.Sprintf("DROP TABLE %s.%s", schema, table)
	p.logger.Debug("Drop table", "schema", schema, "table", table, "query", query)

	_, err := p.conn.Exec(p.ctx, query)
	if err != nil {
		return fmt.Errorf("failed to drop table: %w", err)
	}

	return nil
}

func (p Postgres) IsTableExists(schema, table string) (exists bool, err error) {
	query := `SELECT EXISTS(
		        SELECT c.oid
		        FROM pg_class c
		        JOIN pg_namespace n ON n.oid = c.relnamespace
		        WHERE n.nspname = $1 AND c.relname = $2
			);`

	err = p.conn.QueryRow(p.ctx, query, schema, table).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check if table exists: %w", err)
	}

	return exists, nil
}
