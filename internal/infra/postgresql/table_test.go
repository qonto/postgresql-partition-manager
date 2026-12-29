//nolint:wsl_v5
package postgresql_test

import (
	"fmt"
	"regexp"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v3"
	"github.com/stretchr/testify/assert"
)

const (
	testSchema      = "public"
	testTable       = "my_table"
	testParentTable = "parent_table"
)

func TestCreateTableLikeTable(t *testing.T) {
	schema := testSchema
	table := testTable
	parentTable := testParentTable

	query := fmt.Sprintf("CREATE TABLE %s (LIKE %s INCLUDING ALL)",
		pgx.Identifier{schema, table}.Sanitize(),
		pgx.Identifier{schema, parentTable}.Sanitize())

	mock, p := setupMock(t, pgxmock.QueryMatcherEqual)

	mock.ExpectExec(query).WillReturnResult(pgxmock.NewResult("CREATE", 1))
	err := p.CreateTableLikeTable(schema, table, parentTable, "")
	assert.Nil(t, err, "DropTable should succeed")

	mock.ExpectExec(query).WillReturnError(ErrPostgreSQLConnectionFailure)
	err = p.CreateTableLikeTable(schema, table, parentTable, "")
	assert.Error(t, err, "DropTable should fail")
}

func TestCreateTableLikeTableWithReloptions(t *testing.T) {
	source := "previous_partition"
	createQuery := fmt.Sprintf("CREATE TABLE %s (LIKE %s INCLUDING ALL)",
		pgx.Identifier{testSchema, testTable}.Sanitize(),
		pgx.Identifier{testSchema, testParentTable}.Sanitize())

	testCases := []struct {
		name       string
		reloptions []string
		query      string
	}{
		{"no storage parameters", nil, createQuery},
		{"storage parameters", []string{"fillfactor='70'", "toast.autovacuum_enabled='false'"}, createQuery + " WITH (fillfactor='70', toast.autovacuum_enabled='false')"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mock, p := setupMock(t, pgxmock.QueryMatcherRegexp)

			rows := mock.NewRows([]string{"format"})
			for _, reloption := range tc.reloptions {
				rows.AddRow(reloption)
			}

			mock.ExpectQuery("pg_options_to_table").WithArgs(testSchema, source).WillReturnRows(rows)
			mock.ExpectExec("^" + regexp.QuoteMeta(tc.query) + "$").WillReturnResult(pgxmock.NewResult("CREATE", 1))

			assert.Nil(t, p.CreateTableLikeTable(testSchema, testTable, testParentTable, source))
			assert.Nil(t, mock.ExpectationsWereMet())
		})
	}

	mock, p := setupMock(t, pgxmock.QueryMatcherRegexp)
	mock.ExpectQuery("pg_options_to_table").WillReturnError(ErrPostgreSQLConnectionFailure)
	assert.Error(t, p.CreateTableLikeTable(testSchema, testTable, testParentTable, source))
}

func TestDropTable(t *testing.T) {
	schema := testSchema
	table := testTable
	fullQualifiedName := fmt.Sprintf("%s.%s", schema, table)
	query := fmt.Sprintf(`DROP TABLE %s`, fullQualifiedName)

	mock, p := setupMock(t, pgxmock.QueryMatcherEqual)

	mock.ExpectExec(query).WillReturnResult(pgxmock.NewResult("DROP", 1))
	err := p.DropTable(schema, table)
	assert.Nil(t, err, "DropTable should succeed")

	mock.ExpectExec(query).WillReturnError(ErrPostgreSQLConnectionFailure)
	err = p.DropTable(schema, table)
	assert.Error(t, err, "DropTable should fail")
}

func TestIsTableExists(t *testing.T) {
	schema := testSchema
	table := testTable

	query := "SELECT EXISTS"

	mock, p := setupMock(t, pgxmock.QueryMatcherRegexp)

	mock.ExpectQuery(query).WithArgs(schema, table).WillReturnRows(mock.NewRows([]string{"EXISTS"}).AddRow(true))
	exists, err := p.IsTableExists(schema, table)
	assert.Nil(t, err, "IsTableExists should succeed")
	assert.True(t, exists, "Table should exists")

	mock.ExpectQuery(query).WithArgs(schema, table).WillReturnRows(mock.NewRows([]string{"EXISTS"}).AddRow(false))
	exists, err = p.IsTableExists(schema, table)
	assert.Nil(t, err, "IsTableExists should succeed")
	assert.False(t, exists, "Table should not exists")

	mock.ExpectQuery(query).WillReturnError(ErrPostgreSQLConnectionFailure)
	_, err = p.IsTableExists(schema, table)
	assert.Error(t, err, "IsTableExists should fail")
}
