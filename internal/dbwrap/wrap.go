package dbwrap

import (
	"context"
	"regexp"

	"github.com/hatchet-dev/pgoutbox/sqlc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var tmplRE = regexp.MustCompile(`/\*tmpl\*/\s*(\S+?)\s*/\*tmpl\*/`)

// MessagesTable is the name of the logged messages table, the one every
// query is written against.
const MessagesTable = "messages"

// UnloggedMessagesTable is the hot-path twin of MessagesTable (see the v0.5.0
// migration). A wrapper built with NewForTable(…, UnloggedMessagesTable) sends
// the same queries there.
const UnloggedMessagesTable = "messages_unlogged"

// Wrapper rewrites the /*tmpl*/ name /*tmpl*/ placeholders in the generated
// queries to schema-qualified names on the way to the database, and swaps the
// messages table for the one the wrapper was built for.
type Wrapper struct {
	dbtx          sqlc.DBTX
	schemaQual    string
	schemaRaw     string
	messagesTable string
}

// New returns a wrapper on schema whose message queries hit MessagesTable.
func New(dbtx sqlc.DBTX, schema string) *Wrapper {
	return NewForTable(dbtx, schema, MessagesTable)
}

// NewForTable returns a wrapper on schema whose message queries hit
// messagesTable, one of MessagesTable and UnloggedMessagesTable. The two
// tables have the same columns and key, so every query written against
// MessagesTable runs unchanged against the other.
func NewForTable(dbtx sqlc.DBTX, schema string, messagesTable string) *Wrapper {
	return &Wrapper{
		dbtx:          dbtx,
		schemaQual:    pgx.Identifier{schema}.Sanitize() + ".",
		schemaRaw:     schema,
		messagesTable: messagesTable,
	}
}

func (w *Wrapper) tableName(name string) string {
	if name == MessagesTable {
		return w.messagesTable
	}
	return name
}

func (w *Wrapper) rewrite(sql string) string {
	return tmplRE.ReplaceAllStringFunc(sql, func(match string) string {
		name := tmplRE.FindStringSubmatch(match)[1]
		return w.schemaQual + w.tableName(name)
	})
}

func (w *Wrapper) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return w.dbtx.Exec(ctx, w.rewrite(sql), args...)
}

func (w *Wrapper) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return w.dbtx.Query(ctx, w.rewrite(sql), args...)
}

func (w *Wrapper) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return w.dbtx.QueryRow(ctx, w.rewrite(sql), args...)
}

func (w *Wrapper) CopyFrom(ctx context.Context, table pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	qualified := make(pgx.Identifier, 0, len(table)+1)
	qualified = append(qualified, w.schemaRaw)
	for _, part := range table {
		qualified = append(qualified, w.tableName(part))
	}
	return w.dbtx.CopyFrom(ctx, qualified, cols, src)
}
