package pgoutbox_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/pgoutbox"
)

// countTableMessages counts the rows for topic in schema.table, where table
// is "messages" or "messages_unlogged".
func countTableMessages(t *testing.T, ctx context.Context, schema, table, topic string) int {
	t.Helper()
	var n int
	query := fmt.Sprintf("SELECT count(*) FROM %s WHERE topic = $1", pgx.Identifier{schema, table}.Sanitize())
	require.NoError(t, sharedPool.QueryRow(ctx, query, topic).Scan(&n))
	return n
}

// tablePersistence returns pg_class.relpersistence of schema.table: "p" for a
// logged (permanent) table, "u" for an unlogged one.
func tablePersistence(t *testing.T, ctx context.Context, schema, table string) string {
	t.Helper()
	var persistence string
	err := sharedPool.QueryRow(ctx, `
		SELECT c.relpersistence::text
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2`, schema, table).Scan(&persistence)
	require.NoError(t, err)
	return persistence
}

// tableTriggers returns the names of the triggers on schema.table.
func tableTriggers(t *testing.T, ctx context.Context, schema, table string) []string {
	t.Helper()
	rows, err := sharedPool.Query(ctx, `
		SELECT t.tgname
		FROM pg_trigger t
		JOIN pg_class c ON c.oid = t.tgrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2 AND NOT t.tgisinternal`, schema, table)
	require.NoError(t, err)
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return names
}

// tableColumns returns "name type" for every column of schema.table, in order.
func tableColumns(t *testing.T, ctx context.Context, schema, table string) []string {
	t.Helper()
	rows, err := sharedPool.Query(ctx, `
		SELECT column_name || ' ' || data_type || ' ' || is_nullable
		FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2
		ORDER BY ordinal_position`, schema, table)
	require.NoError(t, err)
	cols, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return cols
}

func topicRowExists(t *testing.T, ctx context.Context, schema, topic string) bool {
	t.Helper()
	var exists bool
	query := fmt.Sprintf("SELECT EXISTS (SELECT 1 FROM %s.topics WHERE topic = $1)", pgx.Identifier{schema}.Sanitize())
	require.NoError(t, sharedPool.QueryRow(ctx, query, topic).Scan(&exists))
	return exists
}

func TestUnloggedTable_IsTheTwinOfMessagesWithoutWALOrTrigger(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	_, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema))
	require.NoError(t, err)

	assert.Equal(t, "p", tablePersistence(t, ctx, schema, "messages"))
	assert.Equal(t, "u", tablePersistence(t, ctx, schema, "messages_unlogged"))

	assert.Equal(t, tableColumns(t, ctx, schema, "messages"), tableColumns(t, ctx, schema, "messages_unlogged"))

	assert.Equal(t, []string{"messages_topics_sync"}, tableTriggers(t, ctx, schema, "messages"))
	assert.Empty(t, tableTriggers(t, ctx, schema, "messages_unlogged"))
}

func TestUnlogged_OneOutboxPublishesToBothTablesAndDrainsEach(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool,
		pgoutbox.WithSchema(schema),
		pgoutbox.WithUnloggedTopic("dispatch"),
	)
	require.NoError(t, err)

	orders := &captureFlusher{}
	dispatch := &captureFlusher{}
	ob.AddFlusher("orders", orders)
	ob.AddFlusher("dispatch", dispatch)

	// One transaction writes a logged and an unlogged topic.
	tx, err := sharedPool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, ob.AddMessages(ctx, tx, "orders", []pgoutbox.MessageOpts{
		{Payload: mustPayload(t, map[string]any{"order": 1})},
		{Payload: mustPayload(t, map[string]any{"order": 2})},
	}))
	require.NoError(t, ob.AddMessages(ctx, tx, "dispatch", []pgoutbox.MessageOpts{
		{Payload: mustPayload(t, map[string]any{"task": 1})},
		{Payload: mustPayload(t, map[string]any{"task": 2})},
		{Payload: mustPayload(t, map[string]any{"task": 3})},
	}))
	require.NoError(t, tx.Commit(ctx))

	// Each topic landed in its own table, and only there.
	assert.Equal(t, 2, countTableMessages(t, ctx, schema, "messages", "orders"))
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "orders"))
	assert.Equal(t, 3, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages", "dispatch"))

	// The trigger registered the logged topic; nothing registers the
	// unlogged one.
	assert.True(t, topicRowExists(t, ctx, schema, "orders"))
	assert.False(t, topicRowExists(t, ctx, schema, "dispatch"))

	// One consumer drains each, with the default path and with ownership.
	msgs, err := ob.ProcessMessages(ctx, "orders")
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	assert.Equal(t, "orders", msgs[0].Topic)

	msgs, err = ob.ProcessMessages(ctx, "dispatch", pgoutbox.WithOwnership())
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	assert.Equal(t, "dispatch", msgs[0].Topic)
	assert.Less(t, msgs[0].ID, msgs[1].ID)

	assert.Len(t, orders.Received(), 2)
	assert.Len(t, dispatch.Received(), 3)
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages", "orders"))
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))

	// The default consume path works on the unlogged table too.
	insertMessages(t, ctx, ob, "dispatch", 2)
	msgs, err = ob.ProcessMessages(ctx, "dispatch")
	require.NoError(t, err)
	assert.Len(t, msgs, 2)
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
}

func TestUnlogged_SubscribeDrainsBothTables(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool,
		pgoutbox.WithSchema(schema),
		pgoutbox.WithUnloggedTopicPrefix("dispatch."),
	)
	require.NoError(t, err)

	orders := &captureFlusher{}
	dispatch := &captureFlusher{}
	ob.AddFlusher("orders", orders)
	ob.AddFlusher("dispatch.p1", dispatch)

	subCtx, cancelSub := context.WithCancel(ctx)
	defer cancelSub()
	done := make(chan error, 2)
	go func() {
		done <- ob.Subscribe(subCtx, "orders", pgoutbox.WithPollInterval(50*time.Millisecond))
	}()
	go func() {
		done <- ob.Subscribe(subCtx, "dispatch.p1",
			pgoutbox.WithPollInterval(50*time.Millisecond),
			pgoutbox.WithProcessOpts(pgoutbox.WithOwnership()),
		)
	}()

	insertMessages(t, ctx, ob, "orders", 4)
	insertMessages(t, ctx, ob, "dispatch.p1", 6)
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "orders"))
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages", "dispatch.p1"))

	require.Eventually(t, func() bool {
		return len(orders.Received()) == 4 && len(dispatch.Received()) == 6
	}, 10*time.Second, 20*time.Millisecond)
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages", "orders"))
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch.p1"))

	cancelSub()
	require.ErrorIs(t, <-done, context.Canceled)
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestUnlogged_PrefixRoutesOnlyMatchingTopics(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool,
		pgoutbox.WithSchema(schema),
		pgoutbox.WithUnloggedTopicPrefix("dispatch."),
		pgoutbox.WithUnloggedTopic("scheduler"),
	)
	require.NoError(t, err)

	for _, topic := range []string{"dispatch.a", "dispatch.b", "scheduler", "dispatcher", "orders"} {
		insertMessages(t, ctx, ob, topic, 1)
	}

	for _, topic := range []string{"dispatch.a", "dispatch.b", "scheduler"} {
		assert.Equal(t, 1, countTableMessages(t, ctx, schema, "messages_unlogged", topic), topic)
		assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages", topic), topic)
	}
	for _, topic := range []string{"dispatcher", "orders"} {
		assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", topic), topic)
		assert.Equal(t, 1, countTableMessages(t, ctx, schema, "messages", topic), topic)
	}
}

func TestUnlogged_RolledBackTxLeavesNoMessages(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema), pgoutbox.WithUnloggedTopic("dispatch"))
	require.NoError(t, err)

	tx, err := sharedPool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, ob.AddMessages(ctx, tx, "dispatch", []pgoutbox.MessageOpts{{Payload: mustPayload(t, 1)}}))
	require.NoError(t, tx.Rollback(ctx))

	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
}

func TestUnlogged_ExclusiveLeaseAppliesToUnloggedTopics(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	opts := []pgoutbox.OutboxOpt{pgoutbox.WithSchema(schema), pgoutbox.WithUnloggedTopic("dispatch")}

	holder, err := pgoutbox.NewOutbox(ctx, sharedPool, opts...)
	require.NoError(t, err)
	holder.AddFlusher("dispatch", &captureFlusher{})
	require.NoError(t, holder.AcquireTopic(ctx, "dispatch"))
	assert.True(t, topicRowExists(t, ctx, schema, "dispatch"), "AcquireTopic creates the topics row")

	other, err := pgoutbox.NewOutbox(ctx, sharedPool, opts...)
	require.NoError(t, err)
	other.AddFlusher("dispatch", &captureFlusher{})

	insertMessages(t, ctx, holder, "dispatch", 2)

	_, err = other.ProcessMessages(ctx, "dispatch")
	require.ErrorIs(t, err, pgoutbox.ErrExclusiveLeaseHeld)

	msgs, err := holder.ProcessMessages(ctx, "dispatch")
	require.NoError(t, err)
	assert.Len(t, msgs, 2)
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
}

func TestUnlogged_UndeclaredInstanceUsesTheLoggedTable(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	declared, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema), pgoutbox.WithUnloggedTopic("dispatch"))
	require.NoError(t, err)
	undeclared, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema))
	require.NoError(t, err)
	undeclared.AddFlusher("dispatch", &captureFlusher{})

	// The declaration is the routing: an instance without it writes and
	// reads the logged table, so the two never meet. That is the documented
	// reason every instance must share the declaration.
	insertMessages(t, ctx, declared, "dispatch", 1)
	msgs, err := undeclared.ProcessMessages(ctx, "dispatch")
	require.NoError(t, err)
	assert.Empty(t, msgs)
	assert.Equal(t, 1, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
}

func TestUnlogged_RejectsExpirationAndEmptyDeclarations(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)

	_, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema),
		pgoutbox.WithUnloggedTopic("dispatch"),
		pgoutbox.WithTopicExpiration("dispatch", time.Hour),
	)
	require.ErrorContains(t, err, `topic "dispatch" is unlogged and cannot have an expiration`)

	_, err = pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema),
		pgoutbox.WithUnloggedTopicPrefix("dispatch."),
		pgoutbox.WithTopicExpiration("dispatch.p1", time.Hour),
	)
	require.ErrorContains(t, err, `topic "dispatch.p1" is unlogged and cannot have an expiration`)

	_, err = pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema), pgoutbox.WithUnloggedTopic(""))
	require.ErrorContains(t, err, "unlogged topic must not be empty")

	_, err = pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema), pgoutbox.WithUnloggedTopicPrefix(""))
	require.ErrorContains(t, err, "unlogged topic prefix must not be empty")

	// A default expiration is allowed alongside unlogged topics; it simply
	// does not reach them.
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema),
		pgoutbox.WithUnloggedTopic("dispatch"),
		pgoutbox.WithDefaultExpiration(time.Hour),
	)
	require.NoError(t, err)
	insertMessages(t, ctx, ob, "dispatch", 1)
	assert.Equal(t, 1, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
}

func TestServerEpoch_IsPostmasterStartTime(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	ob, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(uniqueSchema(t)))
	require.NoError(t, err)

	epoch, err := ob.ServerEpoch(ctx)
	require.NoError(t, err)
	require.False(t, epoch.IsZero())

	var want pgtype.Timestamptz
	require.NoError(t, sharedPool.QueryRow(ctx, "SELECT pg_postmaster_start_time()").Scan(&want))
	assert.True(t, epoch.Equal(want.Time), "ServerEpoch %v should equal pg_postmaster_start_time %v", epoch, want.Time)

	// Stable for as long as the server is: a consumer compares two reads to
	// detect a restart.
	again, err := ob.ServerEpoch(ctx)
	require.NoError(t, err)
	assert.True(t, epoch.Equal(again))
}
