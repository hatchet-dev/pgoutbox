package pgoutbox_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/pgoutbox"
	"github.com/hatchet-dev/pgoutbox/sqlc"
)

// statementTracer records the first line of every statement sent on a
// connection, so a test can count the round trips a call makes.
type statementTracer struct {
	mu         sync.Mutex
	statements []string
}

func (s *statementTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	first, _, _ := strings.Cut(strings.TrimSpace(data.SQL), "\n")
	s.statements = append(s.statements, first)
	return ctx
}

func (s *statementTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (s *statementTracer) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statements = nil
}

func (s *statementTracer) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.statements...)
}

// newTracedOutbox returns an outbox on its own pool whose statements tracer
// records, with the outbox's background goroutines already stopped so that
// only the test's own calls are recorded.
func newTracedOutbox(t *testing.T, ctx context.Context, schema string, opts ...pgoutbox.OutboxOpt) (pgoutbox.Outbox, *statementTracer) {
	t.Helper()

	tracer := &statementTracer{}
	cfg := sharedPool.Config()
	cfg.ConnConfig.Tracer = tracer
	cfg.MaxConns = 4

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	// The background goroutines (session renewer, topic scanner) run until
	// this ctx ends; end it right away so their statements never mix with
	// the ones under test. ProcessMessages takes its own ctx.
	outboxCtx, cancelOutbox := context.WithCancel(ctx)
	ob, err := pgoutbox.NewOutbox(outboxCtx, pool, append([]pgoutbox.OutboxOpt{pgoutbox.WithSchema(schema)}, opts...)...)
	require.NoError(t, err)
	cancelOutbox()
	time.Sleep(200 * time.Millisecond)
	tracer.reset()

	return ob, tracer
}

func TestOwnership_FourRoundTripsInsteadOfSix(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, tracer := newTracedOutbox(t, ctx, schema)
	flusher := &captureFlusher{}
	ob.AddFlusher("orders", flusher)

	// The default path: begin, lock the topic row, lock the messages, delete,
	// bump activity, commit.
	rawInsertMessages(t, ctx, schema, "orders", 3)
	tracer.reset()
	msgs, err := ob.ProcessMessages(ctx, "orders")
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	assert.Len(t, tracer.recorded(), 6, "default path statements: %q", tracer.recorded())

	// An empty default pass still opens a transaction and checks the lease.
	tracer.reset()
	msgs, err = ob.ProcessMessages(ctx, "orders")
	require.NoError(t, err)
	require.Empty(t, msgs)
	assert.Len(t, tracer.recorded(), 4, "default empty pass statements: %q", tracer.recorded())

	// The owned path: read, begin, claim, commit.
	rawInsertMessages(t, ctx, schema, "orders", 3)
	tracer.reset()
	msgs, err = ob.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership())
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	recorded := tracer.recorded()
	require.Len(t, recorded, 4, "owned path statements: %q", recorded)
	assert.True(t, strings.HasPrefix(recorded[0], "-- name: ReadMessagesByTopic"), recorded[0])
	assert.Equal(t, "begin", recorded[1])
	assert.True(t, strings.HasPrefix(recorded[2], "-- name: ConsumeMessagesByIds"), recorded[2])
	assert.Equal(t, "commit", recorded[3])
	assert.Len(t, flusher.Received(), 6)
	assert.Equal(t, 0, countMessages(t, ctx, schema, "orders"))

	// An empty owned pass is one statement and no transaction.
	tracer.reset()
	msgs, err = ob.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership())
	require.NoError(t, err)
	require.Empty(t, msgs)
	assert.Len(t, tracer.recorded(), 1, "owned empty pass statements: %q", tracer.recorded())
}

func TestOwnership_UnloggedTopicSameStatementsMinusTheBump(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, tracer := newTracedOutbox(t, ctx, schema, pgoutbox.WithUnloggedTopic("dispatch"))
	flusher := &captureFlusher{}
	ob.AddFlusher("dispatch", flusher)

	// The default path on an unlogged topic skips the activity bump (no
	// trigger, no expiration): five statements, all against messages_unlogged.
	insertMessages(t, ctx, ob, "dispatch", 3)
	tracer.reset()
	msgs, err := ob.ProcessMessages(ctx, "dispatch")
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	assert.Len(t, tracer.recorded(), 5, "default path statements: %q", tracer.recorded())

	// The owned path is the same four statements as on the logged table.
	insertMessages(t, ctx, ob, "dispatch", 3)
	tracer.reset()
	msgs, err = ob.ProcessMessages(ctx, "dispatch", pgoutbox.WithOwnership())
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	recorded := tracer.recorded()
	require.Len(t, recorded, 4, "owned path statements: %q", recorded)
	assert.True(t, strings.HasPrefix(recorded[0], "-- name: ReadMessagesByTopic"), recorded[0])
	assert.True(t, strings.HasPrefix(recorded[2], "-- name: ConsumeMessagesByIds"), recorded[2])
	assert.Equal(t, 0, countTableMessages(t, ctx, schema, "messages_unlogged", "dispatch"))
	assert.Len(t, flusher.Received(), 6)
}

func TestOwnership_RespectsBatchSizeAndOrder(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema))
	require.NoError(t, err)
	flusher := &captureFlusher{}
	ob.AddFlusher("orders", flusher)
	rawInsertMessages(t, ctx, schema, "orders", 5)

	msgs, err := ob.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership(), pgoutbox.WithBatchSize(2))
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	assert.Less(t, msgs[0].ID, msgs[1].ID)
	assert.Equal(t, 3, countMessages(t, ctx, schema, "orders"))

	msgs, err = ob.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership(), pgoutbox.WithBatchSize(10))
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	assert.Equal(t, 0, countMessages(t, ctx, schema, "orders"))

	received := flusher.Received()
	require.Len(t, received, 5)
	for i := 1; i < len(received); i++ {
		assert.Less(t, received[i-1].ID, received[i].ID, "messages are flushed in id order")
	}
}

// stealingFlusher consumes one of the messages it is handed behind the
// outbox's back, on a connection outside the flush transaction, as another
// consumer of the topic would. It also writes a side-table row inside the
// flush transaction so the test can see that row roll back.
type stealingFlusher struct {
	schema        string
	messagesTable string // "messages" or "messages_unlogged"
	table         string
	once          sync.Once
	stolen        int64
}

func (f *stealingFlusher) Flush(ctx pgoutbox.FlushContext, msgs []*sqlc.Message) error {
	for _, m := range msgs {
		if _, err := ctx.Tx().Exec(ctx, fmt.Sprintf("INSERT INTO %s (msg_id) VALUES ($1)", f.table), m.ID); err != nil {
			return err
		}
	}

	var err error
	f.once.Do(func() {
		f.stolen = msgs[0].ID
		query := fmt.Sprintf("DELETE FROM %s WHERE topic = $1 AND id = $2", pgx.Identifier{f.schema, f.messagesTable}.Sanitize())
		_, err = sharedPool.Exec(ctx, query, msgs[0].Topic, msgs[0].ID)
	})
	return err
}

func TestOwnership_FailsBatchWhenMessageAlreadyConsumed(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, messagesTable string
		opts                []pgoutbox.OutboxOpt
	}{
		{name: "logged", messagesTable: "messages"},
		{name: "unlogged", messagesTable: "messages_unlogged", opts: []pgoutbox.OutboxOpt{pgoutbox.WithUnloggedTopic("orders")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			schema := uniqueSchema(t)
			ob, err := pgoutbox.NewOutbox(ctx, sharedPool, append([]pgoutbox.OutboxOpt{pgoutbox.WithSchema(schema)}, tc.opts...)...)
			require.NoError(t, err)

			table := createSideTable(t, ctx, schema)
			flusher := &stealingFlusher{schema: schema, messagesTable: tc.messagesTable, table: table}
			ob.AddFlusher("orders", flusher)
			insertMessages(t, ctx, ob, "orders", 4)
			require.Equal(t, 4, countTableMessages(t, ctx, schema, tc.messagesTable, "orders"))

			// The owned read takes no locks, so the steal inside Flush goes
			// through, and the claim then comes back one id short.
			msgs, err := ob.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership())
			require.ErrorIs(t, err, pgoutbox.ErrAlreadyConsumed)
			assert.Contains(t, err.Error(), "1 of 4 messages")
			assert.Nil(t, msgs)

			// The flush transaction rolled back: no side rows, and the three
			// messages nobody stole are still there.
			assert.Equal(t, 0, countSideRows(t, ctx, table))
			assert.Equal(t, 3, countTableMessages(t, ctx, schema, tc.messagesTable, "orders"))

			// The next pass, with nothing stolen, goes through.
			msgs, err = ob.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership())
			require.NoError(t, err)
			require.Len(t, msgs, 3)
			for _, m := range msgs {
				assert.NotEqual(t, flusher.stolen, m.ID)
			}
			assert.Equal(t, 3, countSideRows(t, ctx, table))
			assert.Equal(t, 0, countTableMessages(t, ctx, schema, tc.messagesTable, "orders"))
		})
	}
}

func TestOwnership_DoesNotConsultExclusiveLease(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)

	holder, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, holder.AcquireTopic(ctx, "orders"))

	owner, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema))
	require.NoError(t, err)
	flusher := &captureFlusher{}
	owner.AddFlusher("orders", flusher)
	rawInsertMessages(t, ctx, schema, "orders", 2)

	// The default path defers to the lease another instance holds.
	_, err = owner.ProcessMessages(ctx, "orders")
	require.ErrorIs(t, err, pgoutbox.ErrExclusiveLeaseHeld)

	// Ownership replaces the lease: the caller vouches for its exclusivity.
	msgs, err := owner.ProcessMessages(ctx, "orders", pgoutbox.WithOwnership())
	require.NoError(t, err)
	assert.Len(t, msgs, 2)
	assert.Equal(t, 0, countMessages(t, ctx, schema, "orders"))
}

func TestOwnership_SubscribeDrainsWithOwnedPasses(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := uniqueSchema(t)
	ob, err := pgoutbox.NewOutbox(ctx, sharedPool, pgoutbox.WithSchema(schema))
	require.NoError(t, err)
	flusher := &captureFlusher{}
	ob.AddFlusher("orders", flusher)

	subCtx, cancelSub := context.WithCancel(ctx)
	defer cancelSub()
	done := make(chan error, 1)
	go func() {
		done <- ob.Subscribe(subCtx, "orders",
			pgoutbox.WithPollInterval(50*time.Millisecond),
			pgoutbox.WithProcessOpts(pgoutbox.WithOwnership(), pgoutbox.WithBatchSize(2)),
		)
	}()

	rawInsertMessages(t, ctx, schema, "orders", 5)

	require.Eventually(t, func() bool { return len(flusher.Received()) == 5 }, 10*time.Second, 20*time.Millisecond)
	assert.Equal(t, 0, countMessages(t, ctx, schema, "orders"))

	cancelSub()
	require.ErrorIs(t, <-done, context.Canceled)
}
