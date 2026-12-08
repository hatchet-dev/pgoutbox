package pgoutbox

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/hatchet-dev/pgoutbox/internal/dbwrap"
	"github.com/hatchet-dev/pgoutbox/sqlc"
	"github.com/jackc/pgx/v5/pgtype"
)

// WithUnloggedTopic declares that topic lives in the messages_unlogged table
// instead of messages. AddMessages for the topic inserts there, and
// ProcessMessages and Subscribe read from there; everything else about the
// topic (batching, Flush transactions, exclusive leases, WithOwnership) works
// the same. The option can be repeated; see WithUnloggedTopicPrefix for
// topics that are not known up front.
//
// messages_unlogged is the hot-path table by construction: it writes no WAL
// and has no messages_topics_sync trigger, so an insert is the row and
// nothing else. The contract that buys that:
//
//   - Postgres truncates an unlogged table during crash recovery, and the
//     table does not exist on a standby. After a crash or a failover the
//     table is either intact or empty, never stale. Every message on an
//     unlogged topic must therefore be a notice of state that is durable
//     elsewhere, never the only record of it. A clean shutdown and restart
//     keeps the table's contents.
//   - Consumers must notice a server restart and rebuild from that durable
//     state. ServerEpoch returns pg_postmaster_start_time(); remember it, and
//     rebuild when a later read differs.
//   - Message expiration does not reach the unlogged table: declaring the
//     same topic with WithTopicExpiration is an error, and WithDefaultExpiration
//     skips unlogged topics. Nothing registers an unlogged topic in the topics
//     table either (there is no trigger); AcquireTopic still creates its row.
//
// A topic lives in exactly one table. The declaration is what both the
// producer and the consumer route by, so every outbox instance sharing a
// schema must declare the same topics unlogged; an instance that does not
// writes and reads the logged table for them and never sees the other side's
// messages.
func WithUnloggedTopic(topic string) OutboxOpt {
	return func(opts *outboxImplOpts) {
		opts.unloggedTopics[topic] = struct{}{}
	}
}

// WithUnloggedTopicPrefix declares every topic that starts with prefix
// unlogged, for topic families that are minted at runtime (one topic per
// process, per tenant, …). Same contract as WithUnloggedTopic.
func WithUnloggedTopicPrefix(prefix string) OutboxOpt {
	return func(opts *outboxImplOpts) {
		opts.unloggedPrefixes = append(opts.unloggedPrefixes, prefix)
	}
}

// unloggedTopics is the routing table built from WithUnloggedTopic and
// WithUnloggedTopicPrefix. Immutable after NewOutbox.
type unloggedTopics struct {
	exact    map[string]struct{}
	prefixes []string
}

func newUnloggedTopics(opts *outboxImplOpts) (unloggedTopics, error) {
	u := unloggedTopics{
		exact:    make(map[string]struct{}, len(opts.unloggedTopics)),
		prefixes: append([]string(nil), opts.unloggedPrefixes...),
	}
	for topic := range opts.unloggedTopics {
		if topic == "" {
			return u, fmt.Errorf("unlogged topic must not be empty")
		}
		u.exact[topic] = struct{}{}
	}
	for _, prefix := range u.prefixes {
		if prefix == "" {
			return u, fmt.Errorf("unlogged topic prefix must not be empty")
		}
	}
	for topic := range opts.expirations {
		if u.contains(topic) {
			return u, fmt.Errorf("topic %q is unlogged and cannot have an expiration: messages_unlogged is not maintained", topic)
		}
	}
	return u, nil
}

func (u unloggedTopics) contains(topic string) bool {
	if _, ok := u.exact[topic]; ok {
		return true
	}
	for _, prefix := range u.prefixes {
		if strings.HasPrefix(topic, prefix) {
			return true
		}
	}
	return false
}

// isUnlogged reports whether topic lives in messages_unlogged.
func (o *outboxImpl) isUnlogged(topic string) bool {
	return o.unlogged.contains(topic)
}

// wrapFor returns the query wrapper whose message queries hit the table topic
// lives in. Queries against the other tables (topics, leases, sessions) are
// unaffected by the choice.
func (o *outboxImpl) wrapFor(dbtx sqlc.DBTX, topic string) *dbwrap.Wrapper {
	if o.isUnlogged(topic) {
		return dbwrap.NewForTable(dbtx, o.schema, dbwrap.UnloggedMessagesTable)
	}
	return dbwrap.New(dbtx, o.schema)
}

// ServerEpoch returns pg_postmaster_start_time() of the server behind the
// outbox's pool: the moment the Postgres instance started. It changes when the
// server restarts or when a failover moves the pool to another server, which
// is exactly when messages_unlogged may have been emptied. A consumer of an
// unlogged topic keeps the last value it saw and rebuilds from durable state
// when a later read differs.
func (o *outboxImpl) ServerEpoch(ctx context.Context) (time.Time, error) {
	var started pgtype.Timestamptz

	if err := o.pool.QueryRow(ctx, "SELECT pg_catalog.pg_postmaster_start_time()").Scan(&started); err != nil {
		return time.Time{}, fmt.Errorf("read server start time: %w", err)
	}

	return started.Time, nil
}
