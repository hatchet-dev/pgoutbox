-- +goose Up
-- +goose StatementBegin
-- messages_unlogged is the hot-path twin of messages: the same columns, key,
-- index and autovacuum settings, but UNLOGGED (no WAL) and without the
-- messages_topics_sync trigger. Postgres truncates it during crash recovery
-- and it does not exist on a standby, so a message here must be a notice of
-- state that is durable elsewhere. A topic lives in exactly one of the two
-- tables; WithUnloggedTopic and WithUnloggedTopicPrefix route it here.
CREATE UNLOGGED TABLE messages_unlogged (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    CONSTRAINT messages_unlogged_pkey PRIMARY KEY (topic, id)
);

ALTER TABLE messages_unlogged SET (
    autovacuum_vacuum_scale_factor = '0.1',
    autovacuum_analyze_scale_factor='0.05',
    autovacuum_vacuum_threshold='25',
    autovacuum_analyze_threshold='25',
    autovacuum_vacuum_cost_delay='10',
    autovacuum_vacuum_cost_limit='1000'
);

CREATE INDEX messages_unlogged_topic_inserted_at_idx ON messages_unlogged (topic, inserted_at);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS messages_unlogged;
-- +goose StatementEnd
