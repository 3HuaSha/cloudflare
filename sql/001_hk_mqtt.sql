BEGIN;

CREATE SCHEMA IF NOT EXISTS hk_mqtt;

CREATE TABLE IF NOT EXISTS hk_mqtt.consumer_state (
    broker_origin text NOT NULL,
    subscriber_id text NOT NULL,
    topic text NOT NULL,
    token_id text,
    token_expires_at timestamptz,
    ack_id bigint NOT NULL DEFAULT 0 CHECK (ack_id >= 0),
    PRIMARY KEY (broker_origin, subscriber_id, topic),
    CHECK ((token_id IS NULL) = (token_expires_at IS NULL))
);

CREATE TABLE IF NOT EXISTS hk_mqtt.latest (
    client_id text PRIMARY KEY,
    board_id text NOT NULL,
    machine text NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS hk_mqtt.test_receipts (
    client_id text NOT NULL,
    test_id text NOT NULL,
    board_id text NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (client_id, test_id)
);

COMMIT;
