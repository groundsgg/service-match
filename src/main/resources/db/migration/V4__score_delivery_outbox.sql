CREATE TABLE score_delivery_outbox (
    revision bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    match_id uuid NOT NULL,
    player_id uuid NOT NULL,
    board_id text NOT NULL,
    score bigint NOT NULL,
    transport text NOT NULL CHECK (transport IN ('http', 'jetstream')),
    created_at timestamptz NOT NULL DEFAULT now(),
    available_at timestamptz NOT NULL DEFAULT now(),
    lease_token uuid,
    attempts bigint NOT NULL DEFAULT 0,
    delivered_at timestamptz,
    UNIQUE (match_id, player_id, board_id)
);

CREATE INDEX score_delivery_ready_idx ON score_delivery_outbox (transport, available_at, revision)
    WHERE delivered_at IS NULL;
CREATE INDEX score_delivery_key_idx ON score_delivery_outbox (player_id, board_id, revision)
    WHERE delivered_at IS NULL;
CREATE INDEX score_delivery_age_idx ON score_delivery_outbox (created_at)
    WHERE delivered_at IS NULL;
CREATE INDEX score_delivery_cleanup_idx ON score_delivery_outbox (delivered_at)
    WHERE delivered_at IS NOT NULL;
