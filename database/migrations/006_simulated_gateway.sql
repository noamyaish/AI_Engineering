-- The simulated card company's own records. It answers the same key with the same result.
CREATE TABLE simulated_gateway_charges (
    idempotency_key text PRIMARY KEY,
    card_token      text NOT NULL,
    amount_agorot   bigint NOT NULL CHECK (amount_agorot > 0),
    result          text NOT NULL CHECK (result IN ('CONFIRMED', 'DECLINED')),
    reference       text NOT NULL UNIQUE,
    created_at      timestamptz NOT NULL
);
