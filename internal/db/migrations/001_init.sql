-- Torihiki schema. Money is integer yen; every check that protects money is a
-- database constraint, not just application code.

CREATE TABLE IF NOT EXISTS users (
    id          bigserial PRIMARY KEY,
    name        text NOT NULL CHECK (length(name) BETWEEN 1 AND 40),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS items (
    id           bigserial PRIMARY KEY,
    seller_id    bigint NOT NULL REFERENCES users(id),
    title        text   NOT NULL CHECK (length(title) BETWEEN 1 AND 40),
    description  text   NOT NULL DEFAULT '' CHECK (length(description) <= 1000),
    category     text   NOT NULL,
    brand        text   NOT NULL DEFAULT '',
    condition    text   NOT NULL CHECK (condition IN ('new','like_new','good','fair','poor')),
    price        integer NOT NULL CHECK (price BETWEEN 300 AND 9999999),
    status       text   NOT NULL DEFAULT 'on_sale' CHECK (status IN ('on_sale','trading','sold','withdrawn')),
    version      integer NOT NULL DEFAULT 1,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS items_on_sale_created ON items (created_at DESC) WHERE status = 'on_sale';
CREATE INDEX IF NOT EXISTS items_seller ON items (seller_id, created_at DESC);

CREATE TABLE IF NOT EXISTS orders (
    id           bigserial PRIMARY KEY,
    item_id      bigint  NOT NULL REFERENCES items(id),
    buyer_id     bigint  NOT NULL REFERENCES users(id),
    seller_id    bigint  NOT NULL REFERENCES users(id),
    price        integer NOT NULL CHECK (price > 0),
    fee          integer NOT NULL CHECK (fee >= 0 AND fee < price),
    status       text    NOT NULL CHECK (status IN ('pending_payment','paid','shipped','completed','cancelled')),
    payment_ref  text    NOT NULL UNIQUE,
    cancel_reason text,
    buyer_rating  text CHECK (buyer_rating IN ('good','bad')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    CHECK (buyer_id <> seller_id)
);
-- A one-of-a-kind item can have at most one live order. This backs up the
-- conditional UPDATE in the purchase path: even a bug there cannot double-sell.
CREATE UNIQUE INDEX IF NOT EXISTS orders_one_live_per_item ON orders (item_id) WHERE status <> 'cancelled';
CREATE INDEX IF NOT EXISTS orders_pending ON orders (created_at) WHERE status = 'pending_payment';
CREATE INDEX IF NOT EXISTS orders_buyer ON orders (buyer_id, created_at DESC);

-- Double-entry ledger. Each posting (txn_id) has legs that sum to zero; the
-- service writes all legs of a posting in one INSERT.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id          bigserial PRIMARY KEY,
    txn_id      text    NOT NULL,
    order_id    bigint  NOT NULL REFERENCES orders(id),
    account     text    NOT NULL,
    amount      bigint  NOT NULL CHECK (amount <> 0),
    kind        text    NOT NULL CHECK (kind IN ('capture','payout','refund')),
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS ledger_one_leg_per_account ON ledger_entries (txn_id, account);
CREATE INDEX IF NOT EXISTS ledger_order ON ledger_entries (order_id);

-- Idempotency keys (per user). recovery_point lets a retried request resume a
-- purchase saga where the previous attempt stopped.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    user_id        bigint NOT NULL,
    key            text   NOT NULL CHECK (length(key) BETWEEN 8 AND 100),
    request_hash   text   NOT NULL,
    recovery_point text   NOT NULL DEFAULT 'started',
    order_id       bigint,
    status_code    integer,
    response       text,
    locked_until   timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);

-- Transactional outbox: domain events are written in the same transaction as
-- the state change, then relayed at-least-once to consumers (search indexer).
CREATE TABLE IF NOT EXISTS outbox (
    id            bigserial PRIMARY KEY,
    topic         text   NOT NULL,
    aggregate_id  bigint NOT NULL,
    payload       text   NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Stand-in for an external payment provider. It lives in its own schema and is
-- only touched through the psp package, the way a real PSP sits behind an API.
CREATE SCHEMA IF NOT EXISTS psp;
CREATE TABLE IF NOT EXISTS psp.charges (
    idempotency_key text PRIMARY KEY,
    amount          integer NOT NULL,
    status          text NOT NULL CHECK (status IN ('captured','refunded','declined')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
