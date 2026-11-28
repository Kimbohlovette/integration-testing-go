-- One row per receipt sent. The primary key is what stops a second email
-- when the same event arrives twice.
CREATE TABLE IF NOT EXISTS receipts (
    order_id text PRIMARY KEY,
    event_id text NOT NULL,
    sent_at  timestamptz NOT NULL DEFAULT now()
);

-- Orders we know are cancelled, so a late order.placed sends no receipt.
CREATE TABLE IF NOT EXISTS cancelled_orders (
    order_id     text PRIMARY KEY,
    cancelled_at timestamptz NOT NULL DEFAULT now()
);
