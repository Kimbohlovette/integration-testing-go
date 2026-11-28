CREATE TABLE IF NOT EXISTS orders (
    id           text PRIMARY KEY,
    user_id      text NOT NULL,
    item         text NOT NULL,
    quantity     integer NOT NULL CHECK (quantity > 0),
    status       text NOT NULL DEFAULT 'unpaid' CHECK (status IN ('unpaid', 'paid', 'cancelled')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    paid_at      timestamptz,
    cancelled_at timestamptz
);

-- The cleanup job looks for old unpaid orders.
CREATE INDEX IF NOT EXISTS orders_unpaid_by_age ON orders (created_at) WHERE status = 'unpaid';
