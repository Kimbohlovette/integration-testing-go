CREATE TABLE IF NOT EXISTS stock (
    item        text PRIMARY KEY,
    available   integer NOT NULL CHECK (available >= 0),
    description text NOT NULL DEFAULT ''
);

-- One row per order that reserved items. It makes Reserve safe to retry.
CREATE TABLE IF NOT EXISTS reservations (
    order_id    text PRIMARY KEY,
    item        text NOT NULL REFERENCES stock (item),
    quantity    integer NOT NULL CHECK (quantity > 0),
    reserved_at timestamptz NOT NULL DEFAULT now()
);
