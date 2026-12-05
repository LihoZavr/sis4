CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS products (
    id bigint PRIMARY KEY,
    title text NOT NULL,
    stock bigint NOT NULL CHECK (stock >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS products_title_trgm_idx ON products USING gin (title gin_trgm_ops);

CREATE TABLE IF NOT EXISTS processed_stock_commands (
    request_id text PRIMARY KEY,
    product_id bigint NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO products (id, title, stock)
SELECT n, 'Product ' || lpad(n::text, 6, '0'), 10
FROM generate_series(1, 100000) AS n
ON CONFLICT (id) DO NOTHING;
