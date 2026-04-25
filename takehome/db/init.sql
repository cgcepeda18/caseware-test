-- ============================================================
-- Section 1) Database contract: schema, indexes, seed data.
-- ============================================================
-- Deterministic seed:
--   - Anchor: 2026-03-01 00:00:00+00
--   - 30 customers, 200 cases
--   - updated_at spans a 30-day window from the anchor
--   - All values derived from generate_series + interval arithmetic
--     (no random(), no now(), no clock_timestamp()).

BEGIN;

-- Idempotent re-init in case the DB volume was reused.
DROP TABLE IF EXISTS cases;
DROP TABLE IF EXISTS customers;

CREATE TABLE customers (
    customer_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT NOT NULL,
    email       TEXT NOT NULL UNIQUE,
    country     TEXT NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE cases (
    case_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES customers(customer_id),
    title       TEXT NOT NULL,
    description TEXT NOT NULL,
    status      TEXT NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_customers_updated_at ON customers(updated_at);
CREATE INDEX idx_cases_updated_at     ON cases(updated_at);
CREATE INDEX idx_cases_customer_id    ON cases(customer_id);

-- ------------------------------------------------------------
-- Seed customers (30 rows). updated_at spread across 30 days.
-- 30-day window in minutes = 30 * 1440 = 43200.
-- (i * 1234) mod 43200 gives a deterministic, well-distributed
-- offset within the window for each i in 1..30.
-- ------------------------------------------------------------
INSERT INTO customers (name, email, country, updated_at)
SELECT
    'Customer ' || i,
    'customer' || i || '@example.com',
    (ARRAY['US','GB','DE','FR','ES','IT','MX','BR','CA','AU'])[1 + ((i - 1) % 10)],
    TIMESTAMPTZ '2026-03-01 00:00:00+00'
        + ((((i * 1234) % 43200))::TEXT || ' minutes')::INTERVAL
FROM generate_series(1, 30) AS s(i);

-- ------------------------------------------------------------
-- Seed cases (200 rows). updated_at deterministically spread
-- across the same 30-day window. customer_id cycles 1..30.
-- Title/description vary across the keyword list for meaningful
-- downstream artifacts.
-- ------------------------------------------------------------
INSERT INTO cases (customer_id, title, description, status, updated_at)
SELECT
    1 + ((i - 1) % 30) AS customer_id,
    (ARRAY['billing','audit','compliance','payments','reconciliation','onboarding','fraud','AML'])[1 + ((i - 1) % 8)]
        || ' case #' || i AS title,
    'Investigation regarding '
        || (ARRAY['billing','audit','compliance','payments','reconciliation','onboarding','fraud','AML'])[1 + ((i - 1) % 8)]
        || ' issue ' || i AS description,
    (ARRAY['open','in_progress','pending','escalated'])[1 + ((i - 1) % 4)] AS status,
    TIMESTAMPTZ '2026-03-01 00:00:00+00'
        + ((((i * 4321) % 43200))::TEXT || ' minutes')::INTERVAL AS updated_at
FROM generate_series(1, 200) AS s(i);

COMMIT;
