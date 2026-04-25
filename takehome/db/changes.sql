-- ============================================================
-- Section 1) "Change script requirements for db/changes.sql"
-- ============================================================
-- Applied between the first and second /ingest run to validate
-- incrementality. All mutations carry the same fixed timestamp
-- 2026-04-15 12:00:00+00, which is strictly later than every
-- timestamp produced by db/init.sql (whose 30-day window ends
-- before 2026-03-31 00:00:00+00).
--
-- Mutations:
--   * UPDATE 5 existing cases: change status + bump updated_at
--   * INSERT 2 new customers (customer_id 31, 32)
--   * INSERT 10 new cases (mix of existing and new customers)

BEGIN;

-- 5 existing case updates
UPDATE cases
SET status     = 'resolved',
    updated_at = TIMESTAMPTZ '2026-04-15 12:00:00+00'
WHERE case_id IN (10, 25, 50, 75, 100);

-- 2 new customers
INSERT INTO customers (name, email, country, updated_at) VALUES
    ('Customer 31', 'customer31@example.com', 'NL', TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    ('Customer 32', 'customer32@example.com', 'SE', TIMESTAMPTZ '2026-04-15 12:00:00+00');

-- 10 new cases linked to a mix of existing (1..30) and new (31, 32) customers
INSERT INTO cases (customer_id, title, description, status, updated_at) VALUES
    ( 1, 'fraud follow-up A',     'Post-incident fraud review for entity A',  'open',        TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    ( 5, 'billing dispute B',     'Customer dispute on billing line items',   'open',        TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (10, 'AML alert C',           'Triggered AML alert for review',           'in_progress', TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (15, 'compliance audit D',    'Scheduled compliance audit',               'pending',     TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (20, 'reconciliation E',      'Bank reconciliation discrepancy',          'open',        TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (25, 'onboarding F',          'KYC follow-up for new entity',             'open',        TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (30, 'payments G',            'Failed payments retry',                    'in_progress', TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (31, 'onboarding H',          'New customer onboarding case',             'open',        TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (31, 'audit I',               'Initial audit for new customer',           'pending',     TIMESTAMPTZ '2026-04-15 12:00:00+00'),
    (32, 'compliance J',          'New customer compliance check',            'open',        TIMESTAMPTZ '2026-04-15 12:00:00+00');

COMMIT;
