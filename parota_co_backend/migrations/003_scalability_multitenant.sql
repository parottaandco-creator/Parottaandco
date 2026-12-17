-- Additive, zero-data-loss migration for multi-business tenant isolation,
-- composite indexing, and 100+ device scalability.

CREATE TABLE IF NOT EXISTS businesses (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL
);

INSERT OR IGNORE INTO businesses (id, name, created_at)
VALUES ('parota_co_main', 'PAROTA & CO.', CURRENT_TIMESTAMP);

CREATE TABLE IF NOT EXISTS business_accounts (
  id TEXT PRIMARY KEY,
  business_id TEXT NOT NULL,
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  display_name TEXT NOT NULL DEFAULT 'PAROTA & CO.',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

-- Tenant-scoped metadata & revision state (replaces single-row id=1 bottleneck for multi-business)
CREATE TABLE IF NOT EXISTS tenant_state (
  business_id TEXT PRIMARY KEY,
  schema_version INTEGER NOT NULL DEFAULT 3,
  revision INTEGER NOT NULL DEFAULT 0,
  next_bill_sequence INTEGER NOT NULL DEFAULT 1001,
  settings_json TEXT NOT NULL DEFAULT '{}',
  migrated_at TEXT,
  updated_at TEXT NOT NULL
);

-- Seed tenant_state from existing business_settings if present
INSERT OR IGNORE INTO tenant_state (
  business_id, schema_version, revision, next_bill_sequence, settings_json, migrated_at, updated_at
)
SELECT
  'parota_co_main', schema_version, revision, next_bill_sequence, settings_json, migrated_at, updated_at
FROM business_settings
WHERE id = 1;

-- Add business_id to all entity tables with safe default for existing data
ALTER TABLE categories ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE products ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE restaurant_tables ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE customers ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE orders ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE bills ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE payments ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE refunds ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';
ALTER TABLE audit_logs ADD COLUMN business_id TEXT NOT NULL DEFAULT 'parota_co_main';

-- Composite tenant-scoped indexes for fast reads & isolation
CREATE INDEX IF NOT EXISTS idx_business_accounts_biz ON business_accounts(business_id);
CREATE INDEX IF NOT EXISTS idx_categories_biz ON categories(business_id, sort_order, name);
CREATE INDEX IF NOT EXISTS idx_products_biz_cat ON products(business_id, category_id, name);
CREATE INDEX IF NOT EXISTS idx_tables_biz ON restaurant_tables(business_id, label);
CREATE INDEX IF NOT EXISTS idx_customers_biz_phone ON customers(business_id, phone);
CREATE INDEX IF NOT EXISTS idx_orders_biz_bucket ON orders(business_id, bucket, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_bills_biz_status_created ON bills(business_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_payments_biz_bill ON payments(business_id, bill_id);
CREATE INDEX IF NOT EXISTS idx_refunds_biz_bill ON refunds(business_id, bill_id);
CREATE INDEX IF NOT EXISTS idx_audit_biz_ts ON audit_logs(business_id, timestamp DESC);
