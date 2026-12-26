-- 006_expenses.sql
-- Forward-only migration adding persistent business-scoped daily expenses.
-- Preserves all existing tables and production records.

CREATE TABLE IF NOT EXISTS expenses (
  id TEXT PRIMARY KEY,
  business_id TEXT NOT NULL DEFAULT 'parota_co_main',
  title TEXT NOT NULL,
  category TEXT NOT NULL,
  amount REAL NOT NULL,
  expense_date TEXT NOT NULL,
  payment_method TEXT NOT NULL,
  notes TEXT NOT NULL DEFAULT '',
  client_mutation_id TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_expenses_biz_date
  ON expenses(business_id, expense_date DESC);

CREATE INDEX IF NOT EXISTS idx_expenses_biz_category
  ON expenses(business_id, category);
