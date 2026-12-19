-- Zero-data-loss migration: scope bill_number uniqueness per business,
-- add immutable client_transaction_id & provisional_bill_number,
-- and add atomic per-business bill_number_sequences.

CREATE TABLE IF NOT EXISTS bill_number_sequences (
  business_id TEXT PRIMARY KEY,
  prefix TEXT NOT NULL DEFAULT 'PC',
  next_seq INTEGER NOT NULL DEFAULT 1001,
  updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO bill_number_sequences (business_id, prefix, next_seq, updated_at)
SELECT
  business_id,
  'PC',
  CASE WHEN next_bill_sequence >= 1001 THEN next_bill_sequence ELSE 1001 END,
  updated_at
FROM tenant_state;

INSERT OR IGNORE INTO bill_number_sequences (business_id, prefix, next_seq, updated_at)
SELECT
  'parota_co_main',
  'PC',
  CASE WHEN next_bill_sequence >= 1001 THEN next_bill_sequence ELSE 1001 END,
  updated_at
FROM business_settings
WHERE id = 1;

-- Rebuild bills table to replace global UNIQUE(bill_number) with UNIQUE(business_id, bill_number)
-- and add client_transaction_id + provisional_bill_number without losing any rows.
-- Stage payments and refunds before DROP TABLE bills so even if PRAGMA foreign_keys = ON
-- triggers ON DELETE CASCADE on child tables, every payment and refund row is preserved.
CREATE TABLE IF NOT EXISTS payments_v4_backup AS SELECT * FROM payments;
CREATE TABLE IF NOT EXISTS refunds_v4_backup AS SELECT * FROM refunds;

CREATE TABLE IF NOT EXISTS bills_v4 (
  id TEXT PRIMARY KEY,
  business_id TEXT NOT NULL DEFAULT 'parota_co_main',
  bill_number TEXT NOT NULL,
  client_transaction_id TEXT,
  provisional_bill_number TEXT,
  order_id TEXT NOT NULL,
  order_number TEXT NOT NULL,
  order_type TEXT NOT NULL,
  table_id TEXT,
  table_label TEXT,
  customer_json TEXT NOT NULL,
  items_json TEXT NOT NULL,
  subtotal REAL NOT NULL,
  discount REAL NOT NULL DEFAULT 0,
  tax_amount REAL NOT NULL DEFAULT 0,
  cgst_amount REAL NOT NULL DEFAULT 0,
  sgst_amount REAL NOT NULL DEFAULT 0,
  delivery_charge REAL NOT NULL DEFAULT 0,
  delivery_instructions TEXT NOT NULL DEFAULT '',
  total REAL NOT NULL,
  payment_json TEXT NOT NULL,
  payments_json TEXT NOT NULL DEFAULT '[]',
  cashier_name TEXT NOT NULL DEFAULT 'Staff',
  created_at TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  closure_status TEXT NOT NULL DEFAULT 'open',
  closed_at TEXT,
  closed_by TEXT,
  edit_history_json TEXT NOT NULL DEFAULT '[]',
  is_printed INTEGER NOT NULL DEFAULT 0,
  whatsapp_status TEXT NOT NULL DEFAULT 'notSent',
  whatsapp_status_note TEXT,
  whatsapp_updated_at TEXT,
  refund_reason TEXT,
  refunded_at TEXT,
  refunded_by TEXT,
  is_sample_record INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL,
  UNIQUE (business_id, bill_number)
);

INSERT INTO bills_v4 (
  id, business_id, bill_number, client_transaction_id, provisional_bill_number,
  order_id, order_number, order_type, table_id, table_label,
  customer_json, items_json, subtotal, discount, tax_amount, cgst_amount, sgst_amount,
  delivery_charge, delivery_instructions, total, payment_json, payments_json,
  cashier_name, created_at, status, closure_status, closed_at, closed_by,
  edit_history_json, is_printed, whatsapp_status, whatsapp_status_note, whatsapp_updated_at,
  refund_reason, refunded_at, refunded_by, is_sample_record, updated_at
)
SELECT
  id, business_id, bill_number, id, NULL,
  order_id, order_number, order_type, table_id, table_label,
  customer_json, items_json, subtotal, discount, tax_amount, cgst_amount, sgst_amount,
  delivery_charge, delivery_instructions, total, payment_json, payments_json,
  cashier_name, created_at, status, closure_status, closed_at, closed_by,
  edit_history_json, is_printed, whatsapp_status, whatsapp_status_note, whatsapp_updated_at,
  refund_reason, refunded_at, refunded_by, is_sample_record, updated_at
FROM bills;

DROP TABLE bills;
ALTER TABLE bills_v4 RENAME TO bills;

INSERT OR IGNORE INTO payments SELECT * FROM payments_v4_backup;
INSERT OR IGNORE INTO refunds SELECT * FROM refunds_v4_backup;
DROP TABLE payments_v4_backup;
DROP TABLE refunds_v4_backup;

CREATE INDEX IF NOT EXISTS idx_bills_status_created
  ON bills (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_bills_biz_status_created
  ON bills (business_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_bills_business_created
  ON bills (business_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_bills_business_status
  ON bills (business_id, status);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bills_business_txn
  ON bills (business_id, client_transaction_id)
  WHERE client_transaction_id IS NOT NULL;
