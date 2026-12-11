-- PAROTA & CO. POS — Turso / libSQL Normalized Schema (Migration 001)

PRAGMA foreign_keys = ON;

-- Enforces at most ONE authorized company login account (id = 1).
CREATE TABLE IF NOT EXISTS company_account (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  display_name TEXT NOT NULL DEFAULT 'PAROTA & CO.',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

-- Single-row business settings & sync revision metadata.
CREATE TABLE IF NOT EXISTS business_settings (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  schema_version INTEGER NOT NULL DEFAULT 3,
  revision INTEGER NOT NULL DEFAULT 0,
  next_bill_sequence INTEGER NOT NULL DEFAULT 1001,
  settings_json TEXT NOT NULL,
  migrated_at TEXT,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS categories (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  icon_key TEXT NOT NULL DEFAULT 'restaurant',
  sort_order INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS products (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  category_id TEXT NOT NULL,
  price REAL NOT NULL,
  is_available INTEGER NOT NULL DEFAULT 1,
  is_veg INTEGER NOT NULL DEFAULT 1,
  icon_key TEXT NOT NULL DEFAULT 'restaurant',
  gst_rate REAL NOT NULL DEFAULT 0,
  track_inventory INTEGER NOT NULL DEFAULT 0,
  stock_quantity INTEGER NOT NULL DEFAULT 0,
  low_stock_threshold INTEGER NOT NULL DEFAULT 5,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (category_id) REFERENCES categories(id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS restaurant_tables (
  id TEXT PRIMARY KEY,
  label TEXT NOT NULL,
  seats INTEGER NOT NULL DEFAULT 4,
  status TEXT NOT NULL DEFAULT 'available',
  active_order_id TEXT,
  note TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS customers (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  phone TEXT NOT NULL,
  house_no TEXT NOT NULL DEFAULT '',
  street_area TEXT NOT NULL DEFAULT '',
  address_line TEXT NOT NULL DEFAULT '',
  landmark TEXT NOT NULL DEFAULT '',
  instructions TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
  id TEXT PRIMARY KEY,
  bucket TEXT NOT NULL CHECK (bucket IN ('active', 'delivery', 'cancelled')),
  order_number TEXT NOT NULL,
  order_type TEXT NOT NULL,
  table_id TEXT,
  table_label TEXT,
  customer_json TEXT NOT NULL,
  items_json TEXT NOT NULL,
  discount REAL NOT NULL DEFAULT 0,
  delivery_charge REAL NOT NULL DEFAULT 0,
  delivery_instructions TEXT NOT NULL DEFAULT '',
  delivery_status TEXT,
  payment_status TEXT NOT NULL DEFAULT 'pending',
  payment_method TEXT,
  bill_id TEXT,
  gst_enabled INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'pending',
  cancellation_reason TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS order_items (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  product_name TEXT NOT NULL,
  unit_price REAL NOT NULL,
  quantity INTEGER NOT NULL,
  gst_rate REAL NOT NULL DEFAULT 0,
  FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS bills (
  id TEXT PRIMARY KEY,
  bill_number TEXT NOT NULL UNIQUE,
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
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
  id TEXT PRIMARY KEY,
  bill_id TEXT NOT NULL,
  method TEXT NOT NULL,
  amount REAL NOT NULL,
  status TEXT NOT NULL,
  cash_received REAL,
  change_returned REAL,
  reference_id TEXT,
  paid_at TEXT NOT NULL,
  FOREIGN KEY (bill_id) REFERENCES bills(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS refunds (
  id TEXT PRIMARY KEY,
  bill_id TEXT NOT NULL UNIQUE,
  amount REAL NOT NULL,
  reason TEXT NOT NULL,
  refunded_by TEXT NOT NULL,
  refunded_at TEXT NOT NULL,
  FOREIGN KEY (bill_id) REFERENCES bills(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS audit_logs (
  id TEXT PRIMARY KEY,
  timestamp TEXT NOT NULL,
  actor_name TEXT NOT NULL,
  actor_role TEXT NOT NULL,
  action TEXT NOT NULL,
  details TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_products_category ON products(category_id);
CREATE INDEX IF NOT EXISTS idx_orders_bucket_created ON orders(bucket, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_order_items_order ON order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_bills_status_created ON bills(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_payments_bill ON payments(bill_id);
CREATE INDEX IF NOT EXISTS idx_customers_phone ON customers(phone);
CREATE INDEX IF NOT EXISTS idx_audit_logs_ts ON audit_logs(timestamp DESC);
