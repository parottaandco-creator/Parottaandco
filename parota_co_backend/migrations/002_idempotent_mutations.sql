-- Additive, backward-compatible migration for business-scoped idempotent sync commits.
-- Preserves all existing tables, records, and audit logs.
CREATE TABLE IF NOT EXISTS sync_mutations (
  business_id TEXT NOT NULL DEFAULT 'parota_co_main',
  client_mutation_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  payload_hash TEXT NOT NULL DEFAULT '',
  expected_base_revision INTEGER NOT NULL,
  committed_revision INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'committed',
  created_at TEXT NOT NULL,
  PRIMARY KEY (business_id, client_mutation_id)
);

CREATE INDEX IF NOT EXISTS idx_sync_mutations_device_created
  ON sync_mutations (business_id, device_id, created_at DESC);
