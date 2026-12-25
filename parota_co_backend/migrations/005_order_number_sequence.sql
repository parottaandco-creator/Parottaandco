-- Additive, zero-data-loss migration for centralized sequential order numbering (#CQ-0001).
ALTER TABLE tenant_state ADD COLUMN next_order_sequence INTEGER NOT NULL DEFAULT 1;
