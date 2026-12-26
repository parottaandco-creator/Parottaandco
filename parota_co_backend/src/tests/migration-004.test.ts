import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createTursoClient, getAppliedMigrations, runMigrations } from '../db.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

async function applySpecificMigration(
  db: ReturnType<typeof createTursoClient>,
  filename: string,
): Promise<void> {
  const migrationsDir = path.resolve(__dirname, '../../migrations');
  const sql = fs.readFileSync(path.join(migrationsDir, filename), 'utf-8');
  const withoutComments = sql.replace(/--.*$/gm, '');
  const statements = withoutComments
    .split(';')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);

  await db.execute(
    `CREATE TABLE IF NOT EXISTS schema_migrations (id TEXT PRIMARY KEY, applied_at TEXT NOT NULL)`,
  );
  const tx = await db.transaction('write');
  try {
    for (const stmt of statements) {
      await tx.execute(stmt);
    }
    await tx.execute({
      sql: 'INSERT INTO schema_migrations (id, applied_at) VALUES (?, ?)',
      args: [filename, new Date().toISOString()],
    });
    await tx.commit();
  } catch (err) {
    await tx.rollback();
    throw err;
  }
}

async function run(): Promise<void> {
  const dbPath = path.resolve(__dirname, '../../test_migration_004.db');
  if (fs.existsSync(dbPath)) fs.unlinkSync(dbPath);
  const db = createTursoClient({ url: `file:${dbPath}` });

  try {
    // 1. Apply 001..003 (pre-004 production state)
    await applySpecificMigration(db, '001_initial_schema.sql');
    await applySpecificMigration(db, '002_idempotent_mutations.sql');
    await applySpecificMigration(db, '003_scalability_multitenant.sql');

    const now = new Date().toISOString();
    await db.execute({
      sql: `INSERT OR IGNORE INTO businesses (id, name, created_at) VALUES (?, ?, ?)`,
      args: ['branch_2', 'PAROTA BRANCH 2', now],
    });
    await db.execute({
      sql: `INSERT INTO tenant_state (business_id, schema_version, revision, next_bill_sequence, settings_json, updated_at)
            VALUES ('parota_co_main', 3, 10, 1055, '{}', ?)
            ON CONFLICT(business_id) DO UPDATE SET next_bill_sequence = 1055`,
      args: [now],
    });
    await db.execute({
      sql: `INSERT INTO tenant_state (business_id, schema_version, revision, next_bill_sequence, settings_json, updated_at)
            VALUES ('branch_2', 3, 4, 2010, '{}', ?)`,
      args: [now],
    });

    // Seed multiple bills across multiple businesses, payments, and a refund
    const seedBills = [
      ['bill-1', 'parota_co_main', 'PC-1053', 'paid'],
      ['bill-2', 'parota_co_main', 'PC-1054', 'refunded'],
      ['bill-3', 'branch_2', 'PC-2009', 'paid'],
    ];
    for (const [id, biz, num, status] of seedBills) {
      await db.execute({
        sql: `INSERT INTO bills (id, business_id, bill_number, order_id, order_number, order_type, customer_json, items_json, subtotal, total, payment_json, payments_json, created_at, status, updated_at)
              VALUES (?, ?, ?, ?, ?, 'takeaway', '{}', '[]', 100, 100, '{}', '[]', ?, ?, ?)`,
        args: [id, biz, num, `ord-${id}`, `ORD-${id}`, now, status, now],
      });
    }

    const seedPayments = [
      ['pay-1', 'parota_co_main', 'bill-1', 'cash', 100],
      ['pay-2', 'parota_co_main', 'bill-2', 'upi', 100],
      ['pay-3', 'branch_2', 'bill-3', 'cash', 100],
    ];
    for (const [id, biz, billId, method, amount] of seedPayments) {
      await db.execute({
        sql: `INSERT INTO payments (id, business_id, bill_id, method, amount, status, paid_at)
              VALUES (?, ?, ?, ?, ?, 'completed', ?)`,
        args: [id, biz, billId, method, amount, now],
      });
    }

    await db.execute({
      sql: `INSERT INTO refunds (id, business_id, bill_id, amount, reason, refunded_by, refunded_at)
            VALUES ('ref-1', 'parota_co_main', 'bill-2', 100, 'Customer cancelled', 'Manager', ?)`,
      args: [now],
    });

    // Enable foreign_keys = ON to test the worst-case ON DELETE CASCADE scenario
    await db.execute('PRAGMA foreign_keys = ON');

    const beforeBills = (await db.execute('SELECT id, business_id, bill_number, status FROM bills ORDER BY id')).rows;
    const beforePayments = (await db.execute('SELECT id, bill_id, amount FROM payments ORDER BY id')).rows;
    const beforeRefunds = (await db.execute('SELECT id, bill_id, amount FROM refunds ORDER BY id')).rows;

    assert.equal(beforeBills.length, 3);
    assert.equal(beforePayments.length, 3);
    assert.equal(beforeRefunds.length, 1);

    // 2. Run 004 migration via runMigrations(db)
    await runMigrations(db);

    const afterBills = (await db.execute('SELECT id, business_id, bill_number, status FROM bills ORDER BY id')).rows;
    const afterPayments = (await db.execute('SELECT id, bill_id, amount FROM payments ORDER BY id')).rows;
    const afterRefunds = (await db.execute('SELECT id, bill_id, amount FROM refunds ORDER BY id')).rows;

    assert.deepEqual(afterBills, beforeBills);
    assert.deepEqual(afterPayments, beforePayments);
    assert.deepEqual(afterRefunds, beforeRefunds);

    // Verify foreign_key_check has zero violations
    const fkCheck = await db.execute('PRAGMA foreign_key_check');
    assert.equal(fkCheck.rows.length, 0);

    // Verify all required indexes exist
    const idxRes = await db.execute(
      "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'bills'",
    );
    const idxNames = new Set(idxRes.rows.map((r) => String(r.name)));
    for (const expectedIdx of [
      'idx_bills_status_created',
      'idx_bills_biz_status_created',
      'idx_bills_business_created',
      'idx_bills_business_status',
      'idx_bills_business_txn',
    ]) {
      assert.ok(idxNames.has(expectedIdx), `Missing expected index ${expectedIdx}`);
    }

    // Verify bill_number_sequences preserved next_seq
    const seqRes = await db.execute('SELECT business_id, next_seq FROM bill_number_sequences ORDER BY business_id');
    const seqMap = new Map(seqRes.rows.map((r) => [String(r.business_id), Number(r.next_seq)]));
    assert.equal(seqMap.get('parota_co_main'), 1055);
    assert.equal(seqMap.get('branch_2'), 2010);

    // 3. Re-running runMigrations is a safe no-op
    await runMigrations(db);
    assert.deepEqual(await getAppliedMigrations(db), [
      '001_initial_schema.sql',
      '002_idempotent_mutations.sql',
      '003_scalability_multitenant.sql',
      '004_bill_number_allocation.sql',
      '005_order_number_sequence.sql',
      '006_expenses.sql',
    ]);
    assert.equal((await db.execute('SELECT COUNT(*) AS c FROM payments')).rows[0].c, 3);
    assert.equal((await db.execute('SELECT COUNT(*) AS c FROM refunds')).rows[0].c, 1);

    // 4. Test failure + transactional rollback recovery
    const tx = await db.transaction('write');
    let rolledBack = false;
    try {
      await tx.execute("DELETE FROM payments WHERE id = 'pay-1'");
      await tx.execute('INVALID SQL TO TRIGGER FAILURE');
      await tx.commit();
    } catch {
      await tx.rollback();
      rolledBack = true;
    }
    assert.equal(rolledBack, true);
    assert.equal((await db.execute('SELECT COUNT(*) AS c FROM payments')).rows[0].c, 3);

    console.log('MIGRATION 004 PRESERVATION, FOREIGN KEY & ROLLBACK TEST PASSED!');
  } finally {
    db.close();
    try {
      if (fs.existsSync(dbPath)) fs.unlinkSync(dbPath);
    } catch {
      // ignore Windows handle release delay
    }
  }
}

run().catch((err) => {
  console.error('Migration 004 test failed:', err);
  process.exit(1);
});
