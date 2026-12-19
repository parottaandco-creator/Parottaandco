import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import bcrypt from 'bcryptjs';

import {
  configureDbPragmas,
  createTursoClient,
  getAppliedMigrations,
  runMigrations,
} from '../db.js';
import { createPosServer } from '../server.js';
import {
  commitEntityBillingTransactional,
  readFullSnapshot,
} from '../sync-store.js';

async function runTests(): Promise<void> {
  const dbPath = path.join(os.tmpdir(), `parota-billnum-${Date.now()}.sqlite`);
  const db = createTursoClient({ url: `file:${dbPath}` });
  await configureDbPragmas(db);
  await runMigrations(db);

  const migs = await getAppliedMigrations(db);
  assert(
    migs.includes('004_bill_number_allocation.sql'),
    'Migration 004 must be applied',
  );

  const now = new Date().toISOString();
  const hash = await bcrypt.hash('TestPass#123', 8);

  await db.execute({
    sql: `INSERT OR IGNORE INTO businesses (id, name, created_at) VALUES (?, ?, ?)`,
    args: ['parota_co_main', 'Main Store', now],
  });
  await db.execute({
    sql: `INSERT OR IGNORE INTO businesses (id, name, created_at) VALUES (?, ?, ?)`,
    args: ['parota_co_b2', 'Branch 2', now],
  });
  await db.execute({
    sql: `INSERT INTO business_accounts (id, business_id, email, password_hash, display_name, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
    args: ['acc-1', 'parota_co_main', 'main@test.in', hash, 'Main', now, now],
  });
  await db.execute({
    sql: `INSERT INTO business_accounts (id, business_id, email, password_hash, display_name, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
    args: ['acc-2', 'parota_co_b2', 'b2@test.in', hash, 'Branch 2', now, now],
  });

  // Seed historical bill & tracked product in Main Store
  await db.execute({
    sql: `INSERT INTO categories (id, business_id, name, icon_key, sort_order, updated_at)
          VALUES ('c-1', 'parota_co_main', 'Parotta', 'bread', 1, ?)`,
    args: [now],
  });
  await db.execute({
    sql: `INSERT INTO products (id, business_id, name, category_id, price, is_available, is_veg, icon_key, gst_rate, track_inventory, stock_quantity, low_stock_threshold, updated_at)
          VALUES ('p-1', 'parota_co_main', 'Parotta', 'c-1', 50, 1, 1, 'bread', 0, 1, 100, 5, ?)`,
    args: [now],
  });
  await db.execute({
    sql: `INSERT INTO bills (id, business_id, bill_number, client_transaction_id, order_id, order_number, order_type, customer_json, items_json, subtotal, total, payment_json, payments_json, created_at, status, updated_at)
          VALUES ('hist-1', 'parota_co_main', '#PC-1000', 'txn-hist-1', 'ord-hist-1', '#PC-1000', 'takeaway', '{}', '[]', 100, 100, '{}', '[]', ?, 'paid', ?)`,
    args: [now, now],
  });

  const server = createPosServer({
    db,
    jwtSecret: 'billnum-test-secret',
    rateLimitPerDevicePerMin: 2000,
  });
  await new Promise<void>((resolve) =>
    server.httpServer.listen(0, '127.0.0.1', () => resolve()),
  );
  const addr = server.httpServer.address();
  assert(addr && typeof addr === 'object');
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  try {
    // 1. Two devices creating bills simultaneously with the EXACT same colliding billNumber (#PC-1001)
    const [rA, rB] = await Promise.all([
      commitEntityBillingTransactional(
        db,
        {
          bill: {
            id: 'bill-devA-1',
            billNumber: '#PC-1001',
            clientTransactionId: 'txn-devA-1',
            orderId: 'ord-A-1',
            orderType: 'takeaway',
            items: [],
            subtotal: 50,
            total: 50,
            payment: { method: 'cash', amount: 50, status: 'completed' },
            status: 'paid',
          },
          stockDeltas: { 'p-1': 1 },
        },
        {
          businessId: 'parota_co_main',
          deviceId: 'dev-A',
          clientMutationId: 'mut-A-1',
        },
      ),
      commitEntityBillingTransactional(
        db,
        {
          bill: {
            id: 'bill-devB-1',
            billNumber: '#PC-1001',
            clientTransactionId: 'txn-devB-1',
            orderId: 'ord-B-1',
            orderType: 'takeaway',
            items: [],
            subtotal: 60,
            total: 60,
            payment: { method: 'upi', amount: 60, status: 'completed' },
            status: 'paid',
          },
          stockDeltas: { 'p-1': 1 },
        },
        {
          businessId: 'parota_co_main',
          deviceId: 'dev-B',
          clientMutationId: 'mut-B-1',
        },
      ),
    ]);

    assert.equal(rA.ok, true);
    assert.equal(rB.ok, true);
    assert.notEqual(
      rA.billNumber,
      rB.billNumber,
      'Simultaneous colliding bill numbers must be resolved to distinct final numbers',
    );
    assert.equal(rB.numberReassigned, true);
    assert.equal(rB.provisionalBillNumber, '#PC-1001');

    // 2. Ten devices creating bills simultaneously with colliding #PC-1005 + concurrent stock deduction
    const tenResults = await Promise.all(
      Array.from({ length: 10 }, (_, idx) =>
        commitEntityBillingTransactional(
          db,
          {
            bill: {
              id: `bill-10dev-${idx}`,
              billNumber: '#PC-1005',
              clientTransactionId: `txn-10dev-${idx}`,
              orderId: `ord-10dev-${idx}`,
              orderType: 'takeaway',
              items: [],
              subtotal: 50,
              total: 50,
              payment: { method: 'cash', amount: 50, status: 'completed' },
              status: 'paid',
            },
            stockDeltas: { 'p-1': 1 },
          },
          {
            businessId: 'parota_co_main',
            deviceId: `dev-ten-${idx}`,
            clientMutationId: `mut-10dev-${idx}`,
          },
        ),
      ),
    );
    assert(tenResults.every((r) => r.ok));
    const uniqueNums = new Set(tenResults.map((r) => r.billNumber));
    assert.equal(uniqueNums.size, 10, 'All 10 bills must have unique numbers');

    // 3. Same bill synchronized twice (timeout retry with same clientMutationId & clientTransactionId)
    const retryRes = await commitEntityBillingTransactional(
      db,
      {
        bill: {
          id: 'bill-devB-1',
          billNumber: '#PC-1001',
          clientTransactionId: 'txn-devB-1',
          orderId: 'ord-B-1',
          orderType: 'takeaway',
          items: [],
          subtotal: 60,
          total: 60,
          payment: { method: 'upi', amount: 60, status: 'completed' },
          status: 'paid',
        },
        stockDeltas: { 'p-1': 1 },
      },
      {
        businessId: 'parota_co_main',
        deviceId: 'dev-B',
        clientMutationId: 'mut-B-1',
      },
    );
    assert.equal(retryRes.ok, true);
    assert.equal(retryRes.deduplicated, true);
    assert.equal(retryRes.billNumber, rB.billNumber);

    // 4. Two different businesses creating bills with the SAME #PC-1001 simultaneously
    const b2Res = await commitEntityBillingTransactional(
      db,
      {
        bill: {
          id: 'bill-b2-1',
          billNumber: '#PC-1001',
          clientTransactionId: 'txn-b2-1',
          orderId: 'ord-b2-1',
          orderType: 'takeaway',
          items: [],
          subtotal: 120,
          total: 120,
          payment: { method: 'cash', amount: 120, status: 'completed' },
          status: 'paid',
        },
      },
      {
        businessId: 'parota_co_b2',
        deviceId: 'b2-dev-1',
        clientMutationId: 'mut-b2-1',
      },
    );
    assert.equal(b2Res.ok, true);
    assert.equal(
      b2Res.billNumber,
      '#PC-1001',
      'Business 2 must be able to use #PC-1001 independently of Business 1',
    );

    // 5. Verify historical bill retained its original number (#PC-1000),
    //    exact total bills = 1 (hist) + 2 + 10 = 13, and exact stock = 100 - 12 = 88!
    const snapMain = await readFullSnapshot(db, 'parota_co_main', {
      useCache: false,
    });
    assert(snapMain);
    assert.equal(snapMain.bills.length, 13);
    const hist = snapMain.bills.find((b) => b.id === 'hist-1');
    assert.equal(hist?.billNumber, '#PC-1000');
    assert.equal(Number(snapMain.products[0].stockQuantity), 88);

    const snapB2 = await readFullSnapshot(db, 'parota_co_b2', {
      useCache: false,
    });
    assert(snapB2);
    assert.equal(snapB2.bills.length, 1);
    assert.equal(snapB2.bills[0].billNumber, '#PC-1001');

    // Verify HTTP endpoint returns reassigned billNumber
    const loginRes = await fetch(`${baseUrl}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Device-Id': 'http-dev' },
      body: JSON.stringify({
        email: 'main@test.in',
        password: 'TestPass#123',
        deviceId: 'http-dev',
      }),
    });
    const { token } = (await loginRes.json()) as { token: string };
    const httpCommit = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${token}`,
        'X-Device-Id': 'http-dev',
      },
      body: JSON.stringify({
        payload: {
          bill: {
            id: 'bill-http-prov',
            billNumber: 'PROV-99',
            clientTransactionId: 'txn-http-prov',
            orderId: 'ord-http-prov',
            orderType: 'takeaway',
            items: [],
            subtotal: 75,
            total: 75,
            payment: { method: 'cash', amount: 75, status: 'completed' },
            status: 'paid',
          },
        },
        deviceId: 'http-dev',
        clientMutationId: 'mut-http-prov',
      }),
    });
    assert.equal(httpCommit.status, 200);
    const httpBody = (await httpCommit.json()) as {
      ok: boolean;
      billNumber?: string;
      provisionalBillNumber?: string;
      numberReassigned?: boolean;
    };
    assert.equal(httpBody.ok, true);
    assert.equal(httpBody.numberReassigned, true);
    assert.equal(httpBody.provisionalBillNumber, 'PROV-99');
    assert(httpBody.billNumber && httpBody.billNumber.startsWith('#PC-'));

    console.log(
      'ALL BILL NUMBER ALLOCATION, CONCURRENCY, IDEMPOTENCY, ISOLATION & STOCK TESTS PASSED!',
    );
  } finally {
    await server.close();
    db.close();
    try {
      if (fs.existsSync(dbPath)) fs.unlinkSync(dbPath);
    } catch {
      // ignore
    }
  }
}

runTests().catch((err) => {
  console.error('bill-number-conflict test failed:', err);
  process.exit(1);
});
