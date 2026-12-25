import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import bcrypt from 'bcryptjs';
import jwt from 'jsonwebtoken';
import { WebSocket } from 'ws';

import { createTursoClient, runMigrations } from '../db.js';
import { createPosServer } from '../server.js';

const TEST_DB_PATH = path.resolve(process.cwd(), 'test_backend_audit.db');
const JWT_SECRET = 'test-audit-secret-key-min-32-chars!!';

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Number(sorted[idx].toFixed(2));
}

async function run() {
  for (const suffix of ['', '-wal', '-shm']) {
    if (fs.existsSync(TEST_DB_PATH + suffix)) {
      fs.unlinkSync(TEST_DB_PATH + suffix);
    }
  }

  const db = createTursoClient({ url: `file:${TEST_DB_PATH}` });
  await runMigrations(db);

  const hash = await bcrypt.hash('AuditPass!123', 10);
  const now = new Date().toISOString();
  await db.execute({
    sql: `INSERT INTO company_account (id, email, password_hash, display_name, created_at, updated_at)
          VALUES (1, 'parottaandco@gmail.com', ?, 'PAROTA & CO.', ?, ?)`,
    args: [hash, now, now],
  });
  await db.execute({
    sql: `INSERT INTO business_accounts (id, business_id, email, password_hash, display_name, created_at, updated_at)
          VALUES ('acc-b', 'biz_other', 'other@example.com', ?, 'OTHER CO', ?, ?)`,
    args: [hash, now, now],
  });

  const server = createPosServer({
    db,
    jwtSecret: JWT_SECRET,
    rateLimitPerDevicePerMin: 5000,
  });

  await new Promise<void>((resolve) => {
    server.httpServer.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.httpServer.address();
  const port = typeof addr === 'object' && addr ? addr.port : 0;
  const base = `http://127.0.0.1:${port}`;
  const wsBase = `ws://127.0.0.1:${port}/ws`;

  try {
    // 1. /health + 404 + malformed JSON
    const hRes = await fetch(`${base}/health`);
    assert.equal(hRes.status, 200);
    const hJson = (await hRes.json()) as Record<string, unknown>;
    assert.equal(hJson.status, 'ok');
    assert.ok(hRes.headers.get('x-request-id'));

    const notFoundRes = await fetch(`${base}/api/does-not-exist`);
    assert.equal(notFoundRes.status, 404);

    const badJsonRes = await fetch(`${base}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{invalid-json',
    });
    assert.equal(badJsonRes.status, 400);
    const badJsonBody = (await badJsonRes.json()) as Record<string, unknown>;
    assert.equal(badJsonBody.error, 'Invalid JSON request body.');

    // 2. Auth failures (missing, invalid, expired, wrong password)
    assert.equal((await fetch(`${base}/api/auth/me`)).status, 401);
    assert.equal(
      (
        await fetch(`${base}/api/auth/me`, {
          headers: { Authorization: 'Bearer not-a-jwt' },
        })
      ).status,
      401,
    );
    const expiredToken = jwt.sign(
      { sub: 'company-1', email: 'parottaandco@gmail.com', businessId: 'parota_co_main' },
      JWT_SECRET,
      { expiresIn: -10 },
    );
    assert.equal(
      (
        await fetch(`${base}/api/auth/me`, {
          headers: { Authorization: `Bearer ${expiredToken}` },
        })
      ).status,
      401,
    );
    const wrongPassRes = await fetch(`${base}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: 'parottaandco@gmail.com', password: 'Wrong' }),
    });
    assert.equal(wrongPassRes.status, 401);

    // 3. Valid login for main business + other business
    const loginRes = await fetch(`${base}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: 'parottaandco@gmail.com', password: 'AuditPass!123' }),
    });
    assert.equal(loginRes.status, 200);
    const { token } = (await loginRes.json()) as { token: string };

    const otherLoginRes = await fetch(`${base}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: 'other@example.com', password: 'AuditPass!123' }),
    });
    assert.equal(otherLoginRes.status, 200);
    const { token: otherToken } = (await otherLoginRes.json()) as { token: string };

    // 4. Input validation checks (query params + bodies)
    assert.equal(
      (
        await fetch(`${base}/api/sync/snapshot?sinceRevision=abc`, {
          headers: { Authorization: `Bearer ${token}` },
        })
      ).status,
      400,
    );
    assert.equal(
      (
        await fetch(`${base}/api/sync/bills?page=-1`, {
          headers: { Authorization: `Bearer ${token}` },
        })
      ).status,
      400,
    );
    assert.equal(
      (
        await fetch(`${base}/api/sync/commit`, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({ snapshot: 'bad' }),
        })
      ).status,
      400,
    );
    assert.equal(
      (
        await fetch(`${base}/api/sync/entity-commit`, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({ payload: {} }),
        })
      ).status,
      400,
    );

    // 5. Seed initial snapshot via /api/sync/migrate
    const seedSnap = {
      schemaVersion: 3,
      revision: 1,
      nextBillSequence: 1001,
      nextOrderSequence: 1,
      settings: { restaurantName: 'PAROTA & CO.' },
      categories: [{ id: 'cat-1', name: 'Parotta', iconKey: 'restaurant', sortOrder: 0 }],
      products: [
        {
          id: 'prod-1',
          name: 'Bun Parotta',
          categoryId: 'cat-1',
          price: 50,
          isAvailable: true,
          isVeg: true,
          iconKey: 'restaurant',
          gstRate: 0,
          trackInventory: true,
          stockQuantity: 100,
          lowStockThreshold: 5,
        },
      ],
      tables: [{ id: 'tbl-1', label: 'T1', seats: 4, status: 'available', note: '' }],
      customers: [],
      activeOrders: [],
      deliveryOrders: [],
      cancelledOrders: [],
      bills: [],
      auditLogs: [],
    };
    const migRes = await fetch(`${base}/api/sync/migrate`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ snapshot: seedSnap, deviceId: 'dev-seed' }),
    });
    assert.equal(migRes.status, 200);
    const migJson = (await migRes.json()) as { migrated: boolean };
    assert.equal(migJson.migrated, true);

    // Cross-business isolation: otherToken must NOT see parota_co_main snapshot
    const otherSnapRes = await fetch(`${base}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${otherToken}` },
    });
    assert.equal(otherSnapRes.status, 200);
    const otherSnapJson = (await otherSnapRes.json()) as { snapshot: unknown };
    assert.equal(otherSnapJson.snapshot, null);

    // Conditional 304 check
    const snap304Res = await fetch(`${base}/api/sync/snapshot?sinceRevision=1`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    assert.equal(snap304Res.status, 304);

    // 6. WebSocket auth rejection + connect + SYNC_REQUIRED on reconnect
    await new Promise<void>((resolve) => {
      const badWs = new WebSocket(`${wsBase}?token=invalid&deviceId=bad-dev`);
      badWs.on('close', (code) => {
        assert.equal(code, 4001);
        resolve();
      });
    });

    const wsEvents: Array<Record<string, unknown>> = [];
    const wsClient = await new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(
        `${wsBase}?token=${encodeURIComponent(token)}&deviceId=dev-listener&lastRevision=0`,
      );
      ws.on('message', (raw) => {
        const msg = JSON.parse(String(raw)) as Record<string, unknown>;
        wsEvents.push(msg);
        if (msg.type === 'SYNC_REQUIRED') {
          resolve(ws);
        }
      });
      ws.on('error', reject);
    });
    assert.ok(wsEvents.some((e) => e.type === 'CONNECTED'));
    assert.ok(wsEvents.some((e) => e.type === 'SYNC_REQUIRED' && e.revision === 1));

    // 7. Concurrent multi-device sync (5, 25, 50 devices) + stock atomicity + idempotency
    async function runConcurrentDevices(count: number, prefix: string): Promise<number[]> {
      const latencies: number[] = [];
      await Promise.all(
        Array.from({ length: count }, async (_, i) => {
          const t0 = performance.now();
          const billId = `bill-${prefix}-${i}`;
          const mutId = `mut-${prefix}-${i}`;
          const res = await fetch(`${base}/api/sync/entity-commit`, {
            method: 'POST',
            headers: {
              Authorization: `Bearer ${token}`,
              'X-Device-Id': `dev-${prefix}-${i}`,
              'Content-Type': 'application/json',
            },
            body: JSON.stringify({
              deviceId: `dev-${prefix}-${i}`,
              clientMutationId: mutId,
              mutationType: 'entity_bill',
              payload: {
                bill: {
                  id: billId,
                  billNumber: `PROV-${prefix}-${i}`,
                  clientTransactionId: `txn-${prefix}-${i}`,
                  orderId: `ord-${prefix}-${i}`,
                  orderNumber: `#CQ-PROV-${i}`,
                  orderType: 'takeaway',
                  customer: { name: 'Walk-in' },
                  items: [{ productId: 'prod-1', productName: 'Bun Parotta', unitPrice: 50, quantity: 1 }],
                  subtotal: 50,
                  discount: 0,
                  taxAmount: 0,
                  total: 50,
                  payment: { id: `pay-${prefix}-${i}`, method: 'cash', amount: 50, status: 'completed', paidAt: now },
                  payments: [{ id: `pay-${prefix}-${i}`, method: 'cash', amount: 50, status: 'completed', paidAt: now }],
                  status: 'paid',
                  createdAt: now,
                },
                stockDeltas: { 'prod-1': 1 },
              },
            }),
          });
          latencies.push(performance.now() - t0);
          assert.equal(res.status, 200);
          const body = (await res.json()) as { ok: boolean; billNumber?: string };
          assert.equal(body.ok, true);
          assert.ok(body.billNumber && !body.billNumber.startsWith('PROV-'));
        }),
      );
      return latencies;
    }

    const lat5 = await runConcurrentDevices(5, 'd5');
    const lat25 = await runConcurrentDevices(25, 'd25');
    const lat50 = await runConcurrentDevices(50, 'd50');

    // Verify exact stock deduction: 100 - (5 + 25 + 50) = 20
    const snapAfterRes = await fetch(`${base}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${token}`, 'Accept-Encoding': 'gzip' },
    });
    assert.equal(snapAfterRes.status, 200);
    const snapAfter = ((await snapAfterRes.json()) as { snapshot: { products: Array<{ stockQuantity: number }>; bills: Array<unknown>; revision: number } }).snapshot;
    assert.equal(snapAfter.products[0].stockQuantity, 20);
    assert.equal(snapAfter.bills.length, 80);

    // Duplicate retry idempotency: retrying mut-d5-0 must deduplicate and NOT deduct stock again
    const dupRes = await fetch(`${base}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
        'X-Device-Id': 'dev-d5-0',
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        deviceId: 'dev-d5-0',
        clientMutationId: 'mut-d5-0',
        mutationType: 'entity_bill',
        payload: {
          bill: {
            id: 'bill-d5-0',
            billNumber: 'PROV-d5-0',
            clientTransactionId: 'txn-d5-0',
            orderId: 'ord-d5-0',
            orderNumber: '#CQ-PROV-0',
            orderType: 'takeaway',
            customer: { name: 'Walk-in' },
            items: [{ productId: 'prod-1', productName: 'Bun Parotta', unitPrice: 50, quantity: 1 }],
            subtotal: 50,
            discount: 0,
            taxAmount: 0,
            total: 50,
            payment: { id: 'pay-d5-0', method: 'cash', amount: 50, status: 'completed', paidAt: now },
            payments: [{ id: 'pay-d5-0', method: 'cash', amount: 50, status: 'completed', paidAt: now }],
            status: 'paid',
            createdAt: now,
          },
          stockDeltas: { 'prod-1': 1 },
        },
      }),
    });
    assert.equal(dupRes.status, 200);
    const dupJson = (await dupRes.json()) as { deduplicated?: boolean };
    assert.equal(dupJson.deduplicated, true);

    // 8. 100-device read workload
    const readLatencies: number[] = [];
    await Promise.all(
      Array.from({ length: 100 }, async (_, i) => {
        const t0 = performance.now();
        const r = await fetch(`${base}/api/sync/snapshot?sinceRevision=${snapAfter.revision}`, {
          headers: { Authorization: `Bearer ${token}`, 'X-Device-Id': `reader-${i}` },
        });
        readLatencies.push(performance.now() - t0);
        assert.equal(r.status, 304);
      }),
    );

    // 9. Metrics endpoint check
    const metricsRes = await fetch(`${base}/api/health/metrics`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    assert.equal(metricsRes.status, 200);
    const metricsJson = (await metricsRes.json()) as { metrics: Record<string, number> };
    assert.ok(metricsJson.metrics.snapshotRequests >= 2);
    assert.ok(metricsJson.metrics.snapshot304Count >= 100);

    wsClient.close();

    const allWriteLat = [...lat5, ...lat25, ...lat50].sort((a, b) => a - b);
    const sortedRead = [...readLatencies].sort((a, b) => a - b);
    console.log(
      JSON.stringify({
        auditTests: 'PASS',
        writeCount: allWriteLat.length,
        writeP50Ms: pct(allWriteLat, 50),
        writeP95Ms: pct(allWriteLat, 95),
        writeP99Ms: pct(allWriteLat, 99),
        read100Count: sortedRead.length,
        readP50Ms: pct(sortedRead, 50),
        readP95Ms: pct(sortedRead, 95),
        readP99Ms: pct(sortedRead, 99),
      }),
    );
  } finally {
    await server.close();
    db.close();
    for (const suffix of ['', '-wal', '-shm']) {
      try {
        if (fs.existsSync(TEST_DB_PATH + suffix)) {
          fs.unlinkSync(TEST_DB_PATH + suffix);
        }
      } catch {
        // ignore Windows file lock right after db.close()
      }
    }
  }
}

run().catch((err) => {
  console.error('BACKEND_AUDIT_TEST_FAILED:', err);
  process.exit(1);
});
